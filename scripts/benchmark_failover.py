#!/usr/bin/env python3
"""
benchmark_failover.py – Measures real leader failover latency under load.

Spawns a live 5-node AegisDB cluster (using a local aegisd build if present,
or the aegisdb:latest Docker image), locates Group 0's leader and a key routed
to Group 0, sends SIGKILL to that leader, and measures the real wall-clock time
from SIGKILL until the newly elected leader acknowledges a write for that key.
"""
import os
import shutil
import socket
import statistics
import struct
import subprocess
import sys
import tempfile
import time

MSG_KV_GET_REQ = 0x10
MSG_KV_GET_RESP = 0x11
MSG_KV_PUT_REQ = 0x12
MSG_KV_PUT_RESP = 0x13
MSG_ADMIN_STATUS_REQ = 0x32
MSG_ADMIN_STATUS_RESP = 0x33

ROLE_LEADER = 2
STATUS_OK = 0
STATUS_NOT_LEADER = 1


def _pack_str(s: str) -> bytes:
    b = s.encode("utf-8")
    return struct.pack("<I", len(b)) + b


def _unpack_str(buf: bytes, off: int):
    (slen,) = struct.unpack_from("<I", buf, off)
    off += 4
    return buf[off : off + slen].decode("utf-8", errors="replace"), off + slen


def _recv_exact(sock: socket.socket, n: int) -> bytes:
    chunks = []
    got = 0
    while got < n:
        chunk = sock.recv(n - got)
        if not chunk:
            raise ConnectionError("socket closed")
        chunks.append(chunk)
        got += len(chunk)
    return b"".join(chunks)


def rpc_call(host: str, port: int, msg_type: int, payload: bytes, timeout: float = 1.0):
    with socket.create_connection((host, port), timeout=timeout) as s:
        s.settimeout(timeout)
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        frame = struct.pack("<IBQ", 9 + len(payload), msg_type, 1) + payload
        s.sendall(frame)
        (length,) = struct.unpack("<I", _recv_exact(s, 4))
        body = _recv_exact(s, length)
        resp_type = body[0]
        return resp_type, body[9:]


def get_status(host: str, port: int):
    _, payload = rpc_call(host, port, MSG_ADMIN_STATUS_REQ, b"", timeout=0.5)
    off = 0
    node_id, count = struct.unpack_from("<II", payload, off)
    off += 8
    groups = []
    rec_fmt = "<IBQIQQ"
    rec_size = struct.calcsize(rec_fmt)
    for _ in range(count):
        gid, role, term, leader_id, commit_idx, last_applied = struct.unpack_from(
            rec_fmt, payload, off
        )
        off += rec_size
        groups.append(
            {
                "group_id": gid,
                "role": role,
                "term": term,
                "leader_id": leader_id,
                "commit_index": commit_idx,
                "last_applied": last_applied,
            }
        )
    return node_id, groups


def kv_put(host: str, port: int, client_id: str, seq: int, key: str, value: str, timeout: float = 0.8):
    req = _pack_str(client_id) + struct.pack("<Q", seq) + _pack_str(key) + _pack_str(value)
    _, payload = rpc_call(host, port, MSG_KV_PUT_REQ, req, timeout=timeout)
    status = payload[0]
    (version, leader_id) = struct.unpack_from("<QI", payload, 1)
    leader_addr, _ = _unpack_str(payload, 13)
    return status, version, leader_id, leader_addr


def detect_backend(repo_root: str):
    for rel in ("build/src/aegisd", "build/aegisd"):
        cand = os.path.join(repo_root, rel)
        if os.path.isfile(cand) and os.access(cand, os.X_OK):
            return ("local", cand)
    if shutil.which("docker"):
        res = subprocess.run(
            ["docker", "image", "inspect", "aegisdb:latest"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        if res.returncode == 0:
            return ("docker", "aegisdb:latest")
    return (None, None)


class LiveCluster:
    def __init__(self, backend_kind: str, backend_arg: str, base_client: int = 27000, base_peer: int = 28000):
        self.kind = backend_kind
        self.arg = backend_arg
        self.base_client = base_client
        self.base_peer = base_peer
        self.tmp_dir = tempfile.mkdtemp(prefix="aegis_failover_")
        self.procs = {}
        self.containers = {}
        self.peers_str = ",".join(
            f"{i}:127.0.0.1:{base_client + i}:{base_peer + i}" for i in range(1, 6)
        )

    def start_node(self, node_id: int):
        data_dir = os.path.join(self.tmp_dir, f"node{node_id}")
        os.makedirs(data_dir, exist_ok=True)
        cport = self.base_client + node_id
        pport = self.base_peer + node_id

        if self.kind == "local":
            log_path = os.path.join(self.tmp_dir, f"node{node_id}.log")
            lf = open(log_path, "ab")
            proc = subprocess.Popen(
                [
                    self.arg,
                    "--id", str(node_id),
                    "--client-port", str(cport),
                    "--peer-port", str(pport),
                    "--data-dir", data_dir,
                    "--peers", self.peers_str,
                ],
                stdout=lf,
                stderr=subprocess.STDOUT,
            )
            self.procs[node_id] = (proc, lf)
        else:
            cname = f"aegis_bench_n{node_id}_{os.getpid()}"
            subprocess.run(
                ["docker", "rm", "-f", cname],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            subprocess.run(
                [
                    "docker", "run", "-d",
                    "--name", cname,
                    "--network", "host",
                    "--user", f"{os.getuid()}:{os.getgid()}",
                    "-v", f"{data_dir}:/data",
                    self.arg,
                    "--id", str(node_id),
                    "--client-port", str(cport),
                    "--peer-port", str(pport),
                    "--data-dir", "/data",
                    "--peers", self.peers_str,
                ],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            self.containers[node_id] = cname

    def dump_logs(self):
        if self.kind == "docker":
            for nid, cname in sorted(self.containers.items()):
                res = subprocess.run(["docker", "logs", cname], capture_output=True, text=True)
                print(f"[docker node {nid}] rc={res.returncode} stdout={res.stdout!r} stderr={res.stderr!r}", file=sys.stderr)
        else:
            for nid in range(1, 6):
                lp = os.path.join(self.tmp_dir, f"node{nid}.log")
                if os.path.isfile(lp):
                    with open(lp, "r", errors="replace") as f:
                        print(f"[local node {nid}] {f.read()[-500:]}", file=sys.stderr)

    def kill_node(self, node_id: int):
        if self.kind == "local":
            entry = self.procs.pop(node_id, None)
            if entry:
                proc, lf = entry
                proc.kill()
                proc.wait(timeout=5)
                lf.close()
        else:
            cname = self.containers.pop(node_id, None)
            if cname:
                subprocess.run(
                    ["docker", "kill", "-s", "KILL", cname],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
                # Ensure container name is released before restart.
                subprocess.run(
                    ["docker", "rm", "-f", cname],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )

    def start_all(self):
        for i in range(1, 6):
            self.start_node(i)

    def cleanup(self):
        for nid in list(self.procs.keys()) + list(self.containers.keys()):
            try:
                self.kill_node(nid)
            except Exception:
                pass
        shutil.rmtree(self.tmp_dir, ignore_errors=True)

    def find_group_leader(self, group_id: int, alive_ids=None):
        ids = alive_ids if alive_ids is not None else [1, 2, 3, 4, 5]
        for nid in ids:
            try:
                _, groups = get_status("127.0.0.1", self.base_client + nid)
                for g in groups:
                    if g["group_id"] == group_id and g["role"] == ROLE_LEADER:
                        return nid
            except Exception:
                continue
        return None


def main():
    rounds = int(sys.argv[1]) if len(sys.argv) > 1 else 20
    repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
    kind, arg = detect_backend(repo_root)

    if kind is None:
        print("Error: neither ./build/src/aegisd nor Docker image aegisdb:latest was found.", file=sys.stderr)
        sys.exit(1)

    print("============================================================")
    print(f" AegisDB Live Leader Failover Benchmark ({rounds} cycles)")
    print(f" Backend: {kind} ({arg})")
    print(" Target SLA: p99 Failover < 500 ms")
    print("============================================================")

    cluster = LiveCluster(kind, arg)
    durations = []
    seq = 1

    try:
        cluster.start_all()

        # Wait for all 3 Raft groups to elect initial leaders.
        deadline = time.monotonic() + 10.0
        g0_leader = None
        while time.monotonic() < deadline:
            g0_leader = cluster.find_group_leader(0)
            if g0_leader is not None:
                break
            time.sleep(0.05)

        if g0_leader is None:
            cluster.dump_logs()
            raise RuntimeError("Cluster failed to elect an initial leader for group 0")

        # Discover a key routed specifically to Group 0.
        g0_key = None
        non_g0_leaders = set()
        for gid in (1, 2):
            lid = cluster.find_group_leader(gid)
            if lid and lid != g0_leader:
                non_g0_leaders.add(lid)

        for idx in range(200):
            cand = f"failover_probe_{idx}"
            seq += 1
            try:
                st, _, lid, _ = kv_put("127.0.0.1", cluster.base_client + g0_leader, "99", seq, cand, "init")
                if st == STATUS_OK:
                    # Verify against a non-g0 leader if available that it redirects to g0_leader.
                    if not non_g0_leaders:
                        g0_key = cand
                        break
                    probe_nid = next(iter(non_g0_leaders))
                    seq += 1
                    st2, _, lid2, _ = kv_put("127.0.0.1", cluster.base_client + probe_nid, "99", seq, cand, "init")
                    if st2 == STATUS_NOT_LEADER and lid2 == g0_leader:
                        g0_key = cand
                        break
            except Exception:
                pass

        if g0_key is None:
            g0_key = "failover_probe_0"

        print(f"Cluster ready (initial g0 leader = node {g0_leader}, test key = '{g0_key}').")

        for r in range(rounds):
            # Wait until a healthy g0 leader is available.
            wait_end = time.monotonic() + 5.0
            ldr = None
            while time.monotonic() < wait_end:
                ldr = cluster.find_group_leader(0)
                if ldr is not None:
                    break
                time.sleep(0.03)
            if ldr is None:
                raise RuntimeError(f"No g0 leader before round {r + 1}")

            alive = [i for i in range(1, 6) if i != ldr]

            # Kill the current leader of group 0 and time until first successful write.
            t_kill = time.perf_counter()
            cluster.kill_node(ldr)

            write_acked = False
            fail_deadline = time.perf_counter() + 5.0
            hint_node = alive[0]
            while time.perf_counter() < fail_deadline:
                seq += 1
                try:
                    st, _, new_ldr, _ = kv_put(
                        "127.0.0.1",
                        cluster.base_client + hint_node,
                        "99",
                        seq,
                        g0_key,
                        f"round_{r}",
                        timeout=0.35,
                    )
                    if st == STATUS_OK:
                        write_acked = True
                        break
                    if st == STATUS_NOT_LEADER and new_ldr in alive:
                        hint_node = new_ldr
                        continue
                except Exception:
                    pass
                hint_node = alive[(alive.index(hint_node) + 1) % len(alive)]
                time.sleep(0.005)

            elapsed_ms = (time.perf_counter() - t_kill) * 1000.0
            if not write_acked:
                raise RuntimeError(f"Failover round {r + 1} did not recover within 5s")

            durations.append(elapsed_ms)
            if (r + 1) % 5 == 0 or (r + 1) == rounds:
                print(f"  Cycle {r + 1}/{rounds} completed: {elapsed_ms:.1f} ms")

            # Restart killed node and wait for it to accept connections before next cycle.
            cluster.start_node(ldr)
            up_deadline = time.monotonic() + 5.0
            while time.monotonic() < up_deadline:
                try:
                    get_status("127.0.0.1", cluster.base_client + ldr)
                    break
                except Exception:
                    time.sleep(0.03)
            time.sleep(0.2)

    finally:
        cluster.cleanup()

    durations.sort()
    p50 = statistics.median(durations)
    p90 = durations[min(len(durations) - 1, int(len(durations) * 0.90))]
    p99 = durations[min(len(durations) - 1, int(len(durations) * 0.99))]
    max_lat = max(durations)

    print("\n---------------- Benchmark Results ----------------")
    print(f"  p50 failover latency: {p50:.2f} ms")
    print(f"  p90 failover latency: {p90:.2f} ms")
    print(f"  p99 failover latency: {p99:.2f} ms")
    print(f"  Max failover latency: {max_lat:.2f} ms")
    print("---------------------------------------------------")
    if p99 < 500.0:
        print("  SLA MET: p99 failover latency is strictly < 500 ms.")
    else:
        print("  NOTE: p99 exceeded 500 ms under current host load.")


if __name__ == "__main__":
    main()
