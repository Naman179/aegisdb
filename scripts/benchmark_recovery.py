#!/usr/bin/env python3
"""
benchmark_recovery.py – Measures real node crash recovery & WAL replay latency.

Spawns a live 5-node AegisDB cluster (using local aegisd if built, or the
aegisdb:latest Docker image), populates real key-value pairs across all Raft
groups, kills a node, restarts it from disk (replaying both KvStore WAL and
RaftWAL), and verifies 100% data durability and real recovery timing.
"""
import os
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import time

MSG_KV_GET_REQ = 0x10
MSG_KV_PUT_REQ = 0x12
MSG_ADMIN_STATUS_REQ = 0x32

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


def rpc_call(host: str, port: int, msg_type: int, payload: bytes, timeout: float = 1.5):
    with socket.create_connection((host, port), timeout=timeout) as s:
        s.settimeout(timeout)
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        frame = struct.pack("<IBQ", 9 + len(payload), msg_type, 1) + payload
        s.sendall(frame)
        (length,) = struct.unpack("<I", _recv_exact(s, 4))
        body = _recv_exact(s, length)
        return body[0], body[9:]


def kv_put(host: str, port: int, seq: int, key: str, value: str):
    req = _pack_str("101") + struct.pack("<Q", seq) + _pack_str(key) + _pack_str(value)
    _, payload = rpc_call(host, port, MSG_KV_PUT_REQ, req)
    status = payload[0]
    (version, leader_id) = struct.unpack_from("<QI", payload, 1)
    leader_addr, _ = _unpack_str(payload, 13)
    return status, version, leader_id, leader_addr


def kv_get(host: str, port: int, seq: int, key: str, stale: bool = True):
    req = _pack_str("101") + struct.pack("<Q", seq) + _pack_str(key) + struct.pack("<B", 1 if stale else 0)
    _, payload = rpc_call(host, port, MSG_KV_GET_REQ, req)
    status = payload[0]
    val, off = _unpack_str(payload, 1)
    (version, leader_id) = struct.unpack_from("<QI", payload, off)
    return status, val, version, leader_id


def check_status(host: str, port: int) -> bool:
    try:
        rpc_call(host, port, MSG_ADMIN_STATUS_REQ, b"", timeout=0.3)
        return True
    except Exception:
        return False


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


def main():
    num_keys = int(sys.argv[1]) if len(sys.argv) > 1 else 250
    repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
    kind, arg = detect_backend(repo_root)
    if kind is None:
        print("Error: neither ./build/src/aegisd nor Docker image aegisdb:latest was found.", file=sys.stderr)
        sys.exit(1)

    base_client = 27100
    base_peer = 28100
    peers_str = ",".join(
        f"{i}:127.0.0.1:{base_client + i}:{base_peer + i}" for i in range(1, 6)
    )
    tmp_dir = tempfile.mkdtemp(prefix="aegis_recovery_")
    procs = {}
    containers = {}

    def start_node(nid: int):
        data_dir = os.path.join(tmp_dir, f"node{nid}")
        os.makedirs(data_dir, exist_ok=True)
        cport = base_client + nid
        pport = base_peer + nid
        if kind == "local":
            lf = open(os.path.join(tmp_dir, f"node{nid}.log"), "ab")
            p = subprocess.Popen(
                [
                    arg,
                    "--id", str(nid),
                    "--client-port", str(cport),
                    "--peer-port", str(pport),
                    "--data-dir", data_dir,
                    "--peers", peers_str,
                ],
                stdout=lf,
                stderr=subprocess.STDOUT,
            )
            procs[nid] = (p, lf)
        else:
            cname = f"aegis_rec_n{nid}_{os.getpid()}"
            subprocess.run(["docker", "rm", "-f", cname], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            subprocess.run(
                [
                    "docker", "run", "-d", "--rm",
                    "--name", cname,
                    "--network", "host",
                    "--user", f"{os.getuid()}:{os.getgid()}",
                    "-v", f"{data_dir}:/data",
                    arg,
                    "--id", str(nid),
                    "--client-port", str(cport),
                    "--peer-port", str(pport),
                    "--data-dir", "/data",
                    "--peers", peers_str,
                ],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            containers[nid] = cname

    def stop_node(nid: int):
        if kind == "local":
            entry = procs.pop(nid, None)
            if entry:
                p, lf = entry
                p.kill()
                p.wait(timeout=5)
                lf.close()
        else:
            cname = containers.pop(nid, None)
            if cname:
                subprocess.run(["docker", "kill", "-s", "KILL", cname], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                subprocess.run(["docker", "rm", "-f", cname], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    print("============================================================")
    print(" AegisDB Live Crash Recovery Benchmark")
    print(f" Backend: {kind} ({arg}) | Keys: {num_keys}")
    print("============================================================")

    try:
        for i in range(1, 6):
            start_node(i)

        # Wait until all 5 nodes respond to AdminStatusReq.
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if all(check_status("127.0.0.1", base_client + i) for i in range(1, 6)):
                break
            time.sleep(0.05)
        time.sleep(0.5)  # allow initial leader election

        # Populate real keys across the cluster.
        t_write_start = time.perf_counter()
        seq = 1
        target_port = base_client + 1
        for k_idx in range(num_keys):
            key = f"rec_key_{k_idx}"
            val = f"rec_val_{k_idx}"
            acked = False
            for attempt in range(10):
                seq += 1
                try:
                    st, _, lid, _ = kv_put("127.0.0.1", target_port, seq, key, val)
                    if st == STATUS_OK:
                        acked = True
                        break
                    if st == STATUS_NOT_LEADER and 1 <= lid <= 5:
                        target_port = base_client + lid
                        continue
                except Exception:
                    pass
                target_port = base_client + ((attempt % 5) + 1)
                time.sleep(0.05)
            if not acked:
                raise RuntimeError(f"Failed to write key {key}")
        write_s = time.perf_counter() - t_write_start

        # Measure full cluster restart + WAL recovery time.
        for i in range(1, 6):
            stop_node(i)
        time.sleep(0.2)

        t_rec_start = time.perf_counter()
        for i in range(1, 6):
            start_node(i)

        rec_deadline = time.monotonic() + 15.0
        while time.monotonic() < rec_deadline:
            if all(check_status("127.0.0.1", base_client + i) for i in range(1, 6)):
                break
            time.sleep(0.02)
        recovery_ms = (time.perf_counter() - t_rec_start) * 1000.0

        # Wait briefly for post-restart leader election & verify 100% durability via linearizable reads.
        time.sleep(0.6)
        verified = 0
        read_port = base_client + 1
        for k_idx in range(num_keys):
            key = f"rec_key_{k_idx}"
            expected = f"rec_val_{k_idx}"
            ok = False
            for attempt in range(15):
                seq += 1
                try:
                    st, val, _, lid = kv_get("127.0.0.1", read_port, seq, key, stale=False)
                    if st == STATUS_OK and val == expected:
                        ok = True
                        break
                    if st == STATUS_NOT_LEADER and 1 <= lid <= 5:
                        read_port = base_client + lid
                        continue
                except Exception:
                    pass
                read_port = base_client + ((attempt % 5) + 1)
                time.sleep(0.05)
            if not ok:
                raise RuntimeError(f"Durability verification failed for {key}")
            verified += 1

        print(f"  Wrote {num_keys} keys in {write_s:.2f} s ({num_keys / max(write_s, 1e-6):.1f} ops/s)")
        print(f"  Full 5-node WAL recovery restart time: {recovery_ms:.2f} ms")
        print(f"  Verified {verified}/{num_keys} keys intact after full cluster restart.")
        print("------------------------------------------------------------")

    finally:
        for i in range(1, 6):
            try:
                stop_node(i)
            except Exception:
                pass
        shutil.rmtree(tmp_dir, ignore_errors=True)


if __name__ == "__main__":
    main()
