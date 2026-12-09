"""Concurrent write testbench for the Distributed File System.

Validates:
1. High-contention concurrent appends to a shared file (offset serialization,
   zero lost/interleaved records, and chunk-boundary rollover).
2. Byte-for-byte replica consistency across all chunk servers hosting a chunk.
3. Parallel multi-client file uploads (PUT) and same-file overwrite races.
"""

import hashlib
import os
import sys
import tempfile
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from client import append_bytes, delete_file, get_file, put_file
from common import CHUNK_SIZE, MASTER_URL, req, req_json


def verify_all_replicas_identical(dfs_name):
    """Fetch every chunk from EVERY replica directly and assert identical SHA-256."""
    info = req_json(f"{MASTER_URL}/files/info?{urllib.parse.urlencode({'name': dfs_name})}")
    assert info["chunks"], f"{dfs_name} has no allocated chunks"

    for idx, chunk in enumerate(info["chunks"]):
        cid = chunk["chunk_id"]
        replicas = chunk["replicas"]
        assert len(replicas) >= 1, f"chunk {cid} has no alive replicas"

        digests = {}
        for addr in replicas:
            _, raw = req(f"http://{addr}/chunk/{cid}")
            digests[addr] = (len(raw), hashlib.sha256(raw).hexdigest())

        unique_states = set(digests.values())
        assert len(unique_states) == 1, (
            f"Replica divergence on {dfs_name} chunk[{idx}] ({cid[:8]}): {digests}"
        )


def test_concurrent_same_file_appends(threads=8, appends_per_thread=50, payload_bytes=256):
    """Test 1: High-contention appends to a single shared file."""
    dfs_name = f"tb_conc_append_{int(time.time())}"
    expected = set()
    pad = "X" * max(0, payload_bytes - 32)

    for tid in range(threads):
        for seq in range(appends_per_thread):
            expected.add(f"T{tid:02d}|S{seq:04d}|{pad}\n")

    def worker(tid):
        for seq in range(appends_per_thread):
            record = f"T{tid:02d}|S{seq:04d}|{pad}\n".encode("utf-8")
            append_bytes(dfs_name, record)

    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=threads) as pool:
        futs = [pool.submit(worker, tid) for tid in range(threads)]
        for f in futs:
            f.result()
    elapsed = time.perf_counter() - t0

    # 1. Verify every replica holds the exact same bytes
    verify_all_replicas_identical(dfs_name)

    # 2. Verify every single record arrived intact with no interleaving
    with tempfile.TemporaryDirectory() as tmp:
        out_path = os.path.join(tmp, "merged.txt")
        get_file(dfs_name, out_path)
        with open(out_path, "r", encoding="utf-8") as f:
            actual_lines = f.readlines()

    delete_file(dfs_name)

    total_ops = threads * appends_per_thread
    assert len(actual_lines) == total_ops, (
        f"Lost/extra records: expected {total_ops}, got {len(actual_lines)}"
    )
    assert set(actual_lines) == expected, "Record corruption or interleaving detected!"
    print(
        f"[PASS] Concurrent same-file appends ({threads} threads x {appends_per_thread} = "
        f"{total_ops} ops): {elapsed:.3f}s ({total_ops / elapsed:.1f} ops/s), all replicas identical"
    )


def test_concurrent_append_chunk_rollover(threads=6, appends_per_thread=40):
    """Test 2: Concurrent appends crossing the CHUNK_SIZE boundary (4096 -> new chunk)."""
    dfs_name = f"tb_conc_rollover_{int(time.time())}"
    # Choose record size so total bytes exceed CHUNK_SIZE (~1.5x CHUNK_SIZE)
    total_ops = threads * appends_per_thread
    record_size = max(128, (int(CHUNK_SIZE * 1.5)) // total_ops)
    expected = set()

    for tid in range(threads):
        for seq in range(appends_per_thread):
            prefix = f"R|T{tid:02d}|S{seq:04d}|"
            line = prefix + ("D" * (record_size - len(prefix) - 1)) + "\n"
            expected.add(line)

    def worker(tid):
        for seq in range(appends_per_thread):
            prefix = f"R|T{tid:02d}|S{seq:04d}|"
            line = prefix + ("D" * (record_size - len(prefix) - 1)) + "\n"
            append_bytes(dfs_name, line.encode("utf-8"))

    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=threads) as pool:
        for f in [pool.submit(worker, tid) for tid in range(threads)]:
            f.result()
    elapsed = time.perf_counter() - t0

    info = req_json(f"{MASTER_URL}/files/info?{urllib.parse.urlencode({'name': dfs_name})}")
    assert len(info["chunks"]) >= 2, f"Expected multi-chunk rollover, got {len(info['chunks'])} chunk(s)"
    verify_all_replicas_identical(dfs_name)

    with tempfile.TemporaryDirectory() as tmp:
        out_path = os.path.join(tmp, "rollover.txt")
        get_file(dfs_name, out_path)
        with open(out_path, "r", encoding="utf-8") as f:
            actual_lines = f.readlines()

    delete_file(dfs_name)
    assert len(actual_lines) == total_ops and set(actual_lines) == expected
    print(
        f"[PASS] Concurrent append chunk-rollover ({len(info['chunks'])} chunks, "
        f"{total_ops} ops): {elapsed:.3f}s, all replicas identical"
    )


def test_concurrent_multi_file_puts(clients=6, file_size_kb=512):
    """Test 3: Multiple clients uploading distinct files simultaneously."""
    ts = int(time.time())
    expected_hashes = {}

    with tempfile.TemporaryDirectory() as tmp:
        def upload_worker(cid):
            local_src = os.path.join(tmp, f"src_{cid}.bin")
            remote_name = f"tb_conc_put_{ts}_{cid}.bin"
            payload = os.urandom(file_size_kb * 1024)
            with open(local_src, "wb") as f:
                f.write(payload)
            expected_hashes[remote_name] = hashlib.sha256(payload).hexdigest()
            put_file(local_src, remote_name, workers=2)
            return remote_name

        t0 = time.perf_counter()
        with ThreadPoolExecutor(max_workers=clients) as pool:
            remote_names = [f.result() for f in [pool.submit(upload_worker, i) for i in range(clients)]]
        elapsed = time.perf_counter() - t0

        for rname in remote_names:
            verify_all_replicas_identical(rname)
            local_dst = os.path.join(tmp, f"dst_{rname}")
            get_file(rname, local_dst, workers=2)
            with open(local_dst, "rb") as f:
                actual_sha = hashlib.sha256(f.read()).hexdigest()
            assert actual_sha == expected_hashes[rname], f"Hash mismatch on {rname}"
            delete_file(rname)

    total_mb = (clients * file_size_kb) / 1024
    print(
        f"[PASS] Concurrent multi-client PUTs ({clients} files x {file_size_kb} KiB = "
        f"{total_mb:.2f} MiB): {elapsed:.3f}s ({total_mb / elapsed:.2f} MiB/s)"
    )


def test_concurrent_same_file_overwrites(clients=4, file_size_kb=256):
    """Test 4: Racing PUT overwrites to the same filename leave a valid, non-divergent file."""
    remote_name = f"tb_conc_overwrite_{int(time.time())}.bin"
    candidate_hashes = set()

    with tempfile.TemporaryDirectory() as tmp:
        def overwrite_worker(cid):
            local_src = os.path.join(tmp, f"ow_{cid}.bin")
            payload = os.urandom(file_size_kb * 1024)
            with open(local_src, "wb") as f:
                f.write(payload)
            candidate_hashes.add(hashlib.sha256(payload).hexdigest())
            put_file(local_src, remote_name, workers=2)

        with ThreadPoolExecutor(max_workers=clients) as pool:
            for f in [pool.submit(overwrite_worker, i) for i in range(clients)]:
                f.result()

        # Whichever client won the final metadata update, all replicas of that version must match
        verify_all_replicas_identical(remote_name)
        local_dst = os.path.join(tmp, "ow_final.bin")
        get_file(remote_name, local_dst)
        with open(local_dst, "rb") as f:
            final_sha = hashlib.sha256(f.read()).hexdigest()

    delete_file(remote_name)
    assert final_sha in candidate_hashes, "Final file bytes do not match any writer's payload!"
    print(f"[PASS] Concurrent same-file overwrites ({clients} writers): clean winner, zero divergence")


if __name__ == "__main__":
    print("=== Running Concurrent Write Testbench ===")
    test_concurrent_same_file_appends()
    test_concurrent_append_chunk_rollover()
    test_concurrent_multi_file_puts()
    test_concurrent_same_file_overwrites()
    print("=== All Concurrent Write Tests Passed ===")