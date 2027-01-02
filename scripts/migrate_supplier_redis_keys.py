#!/usr/bin/env python3
"""Safely migrate existing SmartProcure supplier Redis catalog keys
(smartprocure:platform:<id>:products) into per-product keys
(smartprocure:platform:<id>:product:<product_id>) without reinitializing
price, stock, probability, cooldown, or timestamp state.

Safety guarantees:
- Dry-run by default; requires --apply to write any keys.
- Uses SET ... NX so existing per-product keys are never overwritten.
- Never deletes or modifies the source :products keys.
- Supports --target-prefix for isolated rehearsal and --verify for round-trip checks.
"""

import argparse
import collections
import hashlib
import json
import subprocess
import sys


def make_redis_cmd(args, *redis_args):
    if args.docker_container:
        return ["docker", "exec", "-i", args.docker_container, "redis-cli", *redis_args]
    return [
        "redis-cli",
        "-h", args.redis_host,
        "-p", str(args.redis_port),
        "-n", str(args.redis_db),
        *redis_args,
    ]


def redis_get_raw(args, key):
    cmd = make_redis_cmd(args, "--raw", "GET", key)
    out = subprocess.check_output(cmd)
    if out.endswith(b"\n"):
        out = out[:-1]
    return out


def redis_exists(args, key):
    cmd = make_redis_cmd(args, "EXISTS", key)
    return subprocess.check_output(cmd).decode().strip() == "1"


def redis_set_nx(args, key, payload_bytes):
    cmd = make_redis_cmd(args, "-x", "SET", key, "NX")
    proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    stdout, stderr = proc.communicate(input=payload_bytes)
    if proc.returncode != 0:
        raise RuntimeError(f"redis SET NX failed for {key}: {stderr.decode().strip()}")
    return stdout.decode().strip() == "OK"


def redis_batch_set_nx(args, items):
    """Pipeline RESP commands for fast bulk SET NX without external deps."""
    if not items:
        return 0, 0
    buf = bytearray()
    for key, val in items:
        k_b = key.encode("utf-8")
        parts = [b"SET", k_b, val, b"NX"]
        buf.extend(f"*{len(parts)}\r\n".encode("ascii"))
        for p in parts:
            buf.extend(f"${len(p)}\r\n".encode("ascii"))
            buf.extend(p)
            buf.extend(b"\r\n")
    if args.docker_container:
        cmd = ["docker", "exec", "-i", args.docker_container, "redis-cli", "--pipe"]
    else:
        cmd = [
            "redis-cli",
            "-h", args.redis_host,
            "-p", str(args.redis_port),
            "-n", str(args.redis_db),
            "--pipe",
        ]
    proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    stdout, stderr = proc.communicate(input=bytes(buf))
    if proc.returncode != 0:
        raise RuntimeError(f"redis --pipe failed: {stderr.decode().strip()} {stdout.decode().strip()}")
    # Parse replies line? --pipe outputs summary only, e.g. "errors: 0, replies: 489"
    text = stdout.decode().strip()
    if "errors: 0" not in text:
        raise RuntimeError(f"redis --pipe reported errors: {text}")
    return len(items), text


def canonical_digest(obj):
    raw = json.dumps(obj, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def migrate_platform(args, platform_id):
    src_key = f"{args.source_prefix}:{platform_id}:products"
    raw = redis_get_raw(args, src_key)
    if not raw:
        print(f"[platform {platform_id}] SKIP: source key {src_key} is missing or empty")
        return {"platform_id": platform_id, "status": "missing"}

    rows = json.loads(raw.decode("utf-8"))
    if not isinstance(rows, list):
        raise ValueError(f"Source key {src_key} is not a JSON array")

    grouped = collections.defaultdict(list)
    for row in rows:
        pid = row.get("product_id")
        if pid is None:
            raise ValueError(f"Row missing product_id in {src_key}")
        grouped[int(pid)].append(row)

    items = []
    expected_digests = {}
    for pid in sorted(grouped.keys()):
        target_key = f"{args.target_prefix}:{platform_id}:product:{pid}"
        prod_rows = grouped[pid]
        payload = json.dumps(prod_rows, separators=(",", ":")).encode("utf-8")
        items.append((target_key, payload))
        expected_digests[target_key] = canonical_digest(prod_rows)

    mode = "APPLY" if args.apply else "DRY-RUN"
    pipe_summary = None
    if args.apply:
        _, pipe_summary = redis_batch_set_nx(args, items)

    verified = 0
    mismatches = 0
    if args.verify and args.apply:
        # Read back every written key via pipelined MGET chunks to verify exact state preservation
        chunk_size = 200
        keys = [k for k, _ in items]
        for i in range(0, len(keys), chunk_size):
            chunk = keys[i : i + chunk_size]
            # Use RESP via python socket-free docker exec? Use redis-cli MGET with --raw is unsafe for empty strings/newlines,
            # so verify per-key digests via JSON parse on non-empty lines or safe single GET for sampled / all keys.
            for k in chunk:
                got_raw = redis_get_raw(args, k)
                if not got_raw:
                    print(f"  MISSING after apply: {k}", file=sys.stderr)
                    mismatches += 1
                    continue
                got_obj = json.loads(got_raw.decode("utf-8"))
                if canonical_digest(got_obj) != expected_digests[k]:
                    print(f"  MISMATCH: {k}", file=sys.stderr)
                    mismatches += 1
                else:
                    verified += 1

    print(
        f"[platform {platform_id}] {mode}: src={src_key} rows={len(rows)} products={len(items)} "
        f"bytes={sum(len(v) for _, v in items):,}"
        + (f" pipe='{pipe_summary}'" if pipe_summary else "")
        + (f" verified={verified}/{len(items)} mismatches={mismatches}" if args.verify and args.apply else "")
    )
    if mismatches:
        raise RuntimeError(f"Verification failed for platform {platform_id}: {mismatches} mismatches")

    return {
        "platform_id": platform_id,
        "status": "ok",
        "rows": len(rows),
        "products": len(items),
        "payload_bytes": sum(len(v) for _, v in items),
        "verified": verified,
        "mismatches": mismatches,
    }


def main():
    parser = argparse.ArgumentParser(description="Migrate SmartProcure supplier Redis catalog keys to per-product keys.")
    parser.add_argument("--docker-container", default="smartprocure-redis", help="Redis Docker container name (empty string to use local redis-cli).")
    parser.add_argument("--redis-host", default="127.0.0.1")
    parser.add_argument("--redis-port", type=int, default=6379)
    parser.add_argument("--redis-db", type=int, default=0)
    parser.add_argument("--source-prefix", default="smartprocure:platform")
    parser.add_argument("--target-prefix", default="smartprocure:platform")
    parser.add_argument("--platforms", default="1,2,3,4,5,6,7,8")
    parser.add_argument("--apply", action="store_true", help="Write per-product keys using SET ... NX (default is dry-run).")
    parser.add_argument("--verify", action="store_true", help="Verify canonical JSON SHA-256 digest of every target key after --apply.")
    args = parser.parse_args()

    platforms = [int(x.strip()) for x in args.platforms.split(",") if x.strip()]
    results = [migrate_platform(args, pid) for pid in platforms]
    total_rows = sum(r.get("rows", 0) for r in results)
    total_prods = sum(r.get("products", 0) for r in results)
    print(f"SUMMARY: mode={'APPLY' if args.apply else 'DRY-RUN'} platforms={len(results)} total_products={total_prods} total_rows={total_rows}")


if __name__ == "__main__":
    main()
