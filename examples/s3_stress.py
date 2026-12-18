#!/usr/bin/env python3
"""Concurrent S3 PUT/GET stress against OpenS3 (path-style SigV4 via boto3)."""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import hashlib
import json
import os
import statistics
import sys
import time

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError


def client(endpoint: str, ak: str, sk: str, *, max_pool: int = 64):
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=ak,
        aws_secret_access_key=sk,
        region_name="us-east-1",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            max_pool_connections=max(max_pool, 10),
        ),
    )


def ensure_bucket(s3, bucket: str) -> None:
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError:
        s3.create_bucket(Bucket=bucket)


def make_payload(size: int, seed: int) -> tuple[bytes, str]:
    parts: list[bytes] = []
    remaining = size
    n = 0
    while remaining > 0:
        n += 1
        block = hashlib.sha256(f"{seed}:{n}".encode()).digest() * 2048
        block = block[:remaining]
        parts.append(block)
        remaining -= len(block)
    data = b"".join(parts)
    return data, hashlib.sha256(data).hexdigest()


def summarize(name: str, samples: list[float], errors: list[str], total_bytes: int, wall: float) -> dict:
    ok = len(samples)
    out: dict = {
        "op": name,
        "ok": ok,
        "errors": len(errors),
        "wall_s": round(wall, 3),
        "ops_per_s": round(ok / wall, 2) if wall > 0 else 0,
        "mib_per_s": round((total_bytes / (1024 * 1024)) / wall, 2) if wall > 0 else 0,
    }
    if samples:
        s = sorted(samples)
        out["latency_ms"] = {
            "avg": round(statistics.mean(s) * 1000, 1),
            "p50": round(s[len(s) // 2] * 1000, 1),
            "p95": round(s[max(0, int(len(s) * 0.95) - 1)] * 1000, 1),
            "p99": round(s[max(0, int(len(s) * 0.99) - 1)] * 1000, 1),
            "max": round(s[-1] * 1000, 1),
        }
    if errors:
        uniq: list[str] = []
        for e in errors:
            if e not in uniq:
                uniq.append(e)
            if len(uniq) >= 5:
                break
        out["error_samples"] = uniq
    return out


def main() -> int:
    p = argparse.ArgumentParser(description="OpenS3 S3 stress (PUT then GET)")
    p.add_argument("--endpoint", default=os.environ.get("OPENS3_ENDPOINT", "http://127.0.0.1:30333"))
    p.add_argument("--access-key", default=os.environ.get("AWS_ACCESS_KEY_ID", "admin"))
    p.add_argument("--secret-key", default=os.environ.get("AWS_SECRET_ACCESS_KEY", "devsecretdevsecret"))
    p.add_argument("--bucket", default="stress")
    p.add_argument("--concurrency", type=int, default=32)
    p.add_argument("--objects", type=int, default=500)
    p.add_argument("--size", type=int, default=64 * 1024, help="object size in bytes")
    p.add_argument("--prefix", default=f"run-{int(time.time())}")
    p.add_argument("--skip-get", action="store_true")
    args = p.parse_args()

    print(
        f"endpoint={args.endpoint} bucket={args.bucket} objects={args.objects} "
        f"size={args.size} concurrency={args.concurrency}",
        flush=True,
    )

    # One shared client (connection pool sized for concurrency); reuse across all ops.
    s3 = client(
        args.endpoint,
        args.access_key,
        args.secret_key,
        max_pool=args.concurrency,
    )
    for i in range(60):
        try:
            ensure_bucket(s3, args.bucket)
            break
        except Exception as e:  # noqa: BLE001
            if i == 59:
                print(f"bucket setup failed: {e}", file=sys.stderr)
                return 1
            time.sleep(2)

    payload, digest = make_payload(args.size, seed=42)
    keys = [f"{args.prefix}/obj-{i:05d}" for i in range(args.objects)]

    def put_one(key: str) -> tuple[float, str | None]:
        t0 = time.perf_counter()
        try:
            s3.put_object(Bucket=args.bucket, Key=key, Body=payload)
            return time.perf_counter() - t0, None
        except Exception as e:  # noqa: BLE001
            return time.perf_counter() - t0, str(e)

    put_lat: list[float] = []
    put_err: list[str] = []
    put_ok_keys: list[str] = []
    t0 = time.perf_counter()
    with cf.ThreadPoolExecutor(max_workers=args.concurrency) as ex:
        futs = {ex.submit(put_one, k): k for k in keys}
        for fut in cf.as_completed(futs):
            key = futs[fut]
            lat, err = fut.result()
            if err:
                put_err.append(err)
            else:
                put_lat.append(lat)
                put_ok_keys.append(key)
    put_report = summarize("PUT", put_lat, put_err, len(put_lat) * args.size, time.perf_counter() - t0)
    print(json.dumps(put_report, indent=2), flush=True)

    get_report = None
    if not args.skip_get and put_ok_keys:

        def get_one(key: str) -> tuple[float, str | None, bool]:
            t0 = time.perf_counter()
            try:
                obj = s3.get_object(Bucket=args.bucket, Key=key)
                body = obj["Body"].read()
                lat = time.perf_counter() - t0
                return lat, None, hashlib.sha256(body).hexdigest() == digest
            except Exception as e:  # noqa: BLE001
                return time.perf_counter() - t0, str(e), False

        get_lat: list[float] = []
        get_err: list[str] = []
        mismatch = 0
        t1 = time.perf_counter()
        with cf.ThreadPoolExecutor(max_workers=args.concurrency) as ex:
            for lat, err, ok_hash in ex.map(get_one, put_ok_keys):
                if err:
                    get_err.append(err)
                else:
                    get_lat.append(lat)
                    if not ok_hash:
                        mismatch += 1
                        get_err.append("checksum_mismatch")
        get_report = summarize("GET", get_lat, get_err, len(get_lat) * args.size, time.perf_counter() - t1)
        get_report["checksum_mismatches"] = mismatch
        print(json.dumps(get_report, indent=2), flush=True)

    print("---")
    print(json.dumps({"put": put_report, "get": get_report}, indent=2))
    if put_report["errors"] > max(1, int(put_report["ok"] * 0.05)):
        return 2
    if get_report and get_report["errors"] > max(1, int(get_report["ok"] * 0.05)):
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
