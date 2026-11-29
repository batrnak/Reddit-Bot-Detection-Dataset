# scripts/ingest/load_community_flags.py
"""
Upload NGUYÊN BẢN các file JSONL đã tách lên bronze S3 (idempotent).

Đặc điểm:
  - KHÔNG xoá file local.
  - Đọc manifest cũ trên S3 → so sha256 → chỉ upload file còn thiếu.
  - File đã ghi mà khác local hoặc manifest phải được kiểm tra, không tự ghi đè.
  - File stale (comments_*_botflag.jsonl) tự động skip, không raise.
  - Nếu upload fail → giữ file local, không đánh dấu vào manifest.
"""

import argparse
import json
import hashlib
import re
import os
from pathlib import Path
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError

from scripts.utils.storage import put_file, put_bytes


FLAGS_DIR      = Path("C:/arctic_filtered/split")
DEFAULT_BUCKET = "data-pipeline-datalake-537390611425"
BRONZE_PREFIX  = "bronze/arctic_shift"
BUCKET = os.environ.get("DATALAKE_BUCKET", DEFAULT_BUCKET)

# Pattern: {kind}_{YYYY-MM}_{label}.jsonl
NAME_RE = re.compile(r"^(posts|comments)_(\d{4}-\d{2})_(botflag|normal)\.jsonl$")

# Label bắt buộc theo kind:
#   posts    -> botflag + normal
#   comments -> chỉ normal (botflag đã bỏ ở split_botflag)
REQUIRED_LABELS = {
    "posts":    ("botflag", "normal"),
    "comments": ("normal",),
}


# ================== HELPER ==================

def _sha256_of_file(path: Path, chunk=8 * 1024 * 1024) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while b := f.read(chunk):
            h.update(b)
    return h.hexdigest()


def _sha256_of_remote(s3, bucket: str, key: str, chunk=8 * 1024 * 1024) -> str:
    """Chỉ đọc khi upload trước bị ngắt trước lúc ghi manifest; không ghi lại object."""
    body = s3.get_object(Bucket=bucket, Key=key)["Body"]
    h = hashlib.sha256()
    try:
        while data := body.read(chunk):
            h.update(data)
    finally:
        body.close()
    return h.hexdigest()


def _manifest_entry(src, kind, ym, label, dest, size, sha):
    return {
        "bytes": size, "sha256": sha, "source_path": str(src), "dest": dest,
        "kind": kind, "ym": ym, "label": label,
        "loaded_at": datetime.now(timezone.utc).isoformat(),
    }


def _parse_s3_uri(uri: str):
    """s3://bucket/prefix → (bucket, prefix)"""
    if not uri.startswith("s3://"):
        raise ValueError(f"Không phải S3 URI: {uri}")
    bucket, _, prefix = uri[5:].partition("/")
    return bucket, prefix.rstrip("/")


def _load_remote_manifest(output_dir: str) -> dict:
    """
    Đọc manifest mới nhất trên S3 (nếu có).
    Trả về {filename: info} hoặc {} nếu chưa có; lỗi đọc phải dừng.
    """
    try:
        bucket, prefix = _parse_s3_uri(output_dir)
        s3 = boto3.client("s3")

        pages = s3.get_paginator("list_objects_v2").paginate(
            Bucket=bucket, Prefix=f"{prefix}/raw/_manifest_",
        )
        objects = [obj for page in pages for obj in page.get("Contents", [])]
        if not objects:
            print("  ℹ️  Chưa có manifest cũ trên S3.")
            return {}

        latest = max(objects, key=lambda x: (x["LastModified"], x["Key"]))
        print(f"  📖 Đọc manifest cũ: {latest['Key']}")
        data = s3.get_object(Bucket=bucket, Key=latest["Key"])["Body"].read()
        old = json.loads(data)["manifest"]
        if not isinstance(old, dict):
            raise ValueError("manifest phải là object")
        print(f"     → {len(old)} entry cũ.")
        return old
    except Exception as e:
        raise RuntimeError(f"Không đọc được manifest Bronze: {output_dir}: {e}") from e


# ================== MAIN ==================

def main(local_dir=None, output_dir="", **ctx):
    """
    Upload file JSONL lên bronze S3, idempotent theo sha256.
    Partition: raw/{kind}/year={Y}/month={M}/{label}.jsonl
    """
    if not output_dir:
        output_dir = f"s3://{BUCKET}/{BRONZE_PREFIX}"

    if not output_dir.startswith("s3://"):
        raise RuntimeError(f"output_dir phải dạng s3://..., nhận được: {output_dir!r}")
    output_dir = output_dir.rstrip("/")

    base = Path(local_dir or FLAGS_DIR)
    if not base.exists():
        raise RuntimeError(f"Không tìm thấy thư mục: {base}")

    files_all = sorted(base.glob("*.jsonl"))
    if not files_all:
        raise RuntimeError(f"Không có file .jsonl nào trong {base}")

    # ---------- Lọc stale (comments_*_botflag.jsonl) ----------
    stale = [
        f for f in files_all
        if f.name.startswith("comments_") and f.name.endswith("_botflag.jsonl")
    ]
    if stale:
        print(f"  ℹ️  Bỏ qua {len(stale)} file stale: {[f.name for f in stale]}")
        files = [f for f in files_all if f not in stale]
    else:
        files = files_all

    # ---------- Kiểm tra completeness ----------
    found = {tuple(m.groups()) for f in files if (m := NAME_RE.match(f.name))}
    months = {ym for _, ym, _ in found}
    if not months:
        raise RuntimeError(f"Không có file nguồn hợp lệ trong {base}")
    for ym in months:
        if datetime.strptime(ym, "%Y-%m").strftime("%Y-%m") != ym:
            raise RuntimeError(f"Tháng không hợp lệ: {ym}")

    incomplete = sorted(
        (k, ym, lbl)
        for ym in months
        for k, labels in REQUIRED_LABELS.items()
        for lbl in labels
        if (k, ym, lbl) not in found
    )
    if incomplete:
        raise RuntimeError(f"Thiếu file bắt buộc: {incomplete}")

    # Không cho file rỗng
    for f in files:
        if f.stat().st_size == 0:
            raise RuntimeError(f"{f.name} rỗng, kiểm tra lại split_botflag")

    # ---------- Header ----------
    print(f"Bucket    : {BUCKET}")
    print(f"Prefix    : {BRONZE_PREFIX}")
    print(f"Local dir : {base}")
    print(f"Output    : {output_dir}")
    print(f"Local     : {len(files)} file (bỏ {len(stale)} stale)\n")

    # ---------- Đọc manifest cũ ----------
    old_manifest = _load_remote_manifest(output_dir)
    print()

    # ---------- Upload idempotent ----------
    manifest = dict(old_manifest)
    unparsed   = []
    n_uploaded = 0
    n_skipped  = 0
    n_failed   = 0
    n_adopted  = 0
    bucket, _ = _parse_s3_uri(output_dir)
    s3 = boto3.client("s3")
    uploads = []

    # Kiểm tra toàn bộ trước khi ghi; không ghi đè lịch sử khi local đã đổi.
    for src in files:
        m = NAME_RE.match(src.name)
        if not m:
            print(f"  ⚠️  Không nhận diện: {src.name} → bỏ qua")
            unparsed.append(src.name)
            continue

        kind, ym, label = m.groups()
        year, month = ym.split("-")
        dest = f"{output_dir}/raw/{kind}/year={year}/month={month}/{label}.jsonl"

        size = src.stat().st_size
        local_sha = _sha256_of_file(src)

        _, key = _parse_s3_uri(dest)
        try:
            remote = s3.head_object(Bucket=bucket, Key=key)
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") not in ("404", "NoSuchKey", "NotFound"):
                raise
            remote = None

        old = old_manifest.get(src.name)
        if old is not None and (old.get("dest") != dest
                                or old.get("sha256") != local_sha or old.get("bytes") != size):
            raise RuntimeError(
                f"Local không khớp manifest lịch sử: {src.name}; "
                "giữ nguyên Bronze, cần kiểm tra trước khi sửa."
            )
        if remote is not None:
            if remote["ContentLength"] != size:
                raise RuntimeError(
                    f"Bronze đã tồn tại nhưng kích thước không khớp local: {dest}; "
                    "giữ nguyên file đã ghi, cần kiểm tra trước khi sửa."
                )
            if old is None:
                print(f"  Kiểm tra SHA256 object chưa có manifest: {src.name}")
                if _sha256_of_remote(s3, bucket, key) != local_sha:
                    raise RuntimeError(f"Bronze chưa có manifest và SHA256 khác local: {dest}")
                old = _manifest_entry(src, kind, ym, label, dest, size, local_sha)
                n_adopted += 1
            print(f"  ⏭️  {src.name} không đổi → skip ({size/1024/1024:.1f} MB)")
            manifest[src.name] = old          # giữ nguyên entry cũ
            n_skipped += 1
            continue
        uploads.append((src, kind, ym, label, dest, size, local_sha, old))

    for src, kind, ym, label, dest, size, local_sha, old in uploads:
        try:
            put_file(dest, src)
        except Exception as e:
            print(f"  ❌ {src.name} upload fail: {type(e).__name__}: {e}")
            n_failed += 1
            continue

        manifest[src.name] = _manifest_entry(src, kind, ym, label, dest, size, local_sha)
        tag = "đổi" if old else "mới"
        print(f"  ✅ {src.name} → {dest}  ({size/1024/1024:.1f} MB, {tag})")
        n_uploaded += 1

    if not manifest:
        raise RuntimeError("Không có file nào upload được.")

    # ---------- Manifest ----------
    months = sorted({info["ym"] for info in manifest.values()})
    manifest_name = (
        f"_manifest_{months[0]}.json"
        if len(months) == 1
        else f"_manifest_{months[0]}_to_{months[-1]}.json"
    )
    if n_uploaded or n_adopted:
        put_bytes(
            f"{output_dir}/raw/{manifest_name}",
            json.dumps(
                {
                    "manifest":       manifest,
                    "unparsed":       unparsed,
                    "stale_skipped":  [f.name for f in stale],
                },
                indent=2,
                ensure_ascii=False,
            ).encode("utf-8"),
        )

    print(f"\n📊 Upload: {n_uploaded} mới/đổi | {n_skipped} skip | {n_failed} fail")
    print(f"📄 Manifest: {output_dir}/raw/{manifest_name}")
    if unparsed:
        print(f"   ⚠️  Unparsed: {unparsed}")
    if stale:
        print(f"   ℹ️  Stale skipped: {[f.name for f in stale]}")
    if n_failed:
        raise RuntimeError(
            f"{n_failed} file upload fail. Manifest đã ghi, "
            f"chạy lại sẽ chỉ upload phần thiếu."
        )
    return {
        "n_files":       len(manifest),
        "n_uploaded":    n_uploaded,
        "n_skipped":     n_skipped,
        "n_failed":      n_failed,
        "months":        months,
        "unparsed":      unparsed,
        "stale_skipped": [f.name for f in stale],
    }


# ================== ENTRY POINT ==================

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Upload JSONL đã tách lên Bronze S3")
    parser.add_argument("output_dir", nargs="?", default=f"s3://{BUCKET}/{BRONZE_PREFIX}")
    args = parser.parse_args()

    print("=" * 60)
    print("Ingest Community Flags → Bronze S3 (idempotent)")
    print("=" * 60)
    print(f"Output: {args.output_dir}\n")

    result = main(output_dir=args.output_dir)

    print("\n" + "=" * 60)
    print("✅ HOÀN TẤT")
    print("=" * 60)
    print(result)
