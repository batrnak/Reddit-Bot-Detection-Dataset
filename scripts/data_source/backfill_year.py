"""Bổ sung các tháng Arctic Shift còn thiếu, giữ toàn bộ lịch sử Bronze/Silver."""

import argparse
from pathlib import Path
import re
import shutil


def silver_inventory():
    """Đọc cả tháng chưa đủ ba file để lần sau tiếp tục được sau lỗi giữa chừng."""
    from scripts.silver.common import BUCKET, SILVER_PREFIX, s3

    inventory = {}
    for kind in ("posts", "comments", "bot_users"):
        prefix = f"{SILVER_PREFIX}/{kind}/data/"
        pattern = re.compile(re.escape(prefix + kind + "_") + r"([0-9]{4}-(?:0[1-9]|1[0-2]))\.parquet$")
        pages = s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix)
        for page in pages:
            for obj in page.get("Contents", []):
                match = pattern.fullmatch(obj["Key"])
                if match is None:
                    if obj["Key"].endswith(".parquet"):
                        raise RuntimeError(f"Silver có tên file không hợp lệ: {obj['Key']}")
                    continue
                assert obj["Size"] > 0, f"Silver có file rỗng: {obj['Key']}"
                inventory.setdefault(match.group(1), set()).add(kind)
    return dict(sorted(inventory.items()))


def _prepare_month(month, work_dir, catalog):
    from scripts.data_source import download, split_botflags

    local = work_dir / month
    split_dir = local / "split"
    split_dir.mkdir(parents=True, exist_ok=True)
    download.TORRENT_DIR = work_dir / "torrents"

    def filter_dump(code, kind, filter_fn, minimum):
        download.DATA_DIR = local / code
        filtered = local / f"{kind}_{month}.jsonl"
        raw = download.zst_path(month, code)
        if not filtered.exists():
            existing = download.out_path(month, kind)
            if (code != "RS" or download.strict_marker(month).is_file()) and download.is_output_valid(existing, minimum):
                print(f"  → Dùng file đã lọc {existing}")
                return existing
            assert shutil.which("aria2c") and shutil.which("zstd"), "Thiếu aria2c hoặc zstd"
            if code == "RS":
                assert download.get_ripgrep_path(), "Thiếu ripgrep"
            torrent = download.download_torrent(month, catalog)
            assert torrent is not None, f"Thiếu torrent {month} trong catalog live"
            # DATA_DIR riêng theo kind, file aria2 tạo cho kind còn lại chỉ là file phụ.
            download.download_specific(torrent, month, {code}, remove_unselected=True)
            assert raw.is_file(), f"Thiếu dump {raw}"
            size = filter_fn(raw, filtered, f"{kind}-{month}", minimum)
            assert size is not None and size >= minimum, f"Filter {raw.name} chưa hoàn tất"
        assert filtered.stat().st_size > 100, f"File filter bị rỗng: {filtered}"
        # Chỉ dọn raw của kind đã filter xong trong thư mục backfill.
        download.delete_zst_safe(month, code)
        return filtered

    posts = filter_dump("RS", "posts", download.filter_posts_strict, download.MIN_POSTS_MATCH)
    split_botflags.split_posts(
        posts, split_dir / f"posts_{month}_botflag.jsonl", split_dir / f"posts_{month}_normal.jsonl",
    )
    comments = filter_dump("RC", "comments", download.filter_comments_python, download.MIN_COMMENTS_MATCH)
    split_botflags.split_comments_normal(comments, split_dir / f"comments_{month}_normal.jsonl")
    return split_dir


def _backfill_month(month, work_dir, catalog):
    from scripts.bronze import ingest2bronze
    from scripts.silver import build_bot_users, build_comments, build_posts
    from scripts.silver.common import BRONZE_PREFIX, BUCKET, SILVER_PREFIX, _head

    builders = {"posts": build_posts, "comments": build_comments, "bot_users": build_bot_users}
    silver = {kind: f"{SILVER_PREFIX}/{kind}/data/{kind}_{month}.parquet" for kind in builders}
    silver_heads = {kind: _head(key) for kind, key in silver.items()}
    assert all(meta is None or meta["ContentLength"] > 0 for meta in silver_heads.values()), (
        f"{month}: Silver có file rỗng"
    )
    missing = [kind for kind, meta in silver_heads.items() if meta is None]
    if not missing:
        print(f"{month}: đủ 3 file Silver, bỏ qua")
        return

    year, mon = month.split("-")
    bronze = {
        f"{kind}_{month}_{label}.jsonl": f"{BRONZE_PREFIX}/{kind}/year={year}/month={mon}/{label}.jsonl"
        for kind, labels in ingest2bronze.REQUIRED_LABELS.items()
        for label in labels
    }
    heads = {name: _head(key) for name, key in bronze.items()}
    assert all(meta is None or meta["ContentLength"] > 100 for meta in heads.values()), (
        f"{month}: Bronze có file rỗng"
    )
    if any(meta is None for meta in heads.values()):
        split_dir = _prepare_month(month, work_dir, catalog)
        output = f"s3://{BUCKET}/{ingest2bronze.BRONZE_PREFIX}"
        assert {path.name for path in split_dir.glob("*.jsonl")} == bronze.keys(), (
            f"{month}: file split lệch danh sách đầu vào Bronze"
        )
        result = ingest2bronze.main(local_dir=split_dir, output_dir=output)
        assert not result["n_failed"] and not result["unparsed"], f"{month}: Bronze chưa hoàn tất"
    for key in bronze.values():
        meta = _head(key)
        assert meta and meta["ContentLength"] > 100, f"Bronze thiếu dữ liệu: {key}"

    for kind in missing:
        builders[kind].main(months=[month])
        meta = _head(silver[kind])
        assert meta and meta["ContentLength"] > 0, f"Silver chưa ghi {silver[kind]}"
    print(f"{month}: đủ 3 file Silver")


def main(argv=None):
    from scripts.data_source.download import DEFAULT_START_MONTH, available_months, discover_torrents

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--end-month", help="Chốt tháng cuối; mặc định đến release liên tục mới nhất")
    parser.add_argument("--month", help="Chỉ bổ sung một tháng đã phát hành để kiểm tra")
    parser.add_argument("--work-dir", required=True, type=Path, help="Thư mục riêng để tải và lọc dump")
    args = parser.parse_args(argv)
    catalog = discover_torrents()
    inventory = silver_inventory()
    start = min(inventory) if inventory else DEFAULT_START_MONTH
    complete = {month for month, kinds in inventory.items() if len(kinds) == 3}
    if args.end_month and inventory and args.end_month < max(inventory):
        parser.error("--end-month không được cắt bỏ tháng Silver đang có")
    try:
        months = available_months(catalog, start, args.end_month, complete)
    except ValueError as error:
        parser.error(str(error))
    if not months:
        raise RuntimeError(f"Chưa có release đủ RS + RC từ {start}")
    if inventory and max(inventory) > months[-1]:
        raise RuntimeError("Silver có khoảng trống chưa được catalog xác nhận; không bỏ lịch sử")
    if args.month and args.month not in months:
        parser.error(f"--month phải nằm trong {months[0]} đến {months[-1]} đã phát hành liên tục")
    pending = [month for month in ((args.month,) if args.month else months) if month not in complete]
    print(f"Catalog live: đến {max(catalog)}; lịch sử: {months[0]} đến {months[-1]}")
    for month in pending:
        _backfill_month(month, args.work_dir.resolve(), catalog)
    if not pending:
        print("Không có tháng thiếu cần bổ sung.")
    if args.month is None:
        from scripts.gold.common import silver_months

        actual = tuple(silver_months(end_month=months[-1]))
        assert actual == months, "Silver sau backfill lệch danh sách tháng đã chọn"
        print(f"Silver đủ {len(months)} tháng, từ {months[0]} đến {months[-1]}")


if __name__ == "__main__":
    main()
