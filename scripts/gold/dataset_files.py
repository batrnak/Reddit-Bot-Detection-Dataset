"""Ghi, kiểm tra và xuất bản dataset theo cấu trúc BotSim và Silver."""

import csv
import json
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

import polars as pl
import pyarrow.parquet as pq

from scripts.gold.common import MIN_EVENTS, silver_keys
from scripts.silver.common import BUCKET, s3


POST_COLUMNS = ["submission_id", "author_name", "title", "selftext", "score",
                "num_comments", "upvote_ratio", "created_utc", "subreddit", "url", "permalink", "ingest_month"]
COMMENT_COLUMNS = ["comment_id", "author_name", "body", "score", "link_id",
                   "parent_id", "created_utc", "subreddit", "permalink", "ingest_month"]
CSV_FIELDS = ["user_id", "name", "description", "submission_num", "comment_num",
              "character_setting", "comment_num_1", "comment_num_2", "subreddit"]
FULL_CSV_FIELDS = [*CSV_FIELDS, "label", "split"]
ACTIVITY_GROUPS = ("posts", "comment_1", "comment_2")
TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S"
FORMAT_NOTE = ("Users.csv xếp User trước Bot. Đọc counts_by_label.User trong report.json để xác định nhãn. "
               "comment_2 chứa reply ở nhiều độ sâu. level và levels là null khi thiếu chuỗi parent.")
FULL_FORMAT_NOTE = ("Users.csv ghi label và split trực tiếp. JSON giữ các trường activity trong Silver, "
                    "timestamp UTC đến microsecond. level và levels là null khi thiếu chuỗi parent.")


def _timestamp(value):
    assert value is not None and value.tzinfo is not None, "Timestamp thiếu hoặc không có timezone"
    return value.astimezone(timezone.utc).strftime(TIMESTAMP_FORMAT)


def _silver_batches(*, months=None):
    with tempfile.TemporaryDirectory(prefix="reddit_binary_silver_") as tmp:
        for kind, columns in (("posts", POST_COLUMNS), ("comments", COMMENT_COLUMNS)):
            for index, key in enumerate(silver_keys(kind, months=months)):
                path = Path(tmp) / f"{kind}_{index}.parquet"
                print(f"  Tải {key}")
                s3.download_file(BUCKET, key, str(path))
                with pq.ParquetFile(path) as parquet:
                    for batch in parquet.iter_batches(batch_size=50000, columns=columns):
                        yield kind, pl.from_arrow(batch)
                path.unlink()


def _store_events(conn, kind, frame, count):
    id_column, columns = ("submission_id", POST_COLUMNS) if kind == "posts" else ("comment_id", COMMENT_COLUMNS)
    rows = []
    for event in frame.select(columns).iter_rows(named=True):
        item_id, uid, sub = event[id_column], event["author_name"], event["subreddit"]
        assert item_id and uid and sub, "Activity thiếu ID, author hoặc subreddit"
        timestamp = event["created_utc"]
        assert timestamp is not None and timestamp.tzinfo is not None, "Activity thiếu UTC timestamp"
        event["created_utc"] = timestamp.astimezone(timezone.utc).isoformat(timespec="microseconds")
        category = "posts"
        if kind == "comments":
            parent = event["parent_id"]
            assert isinstance(parent, str) and parent.startswith(("t1_", "t3_")), "parent_id thiếu hoặc không hợp lệ"
            category = "comment_1" if parent.startswith("t3_") else "comment_2"
        count[category] += 1
        rows.append((uid, category, event["created_utc"], item_id, sub,
                     json.dumps(event, ensure_ascii=False, allow_nan=False)))
    conn.executemany("INSERT INTO events VALUES (?, ?, ?, ?, ?, ?)", rows)


def _stage_events(conn, selection, *, months=None):
    """Lưu các event hợp lệ với schema Silver để dùng chung cho hai bản export."""
    count = dict.fromkeys(ACTIVITY_GROUPS, 0)
    for kind, batch in _silver_batches(months=months):
        df = batch.join(selection, left_on="author_name", right_on="user_id", how="inner")
        assert df.filter(pl.col("created_utc").is_null()).is_empty(), "Activity thiếu created_utc"
        df = df.filter(
            pl.when(pl.col("flagged_at").is_not_null())
            .then(pl.col("created_utc") < pl.col("feature_cutoff_ts"))
            .otherwise(pl.col("created_utc") <= pl.col("feature_cutoff_ts"))
        )
        _store_events(conn, kind, df, count)
    conn.commit()
    print(f"  Activity sau cutoff: {count}")
    return count


def _comment_depths(conn):
    parents = {}
    for item_id, event_json in conn.execute("SELECT item_id, event_json FROM events WHERE category != 'posts'"):
        assert item_id not in parents, f"Trùng comment_id: {item_id}"
        parents[item_id] = json.loads(event_json)["parent_id"]

    depths = {}
    for item_id in parents:
        chain = []
        current = item_id
        while current in parents and current not in depths:
            chain.append(current)
            depths[current] = None
            parent_id = parents[current]
            if parent_id.startswith("t3_"):
                depth = 0
                break
            assert parent_id.startswith("t1_"), f"Parent không hợp lệ: {parent_id}"
            current = parent_id[3:]
        else:
            depth = depths.get(current)
        for comment_id in reversed(chain):
            if depth is not None:
                depth += 1
                depths[comment_id] = depth
    return depths


def _botsim_event(event, category):
    ts = _timestamp(datetime.fromisoformat(event["created_utc"]))
    if category == "posts":
        text = " ".join(s for s in (event["title"], event["selftext"]) if s).strip()
        return {"submission_id": event["submission_id"], "author_name": event["author_name"], "posts": text,
                "score": event["score"], "num_comments": event["num_comments"],
                "upvote_ratio": event["upvote_ratio"], "created_utc": ts, "subreddit": event["subreddit"]}
    return {"comment_id": event["comment_id"], "comment_author_name": event["author_name"],
            "comment_score": event["score"], "comment_body": event["body"], "link_id": event["link_id"],
            "parent_id": event["parent_id"], "subreddit": event["subreddit"], "created_utc": ts}


def _write_files(conn, selection, destination, *, full=False):
    cursor = conn.cursor()
    depths = _comment_depths(conn)
    count_format = "{:d}" if full else "{:d}.0"
    with (destination / "Users.csv").open("w", newline="", encoding="utf-8") as csvfile, \
            (destination / "user_post_comment.json").open("w", encoding="utf-8", newline="\n") as jsonfile:
        writer = csv.DictWriter(csvfile, fieldnames=FULL_CSV_FIELDS if full else CSV_FIELDS)
        writer.writeheader()
        jsonfile.write("{\n")
        first_user = True
        # BotSim gốc xếp human trước bot. report.json lưu số dòng từng lớp.
        for row in selection.sort(["label", "user_id"], descending=[True, False]).iter_rows(named=True):
            uid = row["user_id"]
            counts = dict(cursor.execute("SELECT category, count(*) FROM events WHERE user_id=? GROUP BY category", (uid,)))
            n_posts = counts.get("posts", 0)
            n1, n2 = counts.get("comment_1", 0), counts.get("comment_2", 0)
            assert n_posts + n1 + n2 >= MIN_EVENTS, f"{uid}: số activity sau cutoff không đủ"
            subs = [r[0] for r in cursor.execute("SELECT DISTINCT subreddit FROM events WHERE user_id=? ORDER BY subreddit", (uid,))]
            user = {"user_id": uid, "name": uid, "description": "", "submission_num": count_format.format(n_posts),
                    "comment_num": count_format.format(n1 + n2), "character_setting": "",
                    "comment_num_1": count_format.format(n1), "comment_num_2": count_format.format(n2),
                    "subreddit": repr(subs)}
            if full:
                user.update(label=row["label"], split=row["split"])
            writer.writerow(user)
            if not first_user:
                jsonfile.write(",\n")
            first_user = False
            jsonfile.write(f"    {json.dumps(uid, ensure_ascii=False)}: {{\n")
            for index, category in enumerate(ACTIVITY_GROUPS):
                if index:
                    jsonfile.write(",\n")
                jsonfile.write(f'        "{category}": [')
                first_event = True
                for (event_json,) in cursor.execute(
                        "SELECT event_json FROM events WHERE user_id=? AND category=? ORDER BY ts,item_id", (uid, category)):
                    event = json.loads(event_json)
                    if not full:
                        event = _botsim_event(event, category)
                    if category != "posts":
                        depth = depths[event["comment_id"]]
                        event["level"] = float(depth) if depth is not None else None
                        if category == "comment_2":
                            event["levels"] = event["level"]
                    if not first_event:
                        jsonfile.write(",")
                    first_event = False
                    record = json.dumps(event, ensure_ascii=False, allow_nan=False, indent=4)
                    jsonfile.write("\n            " + record.replace("\n", "\n            "))
                if not first_event:
                    jsonfile.write("\n        ")
                jsonfile.write("]")
            jsonfile.write("\n    }")
        jsonfile.write("}\n" if first_user else "\n}\n")


def _validate_files(selection, destination, *, full=False):
    """Đọc lại từng user, chặn JSON/CSV hỏng trước khi công bố."""
    expected = selection.sort(["label", "user_id"], descending=[True, False])
    fields = FULL_CSV_FIELDS if full else CSV_FIELDS
    count_format = "{:d}" if full else "{:d}.0"
    full_fields = {"posts": set(POST_COLUMNS), "comment_1": {*COMMENT_COLUMNS, "level"},
                   "comment_2": {*COMMENT_COLUMNS, "level", "levels"}}
    max_account_bytes = 64 * 1024 * 1024
    with (destination / "Users.csv").open("r", newline="", encoding="utf-8") as csvfile, \
            (destination / "user_post_comment.json").open("rb") as jsonfile:
        reader = csv.DictReader(csvfile)
        assert reader.fieldnames == fields, "CSV sai schema"
        assert jsonfile.readline() == b"{\n", "JSON thiếu mở object"
        for i, item in enumerate(expected.iter_rows(named=True)):
            row = next(reader, None)
            assert row is not None and row["user_id"] == row["name"] == item["user_id"], "CSV sai identity hoặc thứ tự nhãn"
            if full:
                assert row["label"] == str(item["label"]) and row["label"] in ("0", "1"), "CSV sai nhãn"
                assert row["split"] == item["split"] and row["split"] in ("train", "val", "test"), "CSV sai split"
            payload = bytearray()
            while True:
                remaining = max_account_bytes - len(payload)
                line = jsonfile.readline(remaining + 1)
                assert len(line) <= remaining and line.endswith(b"\n"), "JSON một user quá lớn hoặc thiếu newline"
                payload.extend(line)
                if line in (b"    },\n", b"    }\n"):
                    break
            has_comma = line == b"    },\n"
            assert has_comma == (i < expected.height - 1), "JSON sai dấu phân cách giữa các user"
            if has_comma:
                del payload[-2]
            single = json.loads(b"{" + payload + b"}")
            assert list(single) == [item["user_id"]], "JSON sai key"
            events = single[item["user_id"]]
            assert tuple(events) == ACTIVITY_GROUPS, "JSON sai danh sách activity"
            assert row["submission_num"] == count_format.format(len(events["posts"]))
            assert row["comment_num_1"] == count_format.format(len(events["comment_1"]))
            assert row["comment_num_2"] == count_format.format(len(events["comment_2"]))
            assert row["comment_num"] == count_format.format(len(events["comment_1"]) + len(events["comment_2"]))
            for category, records in events.items():
                for record in records:
                    timestamp = datetime.fromisoformat(record["created_utc"])
                    if full:
                        assert set(record) == full_fields[category], "Activity sai schema Silver"
                        assert record["author_name"] == item["user_id"], "Activity sai author"
                        assert timestamp.tzinfo == timezone.utc and timestamp.isoformat(timespec="microseconds") == record["created_utc"]
                    else:
                        assert timestamp.strftime(TIMESTAMP_FORMAT) == record["created_utc"], "Timestamp sai format BotSim"
                    if category == "comment_1":
                        assert isinstance(record["level"], float) and record["level"] == 1.0
                    if category == "comment_2":
                        depth = record["level"]
                        assert record["levels"] == depth and (depth is None or isinstance(depth, float) and depth >= 2.0)
        assert next(reader, None) is None, "CSV dư rows"
        assert jsonfile.readline() == b"}\n" and jsonfile.read(1) == b"", "JSON thiếu đóng hoặc dư dữ liệu"


def _publish_staged(stage, destination):
    """Công bố thư mục đã kiểm tra. Windows có thể cần di chuyển từng file."""
    stage = stage.resolve(strict=True)
    parent = destination.parent.resolve(strict=True)
    destination = parent / destination.name
    assert stage != parent and stage.is_relative_to(parent), "Stage phải nằm trong thư mục đích"
    names = ("Users.csv", "user_post_comment.json")
    assert all((stage / name).is_file() for name in names), "Stage thiếu file"
    assert not destination.exists() and not destination.is_symlink(), f"Version đã tồn tại: {destination}"
    try:
        stage.rename(destination)
        return
    except PermissionError:
        print("  Không thể đổi tên thư mục stage, thử publish từng file.")

    files = sorted(path for path in stage.rglob("*") if path.is_file())
    assert all(path.resolve().is_relative_to(stage) for path in files), "File stage nằm ngoài thư mục"

    def move_file(source, target):
        assert not target.exists(), f"File đích đã tồn tại: {target}"
        for attempt in range(10):
            try:
                source.replace(target)
                return
            except PermissionError:
                if attempt == 9:
                    raise
                time.sleep(0.5)

    destination.mkdir(exist_ok=False)
    created_dirs = [destination]
    moved = []
    try:
        for source in files:
            target = destination / source.relative_to(stage)
            if target.parent != destination and target.parent not in created_dirs:
                target.parent.mkdir(exist_ok=False)
                created_dirs.append(target.parent)
            move_file(source, target)
            moved.append((source, target))
    except Exception as error:
        try:
            for source, target in reversed(moved):
                move_file(target, source)
            for directory in reversed(created_dirs):
                directory.rmdir()
        except Exception as rollback_error:
            raise RuntimeError(f"Rollback chưa hoàn tất, kiểm tra {destination}") from rollback_error
        raise RuntimeError(f"Không thể publish version {destination}") from error
