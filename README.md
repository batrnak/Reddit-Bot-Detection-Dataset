# Reddit Bot Detection Dataset

Dataset này dùng để huấn luyện và đánh giá mô hình phân loại **tài khoản Reddit** thành **Bot (0)** hoặc **User (1)**. Mỗi mẫu gồm một tài khoản, lịch sử bài đăng và bình luận của tài khoản đó trong các subreddit được chọn, cùng một nhãn. Dữ liệu hoạt động đến từ 15 subreddit về tin tức và chính trị, như r/politics, r/news và r/worldnews.

**Bản dataset mới nhất** bao phủ **09/2025–08/2026** và có **1.944 tài khoản**, gồm **1.240 Bot** và **704 User**, với **58.537 bài đăng và bình luận**. Hai file dữ liệu cùng báo cáo nằm trong thư mục [`dataset_v2/`](dataset_v2/).

So với [bản v1](dataset/) (2.078 tài khoản, 1.374 Bot), v2 lấy thêm ứng viên Bot từ nhóm B và chỉ giữ tài khoản có thông báo bị Reddit ban trên profile. Phần User giống nhau ở cả hai bản.

## Hai file dataset

- **`Users.csv`** có một dòng cho mỗi tài khoản và đúng chín cột theo BotSim-24, gồm thông tin tài khoản, số bài đăng, số bình luận và danh sách subreddit.
- **`user_post_comment.json`** lưu lịch sử theo `user_id`. Mỗi tài khoản có `posts` (bài đăng), `comment_1` (bình luận trả lời bài đăng) và `comment_2` (reply cho bình luận). `comment_2` có `level` và `levels`. Cả hai là `null` khi thiếu chuỗi parent để xác định độ sâu.

Đọc `counts_by_label.User` trong `report.json` trước khi sắp xếp CSV. Với bản hiện tại, **704 dòng dữ liệu đầu là User (1)** và **1.240 dòng tiếp theo là Bot (0)**. Dùng `user_id` (username Reddit viết thường) để nối hồ sơ CSV với lịch sử JSON. Timestamp trong JSON dùng UTC và ghi đến giây. [Định dạng tham chiếu BotSim-24](https://github.com/QQQQQQBY/BotSim/tree/main/BotSim-24-Dataset)

Tải cả hai file để đọc dataset. Báo cáo đi kèm ghi số tài khoản theo nhãn và split. [Users.csv](dataset_v2/Users.csv) · [user_post_comment.json](dataset_v2/user_post_comment.json) · [report.json](dataset_v2/report.json)

Ví dụ dưới đây minh họa tài khoản `user_demo` có nhãn User, với một bài đăng và ba bình luận.

```csv
user_id,name,description,submission_num,comment_num,character_setting,comment_num_1,comment_num_2,subreddit
user_demo,user_demo,,1.0,3.0,,2.0,1.0,['politics']
```

Trong `user_post_comment.json`, lịch sử của cùng tài khoản có dạng rút gọn như sau.

```json
{
  "user_demo": {
    "posts": [{"submission_id": "p01", "posts": "Nội dung bài đăng", "subreddit": "politics"}],
    "comment_1": [
      {"comment_id": "c01", "parent_id": "t3_p01", "comment_body": "Bình luận thứ nhất", "level": 1.0},
      {"comment_id": "c02", "parent_id": "t3_p01", "comment_body": "Bình luận thứ hai", "level": 1.0}
    ],
    "comment_2": [
      {"comment_id": "c03", "parent_id": "t1_c01", "comment_body": "Trả lời c01", "level": 2.0, "levels": 2.0}
    ]
  }
}
```

## Bản đầy đủ

[`dataset_v2/full/`](dataset_v2/full/) chứa cùng tài khoản và hoạt động với bản BotSim-24. `Users.csv` ghi thêm `label` (`0 = Bot`, `1 = User`) và `split` (`train`, `val`, `test`).

JSON giữ toàn bộ trường activity từ Silver. Post có `title` và `selftext` riêng, cùng `url`, `permalink` và `ingest_month`. Comment dùng `author_name`, `body` và `score` như Silver, kèm `permalink` và `ingest_month`. Timestamp giữ UTC đến microsecond. Các giá trị thiếu trong Silver được ghi là `null`.

[Users.csv](dataset_v2/full/Users.csv) · [user_post_comment.json](dataset_v2/full/user_post_comment.json) · [report.json](dataset_v2/full/report.json)

Bản đầy đủ của v1 nằm trong [`dataset_full/`](dataset_full/).

## Nhãn đến từ đâu?

- **`0 = Bot`.** BotBouncer cung cấp danh sách tài khoản có cờ `banned`. Pipeline lọc bỏ tài khoản có cờ `organic` hoặc `service`, rồi chia phần còn lại thành hai nhóm cố định A và B. Ứng viên Bot cần ít nhất 4 hoạt động (bài đăng hoặc bình luận) **trước thời điểm bị gắn cờ**. V1 lấy toàn bộ ứng viên của nhóm A. V2 đối chiếu 2.779 ứng viên của cả hai nhóm với profile Reddit ngày 07/12/2026 và chỉ giữ **1.240 tài khoản có thông báo bị ban**, gồm 615 từ nhóm A và 625 từ nhóm B. Lý do ban và độ chính xác của nhãn chưa được đo. [BotBouncer](https://www.reddit.com/r/BotBouncer/)
- **`1 = User`.** Tài khoản phải có `verified author flair` hợp lệ trong cùng kỳ, tức dấu xác minh gắn với tên tác giả ở một cộng đồng như r/AskDocs hoặc r/science. Tài khoản đó cũng phải có ít nhất 4 hoạt động trong 15 subreddit mục tiêu và vắng mặt trong danh sách cờ bot (`bot_users`). Subreddit cung cấp dấu xác minh có thể khác subreddit cung cấp lịch sử hoạt động. [Nguồn flair](exports/verified_user_probe_2026.py) · [Nguồn bổ sung](exports/expand_verified_users_2026.py)

Chỉ tài khoản có đủ bằng chứng cho một trong hai nhãn mới được xuất. Tài khoản thiếu bằng chứng hoặc có bằng chứng mâu thuẫn được bỏ qua. Verified flair là bằng chứng về người đứng tên tài khoản. Việc ai viết từng bài vẫn chưa được xác minh.

## Chia dữ liệu và đánh giá

Hai file chứa cả **train**, **validation** và **test**. Mỗi tài khoản thuộc đúng một split, nên toàn bộ bài đăng và bình luận của nó đi cùng nhau. Tỷ lệ mục tiêu trước khi chọn nhãn là 70/15/15. Có thể xem split trong `gold.users` hoặc tính trực tiếp từ `user_id` trong CSV bằng Python, kể cả khi chỉ có hai file.

```python
from hashlib import md5

def reddit_split(user_id):
    bucket = int(md5(f"split_v1:{user_id}".encode("utf-8")).hexdigest(), 16) % 100
    if bucket < 70:
        return "train"
    if bucket < 85:
        return "val"
    return "test"
```

Ngoài ba split trên, dự án giữ riêng **BotSim-24 held-out** để đánh giá trên benchmark có bot LLM mô phỏng. Tài khoản của nhóm này được loại khỏi các file bàn giao. V1 còn giữ riêng **BotBouncer B** để đánh giá trên các tài khoản bị gắn cờ. V2 đã đưa 625 tài khoản nhóm B vào ba split, nên nhóm B không còn là tập đánh giá độc lập cho v2. Lệnh export kiểm tra ID, nhãn và số hoạt động giữa hai file, sau đó ghi số mẫu từng lớp theo split và số BotBouncer B đủ điều kiện vào báo cáo. Khả năng phát hiện bot LLM ngoài BotSim-24 cần được kiểm chứng riêng.

## Pipeline

![Sequence diagram từ tải dump Arctic Shift, xử lý trên S3, đến gán nhãn và xuất hai file dataset](docs/pipeline.svg)

1. **Bronze và Silver.** Đọc danh sách release Arctic Shift để tìm tháng có đủ dump posts và comments. Xử lý tháng còn thiếu, lọc 15 subreddit và lưu dữ liệu cờ bot riêng trên S3. Silver chuẩn hóa thành ba nhóm Parquet `posts`, `comments` và `bot_users`. [Arctic Shift Releases](https://github.com/ArthurHeitmann/arctic_shift/releases)
2. **Gold.** Tạo lại `gold.users` từ toàn bộ lịch sử Silver để cập nhật số sự kiện và giữ `node_idx` cùng split của tài khoản cũ.
3. **Export.** Ghép lịch sử hoạt động với các nguồn nhãn, áp dụng cutoff và kiểm tra hai file trước khi xuất ra máy chạy.

## Tạo lại dataset

Ba lệnh dưới đây chọn nhãn theo quy tắc của v1. Bước đối chiếu thông báo ban trên profile Reddit để lọc ra v2 được làm riêng và chưa có script trong repo. Thư mục export mặc định cũng có hậu tố `_v2`, nhưng đó không phải bản `dataset_v2/`.

Chạy từ thư mục gốc repo. Cần Python, quyền đọc và ghi vào [bucket S3 đã cấu hình](scripts/silver/common.py), cùng `aria2c`, `zstd` và `rg` cho bước tải và lọc. Đặt [file Users.csv gốc của BotSim-24](https://github.com/QQQQQQBY/BotSim/tree/main/BotSim-24-Dataset) tại `data/raw/botsim24/Users.csv` để exporter có bản dự phòng cho việc đối chiếu tài khoản held-out.

```powershell
python -m pip install -r requirements.txt
$env:PYTHONIOENCODING = "utf-8"
```

1. **Tải và xử lý tháng còn thiếu.** Mỗi lần chạy, lệnh truy vấn catalog release chính thức của Arctic Shift, bổ sung theo thứ tự tháng đến release đầy đủ liên tục mới nhất và bỏ qua các tháng đã có đủ ba file Silver trên S3. Nếu S3 chưa có Silver, lịch sử bắt đầu từ `2025-09`. Có thể thêm `--month YYYY-MM` để xử lý một tháng cụ thể hoặc `--end-month YYYY-MM` để chốt tháng cuối của lượt backfill. Khi download gián đoạn, chạy lại với cùng `--work-dir` để resume. Dump nén được dọn sau khi lọc xong. Cần tính chỗ trống cho các JSONL trung gian còn lưu ở `--work-dir`.

   ```powershell
   python -u -m scripts.data_source.backfill_year --work-dir C:\arctic_year_test
   ```

2. **Tạo lại bảng tài khoản** sau khi toàn bộ tháng Silver đã đầy đủ và liên tục. Khi backfill báo không có tháng thiếu, vẫn có thể chạy bước này nếu cần tiếp tục một lượt xử lý đã dừng sau bước Silver.

   ```powershell
   python -m scripts.gold.build_users
   ```

3. **Xuất bộ dataset có nhãn.**

   ```powershell
   python -m scripts.gold.export_verified_year
   ```

Gold và export tự đọc tháng Silver mới nhất. Để cố định một lượt chạy cho pipeline sau này, truyền cùng `--end-month YYYY-MM` cho cả ba lệnh và chạy tuần tự. Gold và export yêu cầu giá trị đó khớp tháng Silver mới nhất.

`python -m scripts.data_source.download` cũng tự đọc catalog và tải, lọc ra file local. Dùng `backfill_year` khi muốn kiểm tra các tháng trên S3 và tiếp tục đến Silver.

Mỗi lần xuất ghi bản BotSim-24 vào `exports/dataset_verified_<tháng đầu>_<tháng cuối>_v2/`, bản đầy đủ vào `full/` trong cùng version và báo cáo BotSim-24 tại thư mục `_evidence/` cùng tên version. Hai bản dùng cùng selection và cutoff. Một version mặc định đã hoàn chỉnh được kiểm tra rồi bỏ qua khi chạy lại. Dùng `--destination` để tạo version ở đường dẫn mới.

## Mã nguồn

- [Download, lọc và backfill](scripts/data_source/) · [Upload Bronze](scripts/bronze/) · [Chuẩn hóa Silver](scripts/silver/)
- [Tạo bảng tài khoản và split](scripts/gold/build_users.py) · [Chọn nhãn và export](scripts/gold/export_verified_year.py) · [Ghi và kiểm tra hai file](scripts/gold/dataset_files.py)
- [Hạ tầng AWS](terraform/) · [Quy tắc xử lý và lịch sử thí nghiệm](AGENTS.md) · [Giấy phép mã nguồn MIT](LICENSE)
