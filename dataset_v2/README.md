# Reddit Bot Detection Dataset v2

Bộ dữ liệu gồm **1.944 tài khoản Reddit** và **58.537 bài đăng, bình luận** từ Arctic Shift trong **09/2025–08/2026**. Nhãn gồm **1.240 Bot** và **704 User**.

## Cách tạo nhãn

- **`0 = Bot`**. Chọn tài khoản BotBouncer có cờ `banned`, không có cờ `organic` hoặc `service`, và có ít nhất 4 activity trước `flagged_at`. V2 thêm một bước kiểm chứng trên Reddit: Tài khoản chỉ được giữ nếu profile hiện thông báo Reddit ban. **1.240/2.779** tài khoản đủ activity đạt điều kiện này, gồm **615 từ half A** và **625 từ half B**.
- **`1 = User`**. Giữ 704 tài khoản có nhãn verified author flair từ v1.

Bước kiểm chứng bổ sung bằng chứng từ Reddit và làm tiêu chí nhãn Bot chặt hơn v1. Lý do ban, loại automation và độ chính xác của nhãn vẫn chưa được xác minh. 625 tài khoản B được đưa vào các split của v2 nên không còn dùng làm tập đánh giá riêng.

## Files

- **BotSim-24** · [Users.csv](Users.csv) · [user_post_comment.json](user_post_comment.json). Dòng dữ liệu **1–704** là User và **705–1.944** là Bot. Đọc nhãn trước khi sắp xếp CSV.
- **Bản full** · [Users.csv](full/Users.csv) · [user_post_comment.json](full/user_post_comment.json). CSV có `label` và `split`. JSON giữ các trường activity từ Silver.

Dùng `user_id` để nối hai file trong cùng một bản. [Thống kê và split](report.json) · [Nguồn và checksum](metadata.json)
