# Reddit Bot Detection Dataset v1

Bản định dạng BotSim-24 gồm **2.078 tài khoản Reddit** và **69.717 bài đăng, bình luận** trong giai đoạn **09/2025–08/2026**.

**Bản mới** · [Dataset v2](../dataset_v2/README.md) bổ sung bước đối chiếu thông báo ban trên profile Reddit để có thêm bằng chứng cho nhãn Bot. V2 giữ **1.240/2.779 tài khoản BotBouncer đủ activity** từ cả half A và B, cùng **704 User** từ v1.

## Cách đọc nhãn

[Users.csv](Users.csv) lưu nhãn theo **thứ tự dòng**, tính từ dòng đầu sau header. Mốc **704** lấy từ `counts_by_label.User` trong [report.json](report.json).

- **Dòng 1–704 → `1 = User`**, theo verified author flair.
- **Dòng 705–2.078 → `0 = Bot`**, theo cờ `banned` của BotBouncer half A. Bước đối chiếu thông báo Reddit ban được áp dụng từ v2.

Đọc nhãn trước khi sắp xếp hoặc lọc CSV. Nếu đã đổi thứ tự dòng, dùng `user_id` để tra `label` và `split` trong [dataset_full/Users.csv](../dataset_full/Users.csv).

Dùng `user_id` để nối với [user_post_comment.json](user_post_comment.json), nơi lưu bài đăng và bình luận của từng tài khoản.
