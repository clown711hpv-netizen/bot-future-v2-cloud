# bot-future-v2-cloud – ShortSáng (SB) + DuKích (DK) GIẢ LẬP trên GitHub Actions, dữ liệu OKX

⛔ Giấy (paper) – KHÔNG có API key, KHÔNG đặt lệnh thật. Chỉ đọc dữ liệu công khai OKX v5.

- Chuyển từ máy KT-PC02 (`Desktop\Future\bot-future-v2`) ngày 28/12/2026. Tuấn Anh bật lại SB + DK dù
  walk-forward 24 tháng LỖ (SB 0/288 bản đạt, −0,112R/lệnh; DK 0/90, −0,129R/lệnh) – chưa có bằng chứng lợi thế.
- Logic giao dịch = `trader.py` / `engine.py` / `rules.py` y bản local. Chỉ thay lớp dữ liệu: `BOT_DATA=okx` →
  `data_okx.py` (cùng định dạng Binance; ghi chú khác biệt ở đầu file).
- Chạy: workflow `FutureV2 SB+DK OKX gia lap` (`.github/workflows/future.yml`) – 1 job ≤5h45m, vòng 15 s, commit
  state/trades/log mỗi ~12 phút, tự hẹn lượt kế (+ lịch 7,37 dự phòng), nhóm concurrency riêng `future-v2-bot`.
- Sửa tham số: sửa `params.json` / `limits.json` / `bat_tay.json` NGAY TRÊN REPO (web GitHub hoặc clone) – bot đọc lại
  mỗi vòng sau lần `git pull` kế tiếp (mỗi ~12 phút) hoặc lượt mới. Tắt 1 setup: xoá tên khỏi `bat_tay.json` setups.
  Dừng mở lệnh mới: tạo file `DUNG.txt`. Dừng hẳn: Actions → workflow → Disable workflow.
- Xem: `state.json` (ví, lệnh mở, `luot_cloud` = số vòng, khoảng kiểm, khoảng hở giữa lượt), `trades.csv`,
  `trader.log` (giờ VN), `sb_vao_lenh.csv`, `sb_dong_lenh.csv`, `shadow.csv`. Telegram: chỉ tin vào/ra lệnh + bảng.
- Kiểm: `python trader.py --self-test` (155 mục), `python test_data_okx.py` (adapter, không cần mạng),
  `so_tin_hieu.py` (máy local: so tín hiệu OKX vs Binance), `tao_ten_okx.py` (máy local: bảng tên 1000PEPE…).
