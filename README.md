# Máy tự lấy dữ liệu vĩ mô (GitHub Actions, $0/tháng)

Lớp trung gian chạy ngoài app: mỗi ngày GitHub tự tải dữ liệu từ nguồn gốc,
lưu thành `data/collector.json` (có timestamp + nguồn + link gốc cho từng
mục), app chỉ đọc file JSON đó cho các mục này.

## Cấu trúc repo cần có

```
.github/workflows/collect.yml   <- lịch chạy hằng ngày + chạy tay
collect.py                      <- máy lấy dữ liệu
data/collector.json             <- kết quả (máy tự ghi đè, đừng sửa tay)
README.md                       <- file này
```

## Bật máy (làm 1 lần, khoảng 5 phút)

1. Tạo repo GitHub mới, đặt **Public**. Lý do: app đọc file JSON qua link
   raw công khai, không cần token. Repo private thì link raw đòi đăng nhập
   và app sẽ không đọc được. Trong repo không có dữ liệu cá nhân hay key
   nào, chỉ có dữ liệu vĩ mô công khai.
2. Tải 4 file ở trên lên repo, giữ đúng cấu trúc thư mục (file workflow
   phải nằm trong `.github/workflows/`).
3. Vào tab **Actions** của repo. Nếu GitHub hỏi, bấm nút bật workflow
   ("I understand my workflows, go ahead and enable them").
4. Chạy thử ngay: **Actions → Máy tự lấy dữ liệu vĩ mô → Run workflow**.
   Chạy xong, mở `data/collector.json` xem `generated_at` đã mới chưa và
   từng mục `status` là `ok` / `fallback` / `error`.
5. Lấy link raw của file JSON, dạng:
   `https://raw.githubusercontent.com/<tên-github>/<tên-repo>/main/data/collector.json`
   (mở file trong repo, bấm nút **Raw**, copy link trên thanh địa chỉ).
6. Dán link đó vào app: tab **Học → Máy tự lấy GitHub Actions → dán link
   JSON → Lưu và kiểm tra**. Dòng trạng thái ở đầu app sẽ hiện lần chạy
   cuối, mục nào lấy được, mục nào dự phòng, mục nào lỗi.

Sau đó máy tự chạy **mỗi ngày 08:35 giờ Việt Nam**. Lưu ý của GitHub:
lịch `schedule` có thể trễ vài phút khi hệ thống bận, và repo không có
hoạt động 60 ngày liên tiếp thì GitHub tạm dừng lịch chạy (vào tab Actions
bật lại là được; mỗi lần máy commit dữ liệu mới cũng tính là hoạt động).

## Key

- **Không cần key trả phí nào.** Mọi nguồn đều miễn phí.
- `FRED_API_KEY` là **tùy chọn**: nếu đã có key FRED, vào
  **Settings → Secrets and variables → Actions → New repository secret**,
  tên `FRED_API_KEY`, dán key vào. Máy chỉ dùng key này làm dự phòng khi
  CSV công khai của FRED lỗi. Không có secret này máy vẫn chạy đầy đủ.
- Không bao giờ dán key vào code hay file JSON.

## Máy lấy những gì

| Mục | Nguồn gốc | Ghi chú trung thực |
|---|---|---|
| Musalem / Schmid | stlouisfed.org / kansascityfed.org, dự phòng BIS | Trang gốc hay timeout; bài dự phòng ghi "chưa kiểm chứng tay", không chấm điểm tự động |
| CAPE Shiller | ie_data.xls từ shillerdata.com | Tháng hiện tại ghi provisional |
| GDPNow | PDF Atlanta Fed | Model nowcast, không phải forecast chính thức |
| Trần nợ | DTS Table III-C qua FiscalData API | Room = trần − nợ tính vào trần |
| Đấu giá + buyback | TreasuryDirect + lịch tentative Kho bạc | Tail cần when-issued (TreasuryDirect không công bố) nên máy để trống, không bịa |
| Lịch BLS | bls.gov/schedule | BLS hay chặn bot (403); bị chặn thì giữ lịch đã kiểm chứng tay |
| Cross-currency basis | Proxy DTWEXBGS (FRED) | Basis trực tiếp là dữ liệu OTC trả phí; chỉ proxy định tính |

Tự động được khoảng **80–85%**. Phần còn lại vẫn cần kiểm tra tay định kỳ:
auction tail, bài Musalem/Schmid khi trang gốc chặn cả GitHub, lịch BLS khi
BLS chặn bot, và mọi lần nguồn gốc đổi mẫu file (PDF GDPNow, ie_data.xls).

## Khi máy lỗi

- App hiện cảnh báo **"dữ liệu cũ, chưa tự lấy được"** nếu file JSON quá
  48 giờ chưa cập nhật hoặc máy lỗi toàn bộ 2 lần chạy liên tiếp.
- Mở tab **Actions** trong repo xem lần chạy gần nhất: log in rõ từng mục
  `ok / fallback / error` kèm lý do.
- Mục lỗi vẫn giữ dữ liệu lần trước trong JSON, app hiển thị kèm ngày của
  nó, không bịa số mới.

## Đổi nguồn khi link gốc thay đổi

Mọi URL nằm ở khối `URLS` đầu file `collect.py`. Nguồn nào đổi link thì sửa
đúng dòng đó, commit, rồi chạy tay **Run workflow** để kiểm tra. Nếu nguồn
đổi hẳn định dạng file (ví dụ Atlanta Fed đổi mẫu PDF), máy sẽ báo `error`
kèm lý do thay vì ghi số sai — lúc đó cần sửa hàm parse tương ứng trong
`collect.py` (mỗi mục một hàm `collect_*` riêng).

## Nguyên tắc 100 năm

Không khóa vendor: file JSON là văn bản thuần, `collect.py` là Python thư
viện chuẩn (+ xlrd đọc Excel cũ). Bỏ GitHub thì chạy `python collect.py`
trên bất kỳ máy nào, đặt file JSON ở bất kỳ đâu đọc được qua HTTPS, dán link
mới vào app là xong.
