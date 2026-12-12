# Dòng Tiền Vĩ Mô 3.0 — APK Android native

Bản 3.0 viết lại **native thật**: Java thuần, giao diện Android gốc,
cuộn/bấm/biểu đồ bằng View + Canvas của Android. **Không WebView,
không AndroidX, không thư viện ngoài, không Node/HTML.** 7 tab:
Chẩn đoán, Dòng tiền, Kinh tế, Kiểm chứng, Cài đặt, Plumbing, Hàm ý Fed.
Màn hình chính sạch: kết luận ngắn, số thật, trạng thái, nguồn + ngày gọn;
diễn giải/log lỗi thu sau nút **Chi tiết**.

Dữ liệu chính là **snapshot JSON tiền tính** từ repo `macro-collector`:
mở app hiện số cache ngay kèm ngày, cập nhật chỉ **1 request**
(chưa đổi thì máy chủ trả 304, không tải lại), kiểm mã sha256 trước khi
nhận. Snapshot lỗi hoặc cũ hơn 60 giờ mới dự phòng đúng **12 chuỗi FRED
trọng yếu** và tính lại Net Liquidity/3 điểm/Sahm. Mất mạng vẫn đủ 7 tab
với số cũ kèm ngày.

AI đọc Fed: Gemini `gemini-3.8-flash` chính (HTTP 404 tự thử
`gemini-3.5-flash-lite` → `gemini-3.6-flash` → `gemini-3.1-flash-lite`),
Groq `openai/gpt-oss-120b` dự phòng. Key bạn tự nhập, lưu mã hóa
AndroidKeyStore trên máy, **không hard-code key**. Trích dẫn AI phải khớp
nguyên văn văn bản gốc; không key/hết quota/lỗi/trích dẫn không khớp thì
app quay về điểm từ điển, không bịa điểm AI.

Giữ nguyên: công thức Net Liquidity (WALCL mức thứ Tư − WTREGEN trung
bình tuần − RRPONTSYD số ngày căn thứ Tư×1000), nhãn thước đo, 3 đèn,
Credit Impulse, nhãn thứ cấp/provisional/proxy của collector, icon bình
dự trữ viền vàng kim + sóng thanh khoản xanh ngọc trên nền xanh đậm.

## Việc bạn làm: cập nhật 2 repo

### 1) Repo máy tự lấy `macro-collector` (sinh snapshot)

Trong tab **Cài đặt** của bản gốc Muse, tải các file máy tự lấy rồi đưa
lên repo `macro-collector`:

1. Thay `.github/workflows/collect.yml` bằng bản mới.
2. Thêm/thay `snapshot.mjs` ở thư mục gốc repo (file tiền tính snapshot).
3. Giữ `collect.py` hiện tại, hoặc thay bằng bản tải từ tab Cài đặt nếu
   muốn đồng bộ.
4. Vào **Actions → Run workflow** chạy lần **mới** (không Re-run lần cũ).
5. Kiểm tra repo có file `data/snapshot.json` mới và lần chạy tick xanh.

Lịch tự động giữ nguyên: thứ Hai–thứ Sáu 08:35 collector + snapshot;
21:35 và 04:35 rạng sáng hôm sau chỉ snapshot; thứ Bảy 08:35 chỉ snapshot
(giờ Việt Nam). Nếu snapshot chưa sinh, app vẫn mở bằng số đóng gói sẵn
kèm ngày và dự phòng 12 chuỗi khi bấm Cập nhật.

### 2) Repo APK (chỉ 2 file)

1. Tab **Cài đặt** của bản gốc Muse → **File 1: Tải kit ZIP native**.
   Đưa file `app-dong-tien-apk-kit.zip` lên thư mục gốc repo APK,
   xóa ZIP cũ nếu còn.
2. **File 2: Copy workflow** → dán đè `.github/workflows/build-apk.yml`,
   Commit.
3. **Actions → Build APK native → Run workflow** lần **mới**
   (mode `build`). Không Re-run lần cũ.
4. Tick xanh → tải artifact **`dong-tien-vi-mo-apk`**, giải nén lấy `.apk`.

Workflow tự giải nén kit, chốt chặn kit cũ WebView/AndroidX, dùng SDK có
sẵn trên runner (không cài package `tools` đã bị Google gỡ), Gradle 8.7 +
Java 17 + compileSdk 34, Android 8.0 trở lên. Không cần Netlify/hosting/domain.

## Cài APK và nhập key

- Bản trước là WebView/debug/khác khóa ký: **gỡ bản cũ** rồi cài bản
  native. Key AI/cache cũ mất, nhập lại key ở tab **Cài đặt**.
- Đã ký cùng keystore cố định: **cài đè**, giữ key/cache.
- Lần chuyển từ debug sang ký cố định vẫn phải gỡ cũ **một lần**.
- Mở app: 3 đèn hiện ngay. Tab **Cài đặt** dán key Gemini + Groq, bấm
  **Lưu key & model**. Link máy tự lấy đã đặt sẵn mặc định
  `macro-collector`; chỉ sửa khi bạn đổi repo.
- Muốn cảnh báo đèn đổi màu/Plumbing từ 2 ống đỏ: tab Cài đặt bật
  **Cảnh báo**, cấp quyền thông báo. Mặc định tắt; bật rồi app kiểm tra
  khoảng 4 giờ/lần, lần đầu chỉ lập mốc không báo ngay.

## Nghiệm thu trên điện thoại thật

1. Mở app thấy 3 đèn + số ngay, không chờ tải.
2. Bấm **Cập nhật**: mục tiêu dưới 3 giây Wi-Fi, dưới 5 giây 4G
   (1 request snapshot; chưa đổi thì báo đã mới nhất).
3. Tắt mạng, mở lại app: đủ 7 tab, số cũ kèm ngày rõ ràng.
4. Cuộn/bấm/tab mượt như app thương mại, chữ không tràn, màn hình chính
   sạch, nút **Chi tiết** mở được bằng chứng/nguồn/ngưỡng.
5. Tab **Hàm ý Fed** bấm **Chấm bằng AI**: Gemini chấm thành công hoặc
   tự chuyển Groq; trích dẫn khớp nguyên văn; hết quota thì về điểm
   từ điển kèm lý do từng lần thử trong Chi tiết.
6. Bật cảnh báo, chờ chu kỳ kiểm tra: chỉ báo khi đèn đổi màu hoặc
   Plumbing từ 2 ống đỏ.

## Ký cố định để cài đè giữ key/cache (làm 1 lần)

Chưa đặt keystore thì APK debug-signed: mỗi bản mới phải gỡ cũ cài mới.
Đặt keystore cố định để các bản sau cài đè giữ key AI + cache.

1. Repo APK → **Settings → Secrets and variables → Actions** → đặt trước
   3 secret do bạn tự chọn:
   - `ANDROID_KEYSTORE_PASSWORD` (mật khẩu keystore)
   - `ANDROID_KEY_ALIAS` (ví dụ `macro`)
   - `ANDROID_KEY_PASSWORD` (mật khẩu khóa, có thể trùng mật khẩu keystore)
2. **Actions → Build APK native → Run workflow**, chọn mode
   **`tao-keystore`**. Tải artifact
   `keystore-base64-xoa-ngay-sau-khi-sao-luu`, copy toàn bộ nội dung file.
3. Tạo secret thứ 4: `ANDROID_KEYSTORE_BASE64` = nội dung vừa copy.
4. **Sao lưu** file base64 + 2 mật khẩu + alias ở **2 nơi offline** an
   toàn ngoài repo. Mất keystore/mật khẩu là không cài đè được nữa,
   phải gỡ cũ cài mới và nhập lại key.
5. **Xóa artifact keystore ngay** ở trang lần chạy. Tuyệt đối **không**
   commit keystore/mật khẩu vào repo, nhất là repo công khai; chỉ để
   trong GitHub Secrets + bản sao lưu offline của bạn.
6. Chạy lại workflow mode **`build`**: log in vân tay SHA256 của chứng
   chỉ ký (không in mật khẩu). Các lần build sau vân tay phải giống nhau.

## Sự cố thường gặp

- **Workflow báo kit cũ WebView/AndroidX:** repo còn ZIP cũ. Thay cả
  kit ZIP native + workflow mới, Commit, Run workflow lần mới.
- **Cập nhật báo dữ liệu cũ/chưa đọc được snapshot:** kiểm tra repo
  `macro-collector` đã có `data/snapshot.json` và workflow máy tự lấy
  tick xanh chưa; app vẫn giữ số cũ và dự phòng 12 chuỗi FRED.
- **Gemini HTTP 404:** model bị gỡ/project chưa mở model; app tự thử
  model dự phòng rồi Groq. Kiểm tra lại tên model ở tab Cài đặt nếu
  Google đổi model.
- **AI hết quota 429 / key bị từ chối 401-403:** chờ quota reset hoặc
  kiểm tra key đã dán; app quay về điểm từ điển, không bịa điểm.
- **Cài đè báo xung đột chữ ký:** bản cũ ký khóa khác. Gỡ bản cũ, cài
  bản mới, nhập lại key. Muốn hết cảnh này: đặt keystore cố định ở trên.
- **Play Protect cảnh báo APK ngoài Store:** cảnh báo mặc định cho APK
  tự build; chọn vẫn cài đặt nếu file lấy từ artifact của chính repo bạn.

## Phần chưa test thật (nói rõ)

Kit native 3.0 chưa được biên dịch/chạy trong môi trường viết code này
(không có Android SDK tại chỗ) và chưa test trên GitHub Actions thật,
điện thoại thật, key Gemini/Groq thật của bạn, cảnh báo nền thật, ký cố
định/cài đè thật. Lần Run workflow + cài APK + chấm AI đầu tiên của bạn
là kiểm chứng cuối. Kẹt ở bước nào, chụp màn hình lỗi gửi lại để sửa
đúng chỗ đó; đừng Re-run workflow cũ sau khi đã thay file.
