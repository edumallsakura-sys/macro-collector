#!/usr/bin/env python3
"""Kho lịch sử narrative trên GitHub (5.6.22: nhãn NHNN gốc theo
link gốc sbv.gov.vn kể cả kho cũ thiếu origin/source_id; 5.6.21:
NHNN gốc qua chính
collector này — một lượt tải lịch sự danh mục sbv.gov.vn ở lượt
sâu 06:07/18:07 VN + chạy tay, định danh thật, dừng ngay khi
WAF/HTTP lỗi, không giả trình duyệt/thử lặp địa chỉ/vượt thử
thách; bài gốc gắn origin=original, bản đăng lại gắn gương và
gộp vào Truy phả. Giữ nhịp 5.6.15: quét dày giờ Mỹ 19:37–02:37
VN, 19 nguồn gốc, ba trục/Truy phả/A-B/ẩn ý).

Người dùng chỉ thêm 2 file vào repo: narrative.py (gốc repo) và
.github/workflows/narrative-history.yml, rồi Run workflow. Code tự
tạo thư mục data/narrative/, tự sinh events.json từ hạt giống 5 sự
kiện đo 17/12/2026 nhúng sẵn dưới đây và history.jsonl rỗng — không
ai phải tạo/dán tay events.json nữa. File đã có thì giữ nguyên dữ
liệu người dùng, chỉ bổ sung hạt giống khi danh sách sự kiện trống;
file hỏng JSON thì báo lỗi rõ và KHÔNG ghi đè.

Mỗi lượt chạy: tải từng link theo dõi, băm SHA-256 nội dung chuẩn
hóa, chỉ ghi thêm một dòng history.jsonl khi hash/tiêu đề/trạng
thái đổi thật. events.json luôn cập nhật last_checked_at (nhịp
kiểm tra) mỗi lượt chạy thật kể cả khi không link nào đổi, để app
chấm tuổi kho theo lịch ngày VN 2 giờ/lượt + giờ Mỹ 1 giờ/lượt 19:37–02:37 và tự kích hoạt lại khi
quá hạn — không có nhịp này, kho không đổi trông quá hạn giả.
generated_at chỉ đổi khi gieo hạt/nội dung kho đổi. Commit nhịp
kiểm tra mỗi lượt là diff nhỏ, đổi lại kho bền như snapshot.
KHÔNG lưu toàn văn bài báo: chỉ metadata + hash + trích đoạn
ngắn (<=280 ký tự). Git tự giữ mọi phiên bản để so sánh hai mốc và
chấm đúng/sai. Lỗi tải một link chỉ ghi trạng thái lỗi, giữ hash cũ,
không làm hỏng snapshot 113 mục.

5.4.6 sửa gốc "thông tin cứ cũ mãi": bản cũ chỉ băm lại các link
đã biết trong hạt giống, không bao giờ phát hiện bài mới nên tab
Thông tin đứng yên ở bản đo 17/12/2026. Nay mỗi lượt còn quét
trang chủ + các trang danh mục của tapchinganhang.gov.vn, lấy
danh sách bài, so với tập đã thấy (scan_seen_urls + link truy phả),
tải metadata bài chưa thấy (tiêu đề, ngày đăng từ
article:published_time, trích đoạn ngắn), lọc theo 7 tiêu chí đã
chốt (Thanh khoản, Kỳ vọng lãi suất, Tỷ giá, Tín dụng, Plumbing,
Trung tâm tài chính quốc tế, Tài sản số) và gắn bài đạt tiêu chí
vào đúng cụm + timeline trong events.json. Khối scan ghi rõ: lần
quét gần nhất, bài mới nhất trên tạp chí, số bài mới từ lần kiểm
tra trước, số bài đạt tiêu chí. Không có bài mới thì ghi thẳng
"đã quét hôm nay, chưa có bài mới đạt tiêu chí" kèm ngày bài mới
nhất — tạp chí đăng theo số, bài mới nhất cũ là sự thật của nguồn,
không phải kho chết. Không bịa bài/sự kiện/verdict: bài quét được
chỉ là metadata chờ đọc sâu, không tự đổi đèn/tỷ trọng.

Chạy tay kiểm tra gieo hạt không cần mạng: python3 narrative.py --seed-only
"""
import hashlib
import html
import json
import os
import re
import sys
import unicodedata
import time
import urllib.parse
import zlib
from concurrent.futures import ThreadPoolExecutor
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

ROOT = os.path.dirname(os.path.abspath(__file__))
NARRATIVE_DIR = os.path.join(ROOT, "data", "narrative")
EVENTS = os.path.join(NARRATIVE_DIR, "events.json")
HISTORY = os.path.join(NARRATIVE_DIR, "history.jsonl")
UA = {"User-Agent": "Mozilla/5.0 (narrative-history; metadata only)"}

def scan_mode(now: str) -> str:
    """5.6.15 nhịp triệt để: ngày VN 2 giờ/lượt, giờ Mỹ hoạt động
    (19:37–02:37 VN, bắt số liệu 20:30 VN và FOMC ~02:00 VN) 1
    giờ/lượt quét nhanh nguồn gốc/RSS/API + trang chủ Tạp chí;
    quét sâu 06:07/18:07 VN và chạy tay mới đào danh mục/lưu trữ/
    báo cáo Fed đầy đủ. Tăng nhịp không nhân tải nguồn."""
    forced = os.environ.get("NARRATIVE_SCAN_MODE", "").strip().lower()
    if forced in ("fast", "full"):
        return forced
    if os.environ.get("NARRATIVE_EVENT_NAME") == "workflow_dispatch":
        return "full"
    try:
        dt = datetime.fromisoformat(now.replace("Z", "+00:00"))
    except ValueError:
        return "full"
    vn_hour = (dt + timedelta(hours=7)).hour
    return "full" if vn_hour in (6, 18) else "fast"

# Hạt giống sự kiện ban đầu (đo 17/12/2026): hệ nguồn 3 tầng + 5 sự
# kiện, 24 nút truy phả (13 nút có link theo dõi). Chỉ dùng khi
# events.json chưa có/rỗng; không bao giờ ghi đè dữ liệu đã có.
SEED_JSON = r'''{
 "kind": "dong-tien-narrative-history",
 "schema_version": 1,
 "measured_at": "17/12/2026",
 "rule": "Số gốc quyết định đèn; báo chính phủ đọc ẩn ý; báo thị trường chỉ đo đám đông. Metadata+hash+trích đoạn ngắn, không lưu toàn văn.",
 "tiers": [
  {
   "tier": 1,
   "title": "Tầng 1 · Số liệu gốc — quyết định đèn",
   "rule": "Chỉ tầng này mới được đổi nhận định/đèn. Báo viết khác số gốc thì số gốc thắng.",
   "sources": [
    {
     "name": "NHNN (sbv.gov.vn)",
     "role": "Lãi suất điều hành, tỷ giá trung tâm, tín dụng, thanh khoản hệ thống, văn bản điều hành",
     "url": "https://sbv.gov.vn/",
     "check": "Mở trực tiếp 17/12/2026 (HTTP 200)"
    },
    {
     "name": "Cục Thống kê (nso.gov.vn)",
     "role": "GDP, CPI, sản xuất công nghiệp, bán lẻ, xuất nhập khẩu, FDI, lao động",
     "url": "https://www.nso.gov.vn/",
     "check": "Mở trực tiếp 17/12/2026 (HTTP 200)"
    },
    {
     "name": "Bộ Tài chính / Kho bạc (mof.gov.vn)",
     "role": "Thu chi ngân sách, nợ công, phát hành trái phiếu Chính phủ",
     "url": "https://www.mof.gov.vn/",
     "check": "Mở trực tiếp 17/12/2026 (HTTP 200)"
    },
    {
     "name": "Ủy ban Chứng khoán (ssc.gov.vn)",
     "role": "Quy định thị trường, cấp phép, xử phạt, công bố thông tin",
     "url": "https://ssc.gov.vn/webcenter/portal/ubck",
     "check": "Mở trực tiếp 17/12/2026 (HTTP 200)"
    },
    {
     "name": "HOSE (hsx.vn)",
     "role": "Chỉ số, thanh khoản, khối ngoại, niêm yết cổ phiếu",
     "url": "https://www.hsx.vn/",
     "check": "Mở trực tiếp 17/12/2026 (HTTP 200)"
    },
    {
     "name": "HNX (hnx.vn)",
     "role": "Trái phiếu, phái sinh, UPCoM (cổ phiếu chuyển HOSE từ 28/12/2026 theo Thông tư 139/2025/TT-BTC)",
     "url": "https://www.hnx.vn/",
     "check": "Trang chính thức chặn bot/timeout khi kiểm tra tự động 17/12/2026 — mở tay trên điện thoại, chưa kết luận hỏng"
    },
    {
     "name": "VSDC (vsd.vn)",
     "role": "Lưu ký, bù trừ, số tài khoản nhà đầu tư, sở hữu nước ngoài",
     "url": "https://vsd.vn/",
     "check": "Trang chính thức chặn bot/timeout khi kiểm tra tự động 17/12/2026 — mở tay trên điện thoại, chưa kết luận hỏng"
    },
    {
     "name": "Hải quan (customs.gov.vn)",
     "role": "Xuất nhập khẩu chi tiết theo mặt hàng/thị trường",
     "url": "https://www.customs.gov.vn/",
     "check": "Trang chính thức chặn bot/timeout khi kiểm tra tự động 17/12/2026 — mở tay trên điện thoại, chưa kết luận hỏng"
    },
    {
     "name": "Fed (federalreserve.gov)",
     "role": "Bảng cân đối, H.4.1, phát biểu, biên bản — gốc của đèn Thanh khoản/Kỳ vọng",
     "url": "https://www.federalreserve.gov/",
     "check": "Mở trực tiếp 17/12/2026 (HTTP 200)"
    },
    {
     "name": "FRED (fred.stlouisfed.org)",
     "role": "Chuỗi số Mỹ app đang dùng qua snapshot GitHub 113 mục",
     "url": "https://fred.stlouisfed.org/",
     "check": "Trang chính thức chặn bot/timeout khi kiểm tra tự động 17/12/2026 — mở tay trên điện thoại, chưa kết luận hỏng"
    },
    {
     "name": "Kho bạc Mỹ (fiscaldata.treasury.gov)",
     "role": "TGA, phát hành T-bill/trái phiếu, người nắm giữ nước ngoài",
     "url": "https://fiscaldata.treasury.gov/",
     "check": "Mở trực tiếp 17/12/2026 (HTTP 200)"
    }
   ]
  },
  {
   "tier": 2,
   "title": "Tầng 2 · Chính sách / narrative — đọc ẩn ý",
   "rule": "Đọc ai nói, lúc nào, lặp bao nhiêu, cắt gì. Không lấy bài báo thay số gốc.",
   "sources": [
    {
     "name": "Tạp chí Ngân hàng (tapchinganhang.gov.vn)",
     "role": "Ẩn ý chính sách tiền tệ, ngân hàng, IFC, tài sản số — feed hiện tại",
     "url": "https://tapchinganhang.gov.vn/",
     "check": "Mở trực tiếp 17/12/2026 (HTTP 200)"
    },
    {
     "name": "Thời báo Ngân hàng (thoibaonganhang.vn)",
     "role": "Tin điều hành, phát biểu lãnh đạo NHNN",
     "url": "https://thoibaonganhang.vn/",
     "check": "Mở trực tiếp 17/12/2026 (HTTP 200)"
    },
    {
     "name": "Thời báo Tài chính VN (thoibaotaichinhvietnam.vn)",
     "role": "Ngân sách, thuế, trái phiếu, chứng khoán phía Bộ Tài chính",
     "url": "https://thoibaotaichinhvietnam.vn/",
     "check": "Mở trực tiếp 17/12/2026 (HTTP 200)"
    },
    {
     "name": "Tạp chí Kinh tế–Tài chính (tapchikinhtetaichinh.vn)",
     "role": "Nghiên cứu tài chính–ngân sách (tên miền cũ tapchitaichinh.vn chuyển hướng về đây)",
     "url": "https://tapchikinhtetaichinh.vn/",
     "check": "Mở trực tiếp 17/12/2026 (HTTP 200)"
    },
    {
     "name": "Báo Chính phủ (baochinhphu.vn)",
     "role": "Nghị quyết, chỉ đạo điều hành, thông cáo Chính phủ",
     "url": "https://baochinhphu.vn/",
     "check": "Mở trực tiếp 17/12/2026 (HTTP 200)"
    },
    {
     "name": "Quốc hội (quochoi.vn)",
     "role": "Luật, nghị quyết — gốc luật chơi như Nghị quyết 222/2025/QH15",
     "url": "https://quochoi.vn/",
     "check": "Mở trực tiếp 17/12/2026 (HTTP 200)"
    }
   ]
  },
  {
   "tier": 3,
   "title": "Tầng 3 · Quốc tế — dòng tiền xuyên biên giới",
   "rule": "Đo tiền đô la ngoài nước Mỹ và dòng vốn thụ động; chậm hơn tầng 1 nhưng thấy cấu trúc.",
   "sources": [
    {
     "name": "BIS (bis.org)",
     "role": "Ngân hàng xuyên biên giới, tín dụng toàn cầu, offshore dollar",
     "url": "https://www.bis.org/",
     "check": "Mở trực tiếp 17/12/2026 (HTTP 200)"
    },
    {
     "name": "IMF (imf.org)",
     "role": "Cán cân thanh toán, dự trữ ngoại hối, nợ, rủi ro quốc gia",
     "url": "https://www.imf.org/en/Data",
     "check": "Trang chính thức chặn bot/timeout khi kiểm tra tự động 17/12/2026 — mở tay trên điện thoại, chưa kết luận hỏng"
    },
    {
     "name": "World Bank (data.worldbank.org)",
     "role": "Tăng trưởng dài hạn, năng suất, dân số, thương mại",
     "url": "https://data.worldbank.org/",
     "check": "Trang chính thức chặn bot/timeout khi kiểm tra tự động 17/12/2026 — mở tay trên điện thoại, chưa kết luận hỏng"
    },
    {
     "name": "OECD (oecd.org)",
     "role": "Chu kỳ kinh tế, thương mại, năng suất các nước phát triển",
     "url": "https://www.oecd.org/",
     "check": "Trang chính thức chặn bot/timeout khi kiểm tra tự động 17/12/2026 — mở tay trên điện thoại, chưa kết luận hỏng"
    },
    {
     "name": "MSCI (msci.com)",
     "role": "Phân loại thị trường, nâng hạng, dòng vốn thụ động",
     "url": "https://www.msci.com/",
     "check": "Mở trực tiếp 17/12/2026 (HTTP 200)"
    },
    {
     "name": "FTSE Russell (lseg.com)",
     "role": "Phân loại thị trường, nâng hạng Việt Nam, dòng vốn thụ động",
     "url": "https://www.lseg.com/en/ftse-russell",
     "check": "Mở trực tiếp 17/12/2026 (HTTP 200)"
    }
   ]
  }
 ],
 "events": [
  {
   "id": "ifc",
   "title": "Trung tâm tài chính quốc tế: gieo thể chế, chưa gieo sóng bán lẻ",
   "verdict": "now",
   "status": "waiting",
   "score_at": "Chấm cuối 2027: có/không vận hành thật eKYC phi cư trú + tài khoản đa tiền tệ + ISO 20022 và tổ chức được cấp phép.",
   "falsify": "Nếu tới hết 2027 chưa có eKYC phi cư trú/tài khoản đa tiền tệ/ISO 20022 vận hành thật, hoặc sandbox IFC không cấp phép được tổ chức nào, ẩn ý “dựng hạ tầng trước” yếu đi rõ. Ngược lại, nếu mở ngoại hối tự do sớm không tường lửa thì đọc “từng bước” là sai.",
   "timeline": [
    {
     "date": "27/06/2025",
     "stage": "Tin gốc",
     "label": "Nghị quyết 222/2025/QH15",
     "detail": "Quốc hội thông qua khung IFC tại TP.HCM và Đà Nẵng, hiệu lực 01/09/2025."
    },
    {
     "date": "08/07–10/09/2026",
     "stage": "Gieo nội bộ",
     "label": "7 bài Tạp chí Ngân hàng / 64 ngày",
     "detail": "A cao: cùng khung thể chế → thanh toán → dịch vụ tổ chức, ngôn ngữ thận trọng/từng bước."
    },
    {
     "date": "15/09/2026",
     "stage": "Lan ngoài",
     "label": "B thấp: 1 đăng lại nguyên tiêu đề tìm thấy",
     "detail": "Bản xào ngoài đổi tiêu đề khẩu hiệu, cắt rủi ro. Chưa phải sóng bán lẻ."
    },
    {
     "date": "2026–2027",
     "stage": "Chờ xác nhận",
     "label": "Mốc plumbing đầu tiên",
     "detail": "eKYC phi cư trú, tài khoản đa tiền tệ, ISO 20022 vận hành thật hay chỉ trên giấy."
    },
    {
     "date": "Cuối 2027",
     "stage": "Chấm đúng/sai",
     "label": "Đối chiếu điều kiện bác bỏ",
     "detail": "Không có vận hành/cấp phép thật thì ẩn ý dựng hạ tầng yếu đi; mở ngoại hối tự do sớm không tường lửa thì đọc từng bước là sai."
    }
   ],
   "provenance": [
    {
     "stage": "root",
     "time": "27/06/2025 (hiệu lực 01/09/2025)",
     "actor": "Quốc hội",
     "title": "Nghị quyết 222/2025/QH15 về Trung tâm tài chính quốc tế tại Việt Nam",
     "url": "https://vifcdanang.vn/uploads/tailieu/File_eng/1_Resolution_222_2025_QH15.pdf",
     "phrase": "222/2025/QH15; TP.HCM và Đà Nẵng; sandbox",
     "change": "Gốc luật chơi: thành lập, quản lý, giám sát, cơ chế đặc thù. Mọi bài sau là diễn giải văn bản này.",
     "reliability": "Tầng 1/2 gốc — cao nhất. Link là bản PDF tiếng Anh trên vifcdanang.vn đã kiểm tra; bản tiếng Việt gốc tra tại quochoi.vn.",
     "limit": "Chưa lưu link trực tiếp các Nghị định 323–330/2025/NĐ-CP và Luật Tòa án chuyên biệt trong app."
    },
    {
     "stage": "first",
     "time": "08/07/2026",
     "actor": "Đỗ Hùng — Tạp chí Ngân hàng",
     "title": "VIFC-DN: Xác lập vị thế Việt Nam trên bản đồ tài chính toàn cầu",
     "url": "https://tapchinganhang.gov.vn/vifc-dn-xac-lap-vi-the-viet-nam-tren-ban-do-tai-chinh-toan-cau-17517.html",
     "phrase": "VIFC-DN; bản đồ tài chính toàn cầu",
     "change": "Bài sớm nhất trong cụm đo được: đóng khung vị thế, chưa lộ trình kỹ thuật.",
     "reliability": "Tầng 2 — tạp chí ngành NHNN, đọc ẩn ý.",
     "limit": "Là bài sớm nhất trong 7 bài đã đo, không khẳng định là bài đầu tiên toàn internet."
    },
    {
     "stage": "analysis",
     "time": "11/08/2026",
     "actor": "PGS.,TS. Trần Việt Dũng — Tạp chí Ngân hàng",
     "title": "Dịch vụ ngân hàng số trong Trung tâm tài chính quốc tế: Khung năng lực vận hành và hàm ý cho Việt Nam",
     "url": "https://tapchinganhang.gov.vn/dich-vu-ngan-hang-so-trong-trung-tam-tai-chinh-quoc-te-khung-nang-luc-van-hanh-va-ham-y-cho-viet-nam-17555.html",
     "phrase": "2026–2027 eKYC phi cư trú; ISO 20022; tường lửa tài chính; CBDC bán buôn",
     "change": "Thêm lộ trình 3 giai đoạn và điều kiện rủi ro — phần quyết định tốc độ tiền thật.",
     "reliability": "Tầng 2 — phân tích chuyên môn, không phải văn bản điều hành.",
     "limit": "Lộ trình là đề xuất của tác giả, chưa phải cam kết chính thức có mốc pháp lý."
    },
    {
     "stage": "repost",
     "time": "15/09/2026 (đo 17/12/2026)",
     "actor": "vienkinhteso.vn; baovephapluat.vn",
     "title": "Đăng lại nguyên tiêu đề bài 10/09 (vienkinhteso.vn); bản đổi tiêu đề hào nhoáng hơn (baovephapluat.vn)",
     "phrase": "Việt Nam vươn mình trên bản đồ tài chính toàn cầu",
     "change": "Đổi tiêu đề theo hướng khẩu hiệu; cắt lộ trình chậm, kiểm soát vốn, AML/KYC và tường lửa.",
     "reliability": "Báo thị trường — chỉ đo đám đông, không đổi đèn.",
     "limit": "Chưa lưu link trực tiếp hai bài này trong app; số B là số tìm thấy khi tìm tiêu đề nguyên văn, không phải tổng đăng lại."
    },
    {
     "stage": "social",
     "time": "Chưa rõ ngày (ảnh chụp người dùng gửi 17/12/2026)",
     "actor": "Nguyễn Văn Gà (@ngvanchicken) trên X",
     "title": "Bài đăng dẫn bài hạ tầng thanh toán xuyên biên giới 05/09/2026, kết luận mua cổ phiếu ngân hàng lớn nhất rồi quên đi",
     "phrase": "mua cổ phiếu của những ngân hàng lớn nhất. Sau đó quên đi",
     "change": "Thêm kết luận đầu tư bán lẻ mà bài gốc không có; cắt toàn bộ điều kiện/lộ trình tới sau 2029.",
     "reliability": "Mạng xã hội — đo narrative đám đông, độ tin cậy thấp nhất.",
     "limit": "Chưa có link bài đăng X trực tiếp; chỉ có ảnh chụp. Không suy ra điều hướng có tổ chức từ một bài đăng."
    }
   ]
  },
  {
   "id": "credit-rates-fx",
   "title": "Tín dụng 15% + ép lãi suất xuống + giữ tỷ giá: ba mục tiêu cùng lúc",
   "verdict": "now",
   "status": "waiting",
   "score_at": "Chấm khi có số cuối 2026: tín dụng, huy động, lãi suất huy động, tỷ giá, CPI và nợ xấu cùng lúc.",
   "falsify": "Nếu lãi suất huy động tăng mạnh trở lại, NHNN phải hút thanh khoản qua thị trường mở hoặc tỷ giá trượt nhanh kèm lạm phát nhích lên, ẩn ý “ba mục tiêu cùng lúc đang căng” được xác nhận theo hướng xấu. Nếu tín dụng đạt 15% mà huy động theo kịp, nợ xấu không tăng, tỷ giá yên, thì đọc căng thẳng là quá tay.",
   "timeline": [
    {
     "date": "03/07/2026",
     "stage": "Tin gốc",
     "label": "Hội nghị NHNN sơ kết 6 tháng",
     "detail": "Tín dụng khoảng 15%, giữ lãi suất điều hành, điệp khúc minh bạch/thực chất."
    },
    {
     "date": "07/08/2026",
     "stage": "Chính sách",
     "label": "Văn bản 7125/NHNN-TD",
     "detail": "Chương trình tín dụng động lực tăng trưởng + DNNVV, ưu đãi tối thiểu 1%/năm."
    },
    {
     "date": "14–28/08/2026",
     "stage": "Gieo nội bộ",
     "label": "Bài triển khai + bài cảnh báo tỷ giá",
     "detail": "Bơm tín dụng đi cùng lời nhắc truyền dẫn tỷ giá sang lạm phát."
    },
    {
     "date": "Cuối 11/2026",
     "stage": "Lan ngoài/số thị trường",
     "label": "Tín dụng tăng 14,4% theo báo thị trường",
     "detail": "Sát mục tiêu 15% cả năm; cần đối chiếu số NHNN tầng 1."
    },
    {
     "date": "Cuối 2026",
     "stage": "Chấm đúng/sai",
     "label": "Ba mục tiêu cùng đứng được không",
     "detail": "Huy động theo kịp, tỷ giá yên, nợ xấu không tăng thì đọc căng thẳng là quá tay; ngược lại xác nhận sức căng."
    }
   ],
   "provenance": [
    {
     "stage": "root",
     "time": "07/08/2026",
     "actor": "NHNN",
     "title": "Văn bản 7125/NHNN-TD triển khai Chương trình tín dụng động lực tăng trưởng và DNNVV",
     "url": "https://sbv.gov.vn/vi/w/ng%C3%A0nh-ng%C3%A2n-h%C3%A0ng-tri%E1%BB%83n-khai-ch%C6%B0%C6%A1ng-tr%C3%ACnh-t%C3%ADn-d%E1%BB%A5ng-h%C6%B0%E1%BB%9Bng-%C4%91%E1%BA%BFn-c%C3%A1c-%C4%91%E1%BB%99ng-l%E1%BB%B1c-t%C4%83ng-tr%C6%B0%E1%BB%9Fng-kinh-t%E1%BA%BF-v%C3%A0-doanh-nghi%E1%BB%87p-nh-1?redirect=%2Fvi%2Fchien-luoc-va-ke-hoach-hanh-%25C4%2591ong-nganh-ngan-hang",
     "phrase": "7125/NHNN-TD; thấp hơn tối thiểu 1%/năm",
     "change": "Gốc điều hành: đối tượng, lĩnh vực ưu tiên, ưu đãi lãi suất tối thiểu 1%/năm, triển khai từ tháng 8/2026.",
     "reliability": "Tầng 1 — văn bản/thông cáo NHNN, cao nhất cho cụm này.",
     "limit": "Link là bài thông cáo trên sbv.gov.vn; toàn văn văn bản 7125 chưa lưu trong app."
    },
    {
     "stage": "first",
     "time": "03/07/2026",
     "actor": "Hương Giang – Trà Giang – Hoàng Giáp — Tạp chí Ngân hàng",
     "title": "Minh bạch và thực chất: “Chìa khóa” để ngành Ngân hàng phát triển an toàn, bền vững",
     "url": "https://tapchinganhang.gov.vn/minh-bach-va-thuc-chat-chia-khoa-de-nganh-ngan-hang-phat-trien-an-toan-ben-vung-17497.html",
     "phrase": "minh bạch và thực chất; thay vì tối đa hóa lợi nhuận trong ngắn hạn",
     "change": "Tường thuật hội nghị NHNN: tín dụng khoảng 15%, giữ lãi suất điều hành, ép kỷ luật ngân hàng.",
     "reliability": "Tầng 2 nhưng dẫn phát biểu điều hành thật — trọng lượng cao.",
     "limit": "Là tường thuật, không thay văn bản chỉ đạo gốc."
    },
    {
     "stage": "analysis",
     "time": "28/08/2026",
     "actor": "PGS., TS. Nguyễn Văn Công — Tạp chí Ngân hàng",
     "title": "Tác động của tỉ giá hối đoái đến lạm phát tại Việt Nam và một số hàm ý chính sách",
     "url": "https://tapchinganhang.gov.vn/tac-dong-cua-ti-gia-hoi-doai-den-lam-phat-tai-viet-nam-va-mot-so-ham-y-chinh-sach-17601.html",
     "phrase": "truyền dẫn tỷ giá; mất giá VND làm tăng lạm phát",
     "change": "Thêm ràng buộc cứng: tỷ giá là giới hạn của bơm tín dụng.",
     "reliability": "Tầng 2 — nghiên cứu học thuật trên tạp chí ngành.",
     "limit": "Hệ số truyền dẫn là ước lượng nghiên cứu, không phải số điều hành."
    },
    {
     "stage": "repost",
     "time": "Đo 17/12/2026",
     "actor": "congthuong.vn; stockbiz.vn",
     "title": "Tin chương trình mở 4 ngân hàng/220 nghìn tỷ lên 19 ngân hàng/khoảng 407 nghìn tỷ; tín dụng cuối 11/2026 khoảng 21,2 triệu tỷ, tăng 14,4%",
     "phrase": "407 nghìn tỷ; 21,2 triệu tỷ; tăng 14,4%",
     "change": "Thêm số triển khai mới, đổi hướng tiêu đề khơi thông vốn SME; cắt phần ép kỷ luật và ràng buộc tỷ giá.",
     "reliability": "Báo thị trường — số cần đối chiếu lại tầng 1 (NHNN/Cục Thống kê) trước khi dùng.",
     "limit": "Chưa lưu link trực tiếp; số 407 nghìn tỷ và 14,4% chưa đối chiếu văn bản NHNN trong app."
    },
    {
     "stage": "unknown",
     "time": "Chưa đo",
     "actor": "Mạng xã hội",
     "title": "Chưa truy vết lan truyền mạng xã hội cho cụm này",
     "phrase": "7125/NHNN-TD; tín dụng 15%",
     "change": "Chưa có dữ kiện thêm/cắt ở lớp mạng xã hội.",
     "reliability": "Chưa đo — không kết luận.",
     "limit": "Cần lượt đo B riêng bằng cụm từ đặc trưng trước khi ghi bất kỳ số nào."
    }
   ]
  },
  {
   "id": "digital-assets",
   "title": "Tài sản số: sandbox hẹp, stablecoin là cửa sau tỷ giá",
   "verdict": "watch",
   "status": "waiting",
   "score_at": "Chấm khi có giấy phép đầu tiên kèm yêu cầu dự trữ/AML, hoặc thí điểm kéo dài không cấp phép.",
   "falsify": "Nếu xuất hiện giấy phép sàn/stablecoin với yêu cầu dự trữ và AML rõ ràng, ẩn ý “đưa vào vòng giám sát” mạnh lên. Nếu thí điểm kéo dài không cấp phép, không khung dự trữ, thì đây vẫn là gieo chữ chưa gieo luật.",
   "timeline": [
    {
     "date": "14/06/2025",
     "stage": "Tin gốc",
     "label": "Luật 71/2025/QH15",
     "detail": "Định nghĩa tài sản số/mã hóa, hiệu lực 01/01/2026."
    },
    {
     "date": "09/09/2025",
     "stage": "Chính sách",
     "label": "Nghị quyết 05/2025/NQ-CP",
     "detail": "Thí điểm thị trường tài sản mã hóa 5 năm, cấp phép qua Bộ Tài chính."
    },
    {
     "date": "17/07–03/09/2026",
     "stage": "Gieo nội bộ",
     "label": "3 bài sandbox–stablecoin–Gen Z",
     "detail": "A trung bình, B thấp: gieo khung pháp lý, chưa đẩy sóng bán lẻ."
    },
    {
     "date": "Chưa có mốc",
     "stage": "Chờ xác nhận",
     "label": "Giấy phép đầu tiên",
     "detail": "Yêu cầu dự trữ, AML, bảo vệ người dùng vận hành thật hay không."
    },
    {
     "date": "Khi cấp phép/không cấp phép",
     "stage": "Chấm đúng/sai",
     "label": "Đưa vào vòng giám sát hay gieo chữ",
     "detail": "Có cấp phép + dự trữ + AML thì ẩn ý mạnh lên; kéo dài không cấp phép thì vẫn là gieo chữ."
    }
   ],
   "provenance": [
    {
     "stage": "root",
     "time": "14/06/2025 và 09/09/2025",
     "actor": "Quốc hội; Chính phủ",
     "title": "Luật Công nghiệp công nghệ số 71/2025/QH15 (hiệu lực 01/01/2026) + Nghị quyết 05/2025/NQ-CP thí điểm thị trường tài sản mã hóa 5 năm",
     "phrase": "71/2025/QH15; 05/2025/NQ-CP; vốn điều lệ tối thiểu 10.000 tỷ đồng",
     "change": "Gốc luật chơi: định nghĩa tài sản số/mã hóa, chỉ tổ chức Bộ Tài chính cấp phép mới được cung cấp dịch vụ.",
     "reliability": "Tầng 1/2 gốc — cao nhất.",
     "limit": "Chưa lưu link trực tiếp toàn văn hai văn bản trong app; tra tại quochoi.vn/baochinhphu.vn. Nghị định 94/2025/NĐ-CP là sandbox ngân hàng hẹp, không phải sandbox sàn crypto."
    },
    {
     "stage": "first",
     "time": "17/07/2026",
     "actor": "PGS., TS. Nguyễn Minh Sáng — Tạp chí Ngân hàng",
     "title": "Cơ chế thử nghiệm có kiểm soát cho tài sản kỹ thuật số: Kinh nghiệm quốc tế và hàm ý chính sách",
     "url": "https://tapchinganhang.gov.vn/co-che-thu-nghiem-co-kiem-soat-cho-tai-san-ky-thuat-so-kinh-nghiem-quoc-te-va-ham-y-chinh-sach-17531.html",
     "phrase": "narrow-scope banking sandbox; thử nghiệm có kiểm soát",
     "change": "Bài sớm nhất trong cụm: gọi mô hình Việt Nam là sandbox phạm vi hẹp so với Anh, Singapore, Thụy Sĩ, UAE.",
     "reliability": "Tầng 2 — thăm dò khung pháp lý.",
     "limit": "So sánh quốc tế là nhận định tác giả, không phải quyết định cấp phép."
    },
    {
     "stage": "analysis",
     "time": "01/08/2026",
     "actor": "ThS. Trần Thị Thùy Dương — Tạp chí Ngân hàng",
     "title": "So sánh quy định Hoa Kỳ và EU đối với stablecoin neo tiền pháp định",
     "url": "https://tapchinganhang.gov.vn/so-sanh-cac-quy-dinh-cua-hoa-ky-va-lien-minh-chau-au-doi-voi-stablecoin-neo-tien-phap-dinh-mot-so-kinh-nghiem-cho-viet-nam-17563.html",
     "phrase": "stablecoin; trú ẩn khi VND chịu áp lực mất giá; hoàn đổi hàng loạt",
     "change": "Thêm góc cửa sau tỷ giá: stablecoin neo USD là vấn đề dự trữ/chủ quyền tiền tệ.",
     "reliability": "Tầng 2 — nghiên cứu so sánh luật.",
     "limit": "Bài ghi rõ chưa có thống kê chính thức về dùng stablecoin trong nước."
    },
    {
     "stage": "repost",
     "time": "Đo 17/12/2026",
     "actor": "phocaptaisanso.com",
     "title": "Giải thích khung pháp lý tài sản số: Nghị định 94 chỉ gồm chấm điểm tín dụng, Open API, cho vay ngang hàng",
     "url": "https://phocaptaisanso.com/tin-tuc/khung-phap-ly-tai-san-so-viet-nam",
     "phrase": "Nghị định 94/2025/NĐ-CP; 05/2025/NQ-CP",
     "change": "Giữ đúng phần hay bị xào cắt: sandbox ngân hàng hẹp khác thí điểm thị trường tài sản mã hóa.",
     "reliability": "Trang giải thích ngoài nhà nước — dùng đối chiếu, gốc vẫn là văn bản luật.",
     "limit": "Không phải nguồn chính thức; mọi mốc pháp lý phải quay về văn bản gốc."
    },
    {
     "stage": "unknown",
     "time": "Chưa đo",
     "actor": "Mạng xã hội",
     "title": "Chưa truy vết lan truyền mạng xã hội cho cụm này",
     "phrase": "sandbox tài sản số; stablecoin Việt Nam",
     "change": "Chưa có dữ kiện thêm/cắt ở lớp mạng xã hội.",
     "reliability": "Chưa đo — không kết luận.",
     "limit": "0 đăng lại nguyên tiêu đề tìm thấy cho bài 17/07; chưa đo lan truyền đổi tiêu đề."
    }
   ]
  },
  {
   "id": "capital-account",
   "title": "Tự do hóa cán cân tài chính: cùng một nhóm tác giả gieo hai bài",
   "verdict": "watch",
   "status": "waiting",
   "score_at": "Chấm khi xuất hiện/không xuất hiện văn bản lộ trình mở cửa vốn–ngoại hối tổ chức trong IFC kèm mốc.",
   "falsify": "Nếu không xuất hiện văn bản lộ trình mở cửa vốn/ngoại hối tổ chức trong IFC kèm mốc thời gian, cụm này chỉ là lý luận. Nếu có mốc và ngưỡng cụ thể khớp ngôn ngữ hai bài, ẩn ý chuẩn bị chính sách mạnh lên.",
   "timeline": [
    {
     "date": "26/06/2026",
     "stage": "Gieo nội bộ",
     "label": "Bài định lượng 37 nền kinh tế",
     "detail": "Ngưỡng mở cửa tối ưu đánh đổi tăng trưởng–ổn định."
    },
    {
     "date": "28/07/2026",
     "stage": "Gieo nội bộ",
     "label": "Bài kinh nghiệm quốc tế",
     "detail": "Cùng nhóm tác giả, kẹp giữa cụm IFC tháng 7–9/2026."
    },
    {
     "date": "17/12/2026",
     "stage": "Lan ngoài",
     "label": "B = 0 tìm thấy",
     "detail": "Gieo nội bộ thuần, chưa đẩy ra công chúng."
    },
    {
     "date": "Chưa có mốc",
     "stage": "Chờ xác nhận",
     "label": "Văn bản lộ trình mở cửa vốn",
     "detail": "Mốc và ngưỡng cụ thể khớp ngôn ngữ hai bài hay không."
    },
    {
     "date": "Khi có/không có văn bản",
     "stage": "Chấm đúng/sai",
     "label": "Chuẩn bị chính sách hay lý luận",
     "detail": "Không có văn bản thì cụm chỉ là lý luận."
    }
   ],
   "provenance": [
    {
     "stage": "root",
     "time": "Chưa có",
     "actor": "Chưa xác định",
     "title": "Chưa có văn bản/số liệu gốc mở cửa cán cân tài chính được nêu trong hai bài",
     "phrase": "tự do hóa cán cân tài chính; ngưỡng mở cửa tối ưu",
     "change": "Không có gốc chính sách để truy; cụm này bắt đầu từ nghiên cứu, không phải quyết định.",
     "reliability": "Thiếu gốc — hạ độ tin cậy, không dùng đổi tỷ trọng.",
     "limit": "Đây là giới hạn quan trọng nhất của cụm: gieo lý luận trước quyết định."
    },
    {
     "stage": "first",
     "time": "26/06/2026",
     "actor": "ThS. Lê Quốc Hưng và cộng sự — Tạp chí Ngân hàng",
     "title": "Tác động của tự do hóa cán cân tài chính đến tăng trưởng và ổn định tài chính",
     "url": "https://tapchinganhang.gov.vn/tac-dong-cua-tu-do-hoa-can-can-tai-chinh-den-tang-truong-kinh-te-va-on-dinh-tai-chinh-ham-y-chinh-sach-cho-viet-nam-17673.html",
     "phrase": "37 nền kinh tế 1985–2023; ngưỡng tối ưu",
     "change": "Định lượng đánh đổi tăng trưởng–ổn định, tự khóa bằng ngôn ngữ ngưỡng/thận trọng.",
     "reliability": "Tầng 2 — nghiên cứu trong hệ thống ngân hàng.",
     "limit": "Ngưỡng tối ưu là kết quả mô hình, không phải mục tiêu chính sách công bố."
    },
    {
     "stage": "analysis",
     "time": "28/07/2026",
     "actor": "ThS. Lê Quốc Hưng và cộng sự — Tạp chí Ngân hàng",
     "title": "Kinh nghiệm quốc tế về tự do hóa cán cân tài chính",
     "url": "https://tapchinganhang.gov.vn/kinh-nghiem-quoc-te-ve-tu-do-hoa-can-can-tai-chinh-va-bai-hoc-cho-cac-nen-kinh-te-dang-phat-trien-17561.html",
     "phrase": "bộ ba bất khả thi; dừng đột ngột; tháo chạy vốn",
     "change": "Thêm bài học rủi ro sau 32 ngày, cùng nhóm tác giả — cấu trúc chuẩn bị chính sách hoặc sản lượng đề tài.",
     "reliability": "Tầng 2 — cùng nguồn, không phải xác nhận độc lập.",
     "limit": "Hai bài cùng nhóm không tính là hai nguồn độc lập."
    },
    {
     "stage": "repost",
     "time": "Đo 17/12/2026",
     "actor": "Ngoài tạp chí",
     "title": "0 nơi đăng lại/xào lại tìm thấy; kết quả đều quay về tapchinganhang.gov.vn",
     "phrase": "tự do hóa cán cân tài chính",
     "change": "Không có bản xào để đọc phần bị cắt; sự vắng mặt của B là dữ kiện.",
     "reliability": "Số tìm thấy khi đo, không phải tổng toàn internet.",
     "limit": "Chưa đo mạng xã hội kín/nhóm riêng."
    },
    {
     "stage": "unknown",
     "time": "Chưa đo",
     "actor": "Mạng xã hội",
     "title": "Chưa truy vết mạng xã hội cho cụm này",
     "phrase": "mở cửa cán cân tài chính Việt Nam",
     "change": "Chưa có dữ kiện.",
     "reliability": "Chưa đo — không kết luận.",
     "limit": "B thấp rõ ở lớp báo; lớp mạng xã hội chưa đo riêng."
    }
   ]
  },
  {
   "id": "global-plumbing",
   "title": "Địa chính trị + quỹ hưu trí toàn cầu: đúng plumbing, chưa có số đổi đèn",
   "verdict": "skip",
   "status": "waiting",
   "score_at": "Chấm lại khi bài cùng chủ đề dày lên kèm số thanh khoản/vốn hoặc văn bản Basel III/LCR–NSFR.",
   "falsify": "Nếu các bài sau cùng chủ đề xuất hiện dày kèm số thanh khoản/vốn cụ thể hoặc văn bản Basel III/LCR–NSFR, nâng từ Bỏ qua lên Theo dõi.",
   "timeline": [
    {
     "date": "22/08/2026",
     "stage": "Gieo nội bộ",
     "label": "Bài quỹ hưu trí toàn cầu",
     "detail": "Dịch chuyển cấu trúc tác động thị trường nợ."
    },
    {
     "date": "07/09/2026",
     "stage": "Gieo nội bộ",
     "label": "Bài địa chính trị–ngân hàng",
     "detail": "Không cùng khung, không mốc quyết định."
    },
    {
     "date": "Hằng tuần",
     "stage": "Số gốc",
     "label": "Đèn Plumbing từ snapshot 113 mục",
     "detail": "Số thật quyết định, chữ chỉ nhắc bối cảnh."
    },
    {
     "date": "Chưa có mốc",
     "stage": "Chờ xác nhận",
     "label": "Basel III/LCR–NSFR hoặc số vốn cụ thể",
     "detail": "Xuất hiện thì nâng từ Bỏ qua lên Theo dõi."
    }
   ],
   "provenance": [
    {
     "stage": "root",
     "time": "Hằng tuần (app đang dùng)",
     "actor": "Fed/FRED, NY Fed, Kho bạc Mỹ — tầng 1",
     "title": "Số plumbing gốc trong snapshot GitHub 113 mục: SOFR, repo, dealer, dự trữ, TGA",
     "phrase": "SOFR; ON RRP; TGA; WALCL",
     "change": "Gốc số của app; hai bài chữ chỉ là bối cảnh, không thay số.",
     "reliability": "Tầng 1 — quyết định đèn Plumbing.",
     "limit": "Số quốc tế ngoài Mỹ (BIS) chậm theo quý, không dùng đổi đèn tuần."
    },
    {
     "stage": "first",
     "time": "22/08/2026",
     "actor": "Đức Thuận – Quỳnh Anh (NHNN) — Tạp chí Ngân hàng",
     "title": "Dịch chuyển cơ cấu đầu tư quỹ hưu trí toàn cầu và thị trường nợ thế giới",
     "url": "https://tapchinganhang.gov.vn/su-dich-chuyen-co-cau-dau-tu-cua-cac-quy-huu-tri-toan-cau-va-tac-dong-doi-voi-thi-truong-no-the-gioi-17539.html",
     "phrase": "quỹ hưu trí toàn cầu; thị trường nợ; truyền dẫn chính sách tiền tệ",
     "change": "Tổng quan cấu trúc, không số mới làm đổi đèn.",
     "reliability": "Tầng 2 — bối cảnh.",
     "limit": "Không gắn mốc chính sách Việt Nam cụ thể."
    },
    {
     "stage": "analysis",
     "time": "07/09/2026",
     "actor": "Nguyễn Minh Sáng — Tạp chí Ngân hàng",
     "title": "Bất ổn địa chính trị, ổn định hệ thống ngân hàng và chính sách vĩ mô",
     "url": "https://tapchinganhang.gov.vn/tac-dong-cua-bat-on-dia-chinh-tri-den-su-on-dinh-cua-he-thong-ngan-hang-va-vai-tro-cua-cac-chinh-sach-vi-mo-17641.html",
     "phrase": "bất ổn địa chính trị; an toàn vĩ mô",
     "change": "Khác tác giả, khác khung với bài quỹ hưu trí — chưa thành narrative.",
     "reliability": "Tầng 2 — bối cảnh.",
     "limit": "A thấp: 2 bài rời không đủ dấu hiệu điều hướng."
    },
    {
     "stage": "unknown",
     "time": "Chưa đo",
     "actor": "Bài xào/mạng xã hội",
     "title": "Chưa đo đăng lại riêng cho cụm này",
     "phrase": "quỹ hưu trí toàn cầu thị trường nợ",
     "change": "Chưa có dữ kiện thêm/cắt.",
     "reliability": "Chưa đo — ghi rõ, không suy số.",
     "limit": "Cần lượt đo B riêng nếu cụm được nâng mức theo dõi."
    }
   ]
  }
 ]
}'''


def seed_data(now: str) -> dict:
    data = json.loads(SEED_JSON)
    data["generated_at"] = now
    data["last_checked_at"] = now
    data["seeded_at"] = now
    data["seed_note"] = (
        "Tự sinh bởi narrative.py 5.4.6 từ hạt giống đo 17/12/2026; "
        "người dùng không tạo/dán tay file này.")
    return data


def write_events(data: dict) -> None:
    os.makedirs(NARRATIVE_DIR, exist_ok=True)
    tmp = EVENTS + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=1)
        f.write("\n")
    os.replace(tmp, EVENTS)


def load_or_seed(now: str) -> tuple[dict, bool]:
    """Trả (dữ liệu, vừa_gieo_hạt). Tự tạo thư mục/file nếu chưa có."""
    os.makedirs(NARRATIVE_DIR, exist_ok=True)
    if not os.path.exists(HISTORY):
        open(HISTORY, "a", encoding="utf-8").close()
    raw = ""
    if os.path.exists(EVENTS):
        with open(EVENTS, encoding="utf-8") as f:
            raw = f.read()
    if not raw.strip():
        data = seed_data(now)
        write_events(data)
        return data, True
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise SystemExit(
            f"events.json hỏng JSON ({exc}); không ghi đè để giữ dữ liệu. "
            "Sửa hoặc xóa file rồi Run workflow lại, code sẽ tự sinh bản mới.")
    if not isinstance(data, dict) \
            or data.get("kind") != "dong-tien-narrative-history" \
            or not isinstance(data.get("events"), list):
        raise SystemExit(
            "events.json không đúng định dạng dong-tien-narrative-history; "
            "không ghi đè. Xóa file rồi Run workflow lại để code tự sinh.")
    if not data["events"]:
        seed = seed_data(now)
        for key in ("measured_at", "rule", "tiers", "events",
                    "seeded_at", "seed_note", "last_checked_at"):
            data[key] = seed[key]
        data["generated_at"] = now
        write_events(data)
        return data, True
    return data, False


def normalize(raw: str) -> str:
    text = re.sub(r"(?s)<!--.*?-->", " ", raw)
    text = re.sub(r"(?is)<(script|style).*?</\1>", " ", text)
    text = re.sub(r"(?s)<[^>]+>", " ", text)
    return re.sub(r"\s+", " ", html.unescape(text)).strip()


def hashable(text: str) -> str:
    """Bỏ đồng hồ/ngày hiện tại ở đầu trang (tapchinganhang.gov.vn in
    'Thứ năm 17/12/2026 23:14' mỗi lượt tải) khỏi đầu vào băm, nếu
    không hash đổi mỗi lượt cron dù bài không đổi một chữ."""
    text = re.sub(
        r"(?i)(thứ (hai|ba|tư|năm|sáu|bảy)|chủ nhật)"
        r"[, ]+\d{1,2}/\d{1,2}/\d{4}( \d{1,2}:\d{2}(:\d{2})?)?",
        " ", text)
    text = re.sub(r"(?i)(thứ (hai|ba|tư|năm|sáu|bảy)|chủ nhật)"
                  r"[, ]+ngày \d{1,2} tháng \d{1,2} năm \d{4}", " ", text)
    return re.sub(r"\s+", " ", text).strip()


def title_of(raw: str) -> str:
    m = re.search(r"(?is)<title[^>]*>(.*?)</title>", raw)
    return normalize(m.group(1))[:300] if m else ""


# ---------- Quét bài mới Tạp chí Ngân hàng (5.4.6, chấm liên quan 5.4.9) ----------
# Trang danh mục thật của tapchinganhang.gov.vn (kiểm chứng trực
# tiếp 21/12/2026: HTTP 200, link bài dạng <slug>-<id>.html kèm
# title, trang bài có meta article:published_time). Tạp chí đăng
# theo số nên bài mới nhất có thể cách hiện tại nhiều tuần — quét
# ghi đúng ngày đó thay vì để người dùng tưởng kho chết.
SCAN_PAGES = [
    "https://tapchinganhang.gov.vn/",
    "https://tapchinganhang.gov.vn/chinh-sach",
    "https://tapchinganhang.gov.vn/thi-truong-tai-chinh",
    "https://tapchinganhang.gov.vn/nghien-cuu-trao-doi",
    "https://tapchinganhang.gov.vn/quoc-te",
    "https://tapchinganhang.gov.vn/cong-nghe-ngan-hang-so",
    "https://tapchinganhang.gov.vn/hoat-dong-ngan-hang",
    "https://tapchinganhang.gov.vn/kinh-te-xa-hoi",
    "https://tapchinganhang.gov.vn/bai-viet-khoa-hoc-chuyen-sau",
]
# 7 tiêu chí đã chốt, khớp bằng slug + tiêu đề đã bỏ dấu.
SCAN_CRITERIA = {
    "Thanh khoản": ["thanh khoan", "lai suat lien ngan hang",
                    "thi truong mo", "du tru bat buoc", "omo"],
    "Kỳ vọng lãi suất": ["lai suat dieu hanh", "lai suat cho vay",
                         "lai suat huy dong", "chinh sach tien te",
                         "fomc", "duong loi lai suat"],
    "Tỷ giá": ["ty gia", "ti gia", "ngoai hoi", "usd/vnd",
               "mat gia dong", "pha gia"],
    "Tín dụng": ["tin dung", "cho vay", "no xau", "tang truong tin dung"],
    "Plumbing": ["thanh toan", "iso 20022", "luu ky", "bu tru",
                 "ha tang thanh toan", "open api", "ekyc", "kyc"],
    "Trung tâm tài chính quốc tế": ["trung tam tai chinh quoc te",
                                    "vifc", "sandbox tai chinh"],
    "Tài sản số": ["tai san so", "tai san ma hoa", "stablecoin",
                   "tien ma hoa", "blockchain", "cbdc", "tien ky thuat so"],
}

# Chấm liên quan thật (5.4.9): khớp từ khóa chung chưa đủ. Tín hiệu
# mạnh ở tiêu đề/trích đoạn mới đẩy Đọc ngay/Theo dõi; bài lễ nghi
# bị loại, tín dụng cấp quỹ nhân dân/bán lẻ bị hạ tham khảo.
CEREMONIAL_TERMS = [
    "thu tri an", "tri an cong tac vien", "tri an ban doc",
    "chuc mung nam moi", "le ky niem", "ky niem ngay thanh lap",
    "gap mat dau xuan", "trao giai thuong", "phat dong cuoc thi",
    "cuoc thi viet", "thu cam on", "dang uy", "tong ket cong tac",
    "tiep doan", "xa giao", "be mac", "khai mac hoi thao",
    "reelected", "appointed to", "award", "anniversary celebration",
    "trao tang", "huy hieu", "cong doan", "ban thuong vu",
    "hoi nghi ban chap hanh", "ky ket hop tac", "tham va lam viec",
    "tiep va lam viec", "khen thuong", "bo nhiem", "college fed challenge",
    "announces winners", "enforcement action", "termination of enforcement",
    "charges ", "settles charges", "fraud scheme", "offering fraud",
    "approval of application", "appointments to", "readout:",
    "sanctions ", "whistleblower awards",
]
STRONG_SIGNALS = [
    ("Thanh khoản", "thanh khoản hệ thống/thị trường mở",
     ["thanh khoan he thong", "lai suat lien ngan hang",
      "thi truong mo", "omo", "du tru bat buoc", "bom tien",
      "hut tien", "mua ngoai te", "ban ngoai te"]),
    ("Kỳ vọng lãi suất", "lãi suất điều hành/chính sách tiền tệ",
     ["lai suat dieu hanh", "chinh sach tien te",
      "lai suat huy dong", "lai suat cho vay", "fomc",
      "duong loi lai suat"]),
    ("Tỷ giá", "tỷ giá/ngoại hối",
     ["ty gia", "ti gia", "ngoai hoi", "usd/vnd",
      "du tru ngoai hoi", "pha gia", "mat gia dong"]),
    ("Tín dụng", "tín dụng/nợ xấu toàn hệ thống",
     ["tang truong tin dung", "tin dung toan he thong",
      "room tin dung", "no xau he thong", "ty le no xau",
      "tin dung bat dong san", "cho vay margin"]),
    ("Plumbing", "hạ tầng thanh toán/bù trừ/lưu ký",
     ["thanh toan xuyen bien gioi", "ha tang thanh toan",
      "iso 20022", "bu tru", "luu ky", "open api",
      "ekyc phi cu tru", "tai khoan da tien te",
      "he thong thanh toan"]),
    ("Trung tâm tài chính quốc tế", "IFC/VIFC",
     ["trung tam tai chinh quoc te", "vifc", "sandbox tai chinh",
      "co che thu nghiem co kiem soat", "dong von toan cau"]),
    ("Tài sản số", "thí điểm tài sản mã hóa/stablecoin/CBDC",
     ["thi diem thi truong tai san ma hoa", "tai san ma hoa",
      "stablecoin", "cbdc", "tien ma hoa", "tai san so"]),
    ("Kỳ vọng lãi suất", "FOMC/lãi suất Fed",
     ["federal open market committee", "fomc", "federal funds rate",
      "monetary policy", "interest rate decision",
      "summary of economic projections", "dot plot"]),
    ("Thanh khoản", "bảng cân đối/dự trữ/repo Fed",
     ["balance sheet", "reserve balances", "overnight reverse repurchase",
      "standing repo", "quantitative tightening", "liquidity facility",
      "discount window", "bank term funding"]),
    ("Plumbing", "phát hành/đấu giá Kho bạc, thanh toán",
     ["treasury issuance", "refunding", "auction", "buyback",
      "payment system", "fedwire", "clearing", "settlement",
      "treasury market", "treasury international capital",
      "debt limit", "genius act"]),
    ("Số liệu vĩ mô", "GDP/PCE/lạm phát/lao động gốc",
     ["gross domestic product", "personal income and outlays",
      "pce price", "consumer price", "employment situation",
      "unemployment", "tinh hinh kinh te xa hoi", "chi so gia tieu dung",
      "san xuat cong nghiep", "tong san pham trong nuoc"]),
    # 5.6.10: hình thức văn bản ("luật số", "ban hành thông tư")
    # không phải tín hiệu tài chính — Luật Tố tụng hình sự từng lọt
    # kho + badge vì "luat so" +34. Chỉ chủ đề tài chính cụ thể.
    ("Luật & quy định", "luật/quy định tài chính đổi luật chơi",
     ["final rule", "proposed rule", "adopts amendments",
      "capital requirements", "liquidity requirements",
      "margin requirements", "disclosure requirements",
      "market structure", "regulation nms", "basel iii",
      "luat chung khoan", "luat cac to chuc tin dung",
      "luat ngan hang nha nuoc", "luat thue", "luat dau tu",
      "luat bao hiem tien gui", "luat phong chong rua tien",
      "thanh toan khong dung tien mat",
      "quy dinh ve thanh toan", "an toan von", "ty le an toan von"]),
    ("Kỳ vọng thị trường", "kỳ vọng/tâm lý đo trực tiếp",
     ["inflation expectations", "survey of consumer expectations",
      "household finance expectations", "ky vong lam phat",
      "tam ly thi truong", "market sentiment", "financial conditions",
      "economic outlook", "trien vong kinh te"]),
    ("Tín dụng", "tín dụng/nợ hộ gia đình, vốn ngân hàng",
     ["household debt", "delinquency", "credit conditions",
      "bank capital", "stress test", "lending standards"]),
]
GENERIC_TERMS = {
    "Thanh khoản": ["thanh khoan"],
    "Kỳ vọng lãi suất": ["lai suat"],
    "Tỷ giá": ["ty gia", "ngoai hoi"],
    "Tín dụng": ["tin dung", "cho vay", "no xau", "rui ro tin dung"],
    "Plumbing": ["thanh toan", "luu ky", "kyc", "ekyc"],
    "Trung tâm tài chính quốc tế": ["trung tam tai chinh"],
    "Tài sản số": ["tai san so", "blockchain", "tien ky thuat so"],
}
RELEVANCE_PENALTIES = [
    (["cong bo cong khai du toan", "du toan ngan sach cua cuc",
      "du toan ngan sach cua bo", "quyet dinh cong bo cong khai"], 42,
     "công khai dự toán/hành chính nội bộ cơ quan, không phải số liệu/chính sách hệ thống"),
    (["quy tin dung nhan dan", "qtdnd"], 42,
     "chỉ ở cấp quỹ tín dụng nhân dân, chưa cho thấy tín dụng/lãi suất toàn hệ thống"),
    (["di san", "trang an", "tin dung xanh", "tai chinh xanh"], 30,
     "chủ đề xanh/di sản hẹp, chưa chạm dòng tiền hệ thống"),
    (["thanh toan bang the", "the ngan hang"], 18,
     "thanh toán thẻ bán lẻ/pháp lý thẻ, chưa phải plumbing hệ thống"),
    (["cam co", "the chap", "hoan thien phap luat"], 18,
     "pháp lý bảo đảm hẹp, chưa cho thấy tín dụng toàn hệ thống đổi hướng"),
    (["the he z", "tu bao ve truoc rui ro"], 16,
     "góc người dùng cá nhân, tín hiệu chính sách còn gián tiếp"),
    (["hoc may", "khach hang ca nhan"], 10,
     "mô hình rủi ro bán lẻ, chưa phải tín dụng toàn hệ thống"),
    (["chuyen doi so ngan hang", "san pham, dich vu ngan hang"], 8,
     "chuyển đổi số/sản phẩm ngân hàng còn chung chung"),
    (["enforcement action", "charges", "settles charges",
      "fraud scheme", "offering fraud"], 60,
     "xử phạt/lừa đảo đơn lẻ, chưa đổi luật chơi hệ thống"),
    (["thanh toan khong tiep xuc", "the thanh toan", "pci dss",
      "trai nghiem thanh toan", "thanh toan so da tien ich",
      "mua le hoi", "sinh vien", "tiep suc doanh nghiep",
      "bat day", "vn index hoi", "co phieu thep hut tien"], 45,
     "sản phẩm/thị trường bán lẻ hoặc màu thị trường ngắn hạn, chưa phải dòng tiền hệ thống"),
    (["correction", "whistleblower", "trump accounts",
      "management of federal agency disbursements",
      "updates to regulatory thresholds"], 45,
     "sửa kỹ thuật/hành chính hẹp, chưa đổi luật chơi tài chính hệ thống"),
    (["ocop", "giao duc", "y te", "the thao", "van hoa"], 30,
     "ngoài trục dòng tiền/luật tài chính"),
    (["hoi thao", "hoi nghi tong ket", "gap mat"], 16,
     "hội thảo/tổng kết, tín hiệu chính sách gián tiếp"),
    (["mat bang ban le", "hieu suat cho thue", "thi truong ban le"], 30,
     "bất động sản bán lẻ/cho thuê, ngoài trục dòng tiền hệ thống"),
    (["hoc vien ngan hang", "dao tao", "tuyen sinh"], 30,
     "đào tạo/tuyển sinh, ngoài trục dòng tiền hệ thống"),
    (["an ninh mang", "do thi thong minh"], 20,
     "công nghệ/đô thị hẹp, chưa chạm dòng tiền hệ thống"),
    # 5.6.15 rà kho thật 26/12: lịch họp/hành chính, văn bản hợp
    # nhất (không phải luật mới), tuân thủ nước ngoài, lừa đảo
    # đơn lẻ không ghi charges, remarks xã giao, tổng kết thành
    # tích, lương thưởng lãnh đạo doanh nghiệp — đều không đổi
    # dòng tiền hệ thống, hạ khỏi danh sách chính.
    (["tentative schedule", "meeting schedule",
      "schedule of federal open market"], 45,
     "lịch họp/hành chính, không phải quyết định chính sách"),
    (["van ban hop nhat"], 30,
     "văn bản hợp nhất chỉ gom văn bản cũ, không phải luật mới; "
     "chỉ trọng yếu khi có mốc hiệu lực tương lai ghi rõ"),
    (["compliant with the basel", "finds hong kong",
      "peer review of"], 30,
     "đánh giá tuân thủ nước ngoài, chưa chạm dòng tiền Mỹ/Việt"),
    (["fake crypto", "used fake", "to steal more than",
      "investment fraud", "ponzi"], 60,
     "lừa đảo đơn lẻ, chưa đổi luật chơi hệ thống"),
    (["introductory remarks", "outreach event",
      "opening remarks at"], 30,
     "phát biểu xã giao/mở đầu sự kiện, tín hiệu chính sách yếu"),
    (["highlights 2026 accomplishments", "year in review",
      "accomplishments"], 45,
     "tổng kết thành tích cơ quan, không phải sự kiện mới"),
    (["executive compensation", "compensation disclosure"], 30,
     "lương thưởng lãnh đạo doanh nghiệp, ngoài trục dòng tiền"),
]
RELEVANCE_MAIN_MIN = 34
RELEVANCE_REPORT_MIN = 55

# 5.6.15: công bố số liệu gốc (BEA PCE/GDP, Cục Thống kê tháng,
# CPI/lao động) là sự thật nền của ba trục — tiêu đề công bố kèm
# số thật trong trích đoạn được cộng điểm như tín hiệu trích đoạn
# thứ hai, để mục mới đăng chạm Đọc ngay thay vì kẹt 34 phẳng.
DATA_RELEASE_TERMS = [
    "personal income and outlays", "gross domestic product",
    "gdp advance", "consumer price index", "employment situation",
    "tinh hinh kinh te xa hoi", "chi so gia tieu dung",
    "tong san pham trong nuoc", "san xuat cong nghiep",
    "industrial production and capacity",
]


def is_data_release(title: str) -> bool:
    title_f = fold(title or "")
    return any(t in title_f for t in DATA_RELEASE_TERMS)


def assess_relevance(title: str, excerpt: str, criteria: list) -> dict:
    """Điểm 0..100 + ưu tiên + lý do, gương của narrativeStore.ts."""
    title_f = fold(title or "")
    excerpt_f = fold(excerpt or "")
    # 5.6.7: hội nghị tổng kết là bối cảnh, không tự biến phát biểu
    # điều hành CSTT/lãi suất/tín dụng thành lễ nghi. Chỉ loại khi
    # tiêu đề không có tín hiệu chính sách/số liệu mạnh; bài bế mạc
    # hợp tác, tiếp xã giao, đảng ủy thuần túy vẫn bị loại.
    title_strong = any(
        term in title_f
        for _topic, _label, terms in STRONG_SIGNALS for term in terms)
    # 5.6.14: lễ nghi/xử phạt đơn lẻ ở TIÊU ĐỀ là loại thẳng, kể cả
    # tiêu đề chứa "ngoại hối/lãi suất" trong tên đơn vị; hội nghị
    # điều hành thật vẫn qua khi tiêu đề nói chính sách/số liệu và
    # không mang dấu lễ nghi cứng.
    hard_title = any(t in title_f for t in CEREMONIAL_TERMS)
    if hard_title or (not title_strong and any(
            t in excerpt_f for t in CEREMONIAL_TERMS)):
        return {"score": 0, "priority": "reference",
                "primary_topic": "Lễ nghi", "ceremonial": True,
                "penalty_points": 0,
                "reason": "Bài lễ nghi/tri ân, không liên quan dòng tiền."}
    score = 0
    hits = []
    for topic, label, terms in STRONG_SIGNALS:
        in_title = any(t in title_f for t in terms)
        in_excerpt = any(t in excerpt_f for t in terms)
        if not in_title and not in_excerpt:
            continue
        points = (34 if in_title else 0) + (16 if in_excerpt else 0)
        score += points
        hits.append((points, topic, label))
    hit_topics = {topic for _, topic, _ in hits}
    for topic in criteria:
        if topic in hit_topics:
            continue
        terms = GENERIC_TERMS.get(topic, [])
        if any(t in title_f for t in terms):
            score += 10
        elif any(t in excerpt_f for t in terms):
            score += 4
    penalties = [(points, reason) for terms, points, reason
                 in RELEVANCE_PENALTIES
                 if any(t in title_f or t in excerpt_f for t in terms)]
    score -= sum(points for points, _ in penalties)
    if is_data_release(title) and re.search(r"\d", excerpt or ""):
        score += 16
        hits.append((16, "Số liệu vĩ mô",
                     "công bố số liệu gốc kèm số thật"))
    score = max(0, min(100, score))
    priority = ("now" if score >= 55 else
                "watch" if score >= RELEVANCE_MAIN_MIN else "reference")
    hits.sort(reverse=True)
    if priority == "reference" and penalties:
        reason = f"Để tham khảo: {penalties[0][1]}."
    elif hits:
        labels = " + ".join(label for _, _, label in hits[:2])
        reason = (f"Chạm trực tiếp {labels}; đáng đọc để đối chiếu "
                  "cụm liên quan và điều kiện bác bỏ.")
    else:
        reason = ("Chỉ khớp từ khóa chung, chưa thấy tín hiệu "
                  "dòng tiền hệ thống.")
    return {
        "score": score, "priority": priority,
        "primary_topic": hits[0][1] if hits else
        (criteria[0] if criteria else "Thông tin"),
        "ceremonial": False, "reason": reason,
        "penalty_points": sum(points for points, _ in penalties),
    }

# ---------- Cổng sự kiện thật (5.6.5, lỗi máy thật 24/12/2026) ----------
# Trang chỉ mục/menu/tổng hợp (All Regulations, cổng SCOOS/SLOOS,
# Beige Book default...) không phải sự kiện: không có ngày công bố,
# không có thay đổi cụ thể, "sự thật" trích ra chỉ là menu. Trang
# như vậy chỉ được dùng làm cổng tìm văn bản/kỳ cụ thể, không bao
# giờ thành mục trọng yếu, không chấm Đọc ngay. Ngày hiệu lực cũ
# (vd 22/01/2018) không biến trang cũ thành tin mới; luật chỉ giữ
# mức cao khi là văn bản cụ thể có thay đổi mới hoặc mốc tương lai
# (hạn góp ý/hiệu lực sắp tới).
INDEX_PAGE_PATHS = {
    "/supervisionreg/reglisting.htm",
    "/supervisionreg/reghist.htm",
    "/supervisionreg/regabout.htm",
    "/supervisionreg/legalinterpretations/legalinterpretations.htm",
    "/data/scoos.htm",
    "/data/sloos.htm",
    "/monetarypolicy/publications/beige-book-default.htm",
    "/monetarypolicy/beigebook/default.htm",
    "/releases/z1/release-dates.htm",
    "/releases/g19/default.htm",
    "/newsevents/pressreleases.htm",
    "/newsevents/speeches.htm",
    "/newsevents/testimony.htm",
}
INDEX_TITLE_PATTERNS = (
    "all regulations", "regulatory amendments", "about regulations",
    "senior credit officer opinion survey on dealer financing terms",
    "senior loan officer opinion survey on bank lending practices",
)


def is_index_page(url: str, title: str = "") -> bool:
    """Trang chỉ mục/menu/tổng hợp, không phải văn bản/sự kiện cụ thể."""
    path = urllib.parse.urlparse((url or "").strip()).path.lower()
    path = re.sub(r"/+$", "", path) or "/"
    if path in INDEX_PAGE_PATHS or path == "/":
        return True
    if re.search(r"/(index|listing|reglisting|default)\.html?$", path) \
            and not re.search(
                r"/(current|releases/(h41|g17|g19|z1))/", path + "/"):
        # default.htm của kỳ số liệu hiện hành (Z.1/G.19 current)
        # là kỳ cụ thể; default/index còn lại là cổng chỉ mục.
        if "/releases/z1/default" not in path:
            return True
    title_f = fold(title or "")
    title_f = re.sub(r"^the fed ", "", title_f).strip()
    if title_f in INDEX_TITLE_PATTERNS:
        return True
    if any(p == title_f for p in INDEX_TITLE_PATTERNS):
        return True
    return False


def _days_between(earlier: str, later: str):
    try:
        a = datetime.fromisoformat(earlier[:10]).date()
        b = datetime.fromisoformat(later[:10]).date()
    except (ValueError, TypeError):
        return None
    return (b - a).days


def has_future_milestone(law_status: str, effective_date: str,
                         comments_close: str, today: str) -> bool:
    """Mốc tương lai thật: hạn góp ý sắp tới, hoặc hiệu lực sắp tới
    của văn bản dự thảo/sắp hiệu lực. Hiệu lực đã qua không tính."""
    if comments_close and comments_close >= today:
        return True
    return bool(effective_date and effective_date >= today
                and law_status in ("draft", "upcoming"))


def apply_event_gate(score: int, date: str, is_new: bool,
                     law_status: str, effective_date: str,
                     comments_close: str, today: str) -> tuple:
    """Chặn điểm theo sự kiện thật. Trả (điểm, lý_do_hạ_nếu_có).

    - Mốc luật tương lai hoặc mục mới đăng thật: giữ điểm.
    - Không ngày công bố: tối đa Theo dõi (54), không Đọc ngay.
    - Ngày đăng quá 120 ngày, không mốc tương lai: tối đa 19
      (tham khảo, rời danh sách chính) — hiệu lực cũ không cứu.
    - Ngày đăng 22–120 ngày và không phải mới đăng: tối đa 54.
    - Trong 21 ngày: giữ điểm (sự thật gần, kể cả mục nền mới nạp).
    """
    if has_future_milestone(law_status, effective_date,
                             comments_close, today):
        return score, ""
    if not date:
        if score > 54:
            return 54, ("Chưa rõ ngày công bố nên không chấm Đọc ngay; "
                        "chỉ theo dõi tới khi có văn bản/ngày cụ thể.")
        return score, ""
    if is_new:
        return score, ""
    age = _days_between(date, today)
    if age is None:
        return min(score, 54), "Ngày công bố không đọc được, hạ xuống theo dõi."
    if age > 120:
        if score > 19:
            return 19, (f"Văn bản ngày {ddmmyyyy(date)} đã cũ, không có "
                        "thay đổi/mốc tương lai mới nên không phải tin "
                        "trọng yếu hiện tại.")
        return score, ""
    if age > 21 and score > 54:
        return 54, (f"Văn bản ngày {ddmmyyyy(date)} không phải mới đăng "
                    "ở lượt này nên tối đa Theo dõi, không Đọc ngay.")
    return score, ""


def normalize_law_status(law_status: str, effective_date: str,
                         today: str) -> str:
    """Dự thảo mà hiệu lực đã qua là mâu thuẫn (trang chỉ mục cũ):
    hiệu lực cũ thắng, trạng thái là đang thực thi."""
    if law_status == "draft" and effective_date \
            and effective_date < today:
        return "in_force"
    if law_status == "upcoming" and effective_date \
            and effective_date < today:
        return "in_force"
    return law_status


def rank_score_of(art: dict, today: str) -> int:
    """5.6.15 điểm xếp hạng đọc trước (không thay điểm liên quan):
    liên quan + độ tươi + tầng nguồn gốc + mốc luật tương lai +
    mới đăng thật. Kho thật 26/12 có 39/54 mục phẳng 34 nên thứ
    tự Trọng yếu gần như theo ngày; điểm này phân tầng thật mà
    không thổi mục yếu thành Đọc ngay (badge vẫn theo liên quan).
    """
    score = art.get("relevance_score") or 0
    age = _days_between(art.get("date") or "", today)
    if age is not None and age >= 0:
        score += (10 if age <= 3 else 7 if age <= 7
                  else 4 if age <= 21 else 2 if age <= 45 else 0)
    if (art.get("source_tier") or 9) == 1:
        score += 3
    if has_future_milestone(art.get("law_status") or "",
                            art.get("effective_date") or "",
                            art.get("comments_close") or "", today):
        score += 8
    if art.get("is_new_publication"):
        score += 6
    return max(0, min(100, int(score)))


def event_rank_key(art: dict, today: str) -> tuple:
    """Xếp lại theo sự thật mới + ảnh hưởng thật: mới đăng thật và
    mốc luật tương lai lên trước, rồi điểm, rồi ngày đăng."""
    return (
        1 if art.get("is_new_publication") else 0,
        1 if has_future_milestone(
            art.get("law_status") or "",
            art.get("effective_date") or "",
            art.get("comments_close") or "", today) else 0,
        art.get("relevance_score") or 0,
        art.get("date") or "",
    )


# ---------- Cổng chất lượng câu quyết định (5.6.6) ----------
# Lỗi máy thật 22:05 24/12/2026: Sự thật là chú thích PDF
# "Bank of America \222s 3.0 . 1 - GSIB surcharge of percent...",
# Ảnh hưởng suy hiệu lực 01/01/2028 từ "giữ tới 31/12/2027".
# Nguyên nhân: pdf_text không giải mã escape octal, _key_sentences
# chấm footnote (nhiều số + thuật ngữ vốn) cao hơn thân bài,
# _effective_of quét cả đính kèm/chú thích và lấy hạn góp ý làm
# hiệu lực. Sửa: giải mã escape, câu quyết định chỉ từ thân văn
# bản sạch, ngày hiệu lực/góp ý chỉ khi văn bản nói rõ đúng ngày.
_WINANSI = {
    0x80: "€", 0x82: "‚", 0x83: "ƒ", 0x84: "„", 0x85: "…",
    0x86: "†", 0x87: "‡", 0x88: "ˆ", 0x89: "‰", 0x8a: "Š",
    0x8b: "‹", 0x8c: "Œ", 0x8e: "Ž", 0x91: "‘", 0x92: "’",
    0x93: "“", 0x94: "”", 0x95: "•", 0x96: "–", 0x97: "—",
    0x98: "˜", 0x99: "™", 0x9a: "š", 0x9b: "›", 0x9c: "œ",
    0x9e: "ž", 0x9f: "Ÿ",
}


def decode_pdf_escapes(text: str) -> str:
    """Giải mã escape chuỗi PDF: \\222 -> ’, \\( \\) \\\\, \\n\\r\\t."""
    def octal(m):
        code = int(m.group(1), 8)
        return _WINANSI.get(code, chr(code))
    out = re.sub(r"\\([0-7]{1,3})", octal, text or "")
    out = re.sub(r"\\([()\\])", r"\1", out)
    return out.replace("\\n", " ").replace("\\r", " ") \
        .replace("\\t", " ")


_FOOTNOTE_RES = [
    re.compile(p, re.I) for p in (
        r"https?://", r"\bwww\.", r"\bFR\s*Y\b", r"\b12\s*CFR\b",
        r"Federal Register,?\s*Vol\.", r"\bVol\.\s*\d+",
        r"Regulatory Capital Rule:", r"Systemic Risk Report",
        r"\bsee\s+(also\s+)?(12|17|31)\s*(CFR|U\.S\.C)",
        r"\bibid\b", r"\bsupra\b", r"footnote",
    )]
_MENU_RES = [
    re.compile(p, re.I) for p in (
        r"skip to (main )?content", r"here's how you know",
        r"offices of foreign banks",
        r"business finance commercial paper",
        r"new security issues", r"\bG\.20\b",
        # Chân trang Công báo/NHNN không bao giờ là câu quyết định
        # (lỗi kho thật 25/12/2026: "Điện thoại... Email...").
        r"\bemail\s*:", r"\bđiện thoại\s*:", r"\bđịa chỉ\s*:",
        r"ghi rõ nguồn .* khi phát hành lại",
        r"congbao@chinhphu\.vn", r"cổng thông tin điện tử\s*$",
    )]
_DECISION_VERBS = (
    "announces", "announced", "decided", "maintain", "maintained",
    "lower", "lowered", "raise", "raised", "adopt", "adopted",
    "propose", "proposed", "approve", "approved", "release",
    "released", "issue", "issued", "will", "is", "are", "was",
    "were", "increased", "decreased", "rose", "fell", "remains",
    "remained", "declined", "grew", "requires", "required",
    "takes effect", "effective", "thông báo", "công bố",
    "ban hành", "quyết định", "giữ nguyên", "tăng", "giảm",
    "hiệu lực", "đề xuất", "phê duyệt", "điều chỉnh", "duy trì",
    "tiếp tục", "đạt", "ghi nhận", "chuyển biến", "ước tính",
    "dự báo", "chấp thuận", "thành lập", "áp dụng", "thực hiện",
)


def clean_raw_text(text: str) -> str:
    # 5.6.10: RSS mã hóa hai lớp (&amp;nbsp;) còn nguyên trong kho;
    # giải mã entity hai vòng trước khi chấm câu sạch.
    out = html.unescape(html.unescape(text or ""))
    out = decode_pdf_escapes(out).lstrip("\ufeff")
    out = re.sub(r"Skip to main content.*?Here's how you know\s*",
                 "", out, flags=re.I)
    return re.sub(r"\s+", " ", out).strip()


def clean_decisive_sentence(raw: str) -> str:
    """Câu sạch để làm Sự thật, hoặc '' nếu footnote/menu/garbled."""
    text = clean_raw_text(raw)
    if len(text) < 25 or len(text) > 460:
        return ""
    if re.search(r"\\[0-9]{2,3}|\\[()\\]", text):
        return ""
    if any(r.search(text) for r in _FOOTNOTE_RES):
        return ""
    if any(r.search(text) for r in _MENU_RES):
        return ""
    if re.search(r"\d+\.\d+\s+\.\s*\d+\b", text):
        return ""
    if re.search(r"\bof percent\b", text, re.I):
        return ""
    if re.search(r"\bpercent\s+and\s+is\s+due\b", text, re.I):
        return ""
    if re.search(r"\bcalculation\s+\d+\s+[A-Z]", text):
        return ""
    if text.count("(") != text.count(")"):
        return ""
    if text.count("[") != text.count("]"):
        return ""
    letters = len(re.findall(r"[A-Za-zÀ-ỹ]", text))
    if letters / max(1, len(text)) < 0.55:
        return ""
    words = text.split()
    if len(words) < 5:
        return ""
    lower = text.lower()
    has_verb = any(v in lower for v in _DECISION_VERBS)
    cap = sum(1 for w in words if re.match(r"^[A-Z][a-z]+$", w))
    if not has_verb and len(words) >= 8:
        return ""
    if not has_verb and cap / len(words) > 0.45:
        return ""
    if text[0].islower():
        return ""
    return text


def split_sentences(text: str) -> list:
    return [s.strip() for s in re.split(
        r"(?<=[.!?])\s+(?=[A-ZÀ-Ỹ“\"])", clean_raw_text(text))
        if s.strip()]


def _sentence_score(s: str, position: int = 0) -> float:
    lower = s.lower()
    score = 0.0
    for v in ("announces", "decided", "maintained", "adopted",
              "proposed", "approved", "takes effect",
              "will be maintained", "thông báo", "ban hành",
              "quyết định", "hiệu lực", "tăng", "giảm", "chốt phiên",
              "đạt", "giữ nguyên", "duy trì", "điều chỉnh"):
        if v in lower:
            score += 3
    if re.search(r"\d", s):
        score += 2
    for t in ("capital", "liquidity", "federal funds", "inflation",
              "reserve", "vốn", "thanh khoản", "lãi suất", "gdp",
              "cpi", "tăng trưởng", "lạm phát", "tín dụng", "tỷ giá",
              "xuất khẩu", "nhập khẩu", "sản xuất công nghiệp",
              "tỷ đồng", "nghìn tỷ", "%"):
        if t in lower:
            score += 1
    if 60 <= len(s) <= 320:
        score += 1
    # Thân bài đầu văn bản là nơi quyết định được nêu; chú thích
    # cuối văn bản/đính kèm không được thắng chỉ vì nhiều số.
    score += max(0.0, 2.0 - position * 0.15)
    return score


def decisive_sentences_of(text: str, limit: int = 5) -> list:
    scored = []
    for i, s in enumerate(split_sentences(text)):
        clean = clean_decisive_sentence(s)
        if clean:
            scored.append((_sentence_score(clean, i), i, clean))
    scored.sort(key=lambda x: (-x[0], x[1]))
    return [s for _, _, s in scored[:limit]]


def clean_original_text(text: str) -> str:
    joined = " ".join(
        c for c in (clean_decisive_sentence(s)
                    for s in split_sentences(text)) if c)
    return joined if len(joined) >= 60 else ""


_MONTH_NUM = {
    "january": "01", "february": "02", "march": "03",
    "april": "04", "may": "05", "june": "06", "july": "07",
    "august": "08", "september": "09", "october": "10",
    "november": "11", "december": "12",
}


def evidenced_milestones(text: str) -> tuple:
    """(hiệu lực, hạn góp ý) chỉ khi thân văn bản nói rõ đúng
    ngày. 'Giữ tới 31/12/2027' không suy thành hiệu lực
    01/01/2028; hạn góp ý không bao giờ là ngày hiệu lực."""
    hay = clean_raw_text(text)
    effective = ""
    m = re.search(
        r"(?:effective(?:\s+date)?(?:\s+is)?\s+on|takes?\s+effect\s+on"
        r"|becomes?\s+effective\s+on|effective\s+from)\s+"
        r"([A-Z][a-z]+)\s+(\d{1,2}),\s*(\d{4})", hay, re.I)
    if m and m.group(1).lower() in _MONTH_NUM:
        effective = (f"{m.group(3)}-{_MONTH_NUM[m.group(1).lower()]}"
                     f"-{int(m.group(2)):02d}")
    else:
        m = re.search(
            r"(?:có\s+hiệu\s+lực|hiệu\s+lực)\s+(?:kể\s+)?từ\s+"
            r"(?:ngày\s+)?(\d{1,2})/(\d{1,2})/(\d{4})", hay, re.I)
        if m:
            effective = (f"{m.group(3)}-{int(m.group(2)):02d}"
                         f"-{int(m.group(1)):02d}")
    comments = ""
    m = re.search(
        r"comments?\s+(?:are\s+)?due\s+(?:by\s+|on\s+)?"
        r"([A-Z][a-z]+)\s+(\d{1,2}),\s*(\d{4})", hay, re.I)
    if m and m.group(1).lower() in _MONTH_NUM:
        comments = (f"{m.group(3)}-{_MONTH_NUM[m.group(1).lower()]}"
                    f"-{int(m.group(2)):02d}")
    else:
        m = re.search(
            r"(?:hạn\s+góp\s+ý|góp\s+ý\s+(?:tới|đến))\s+"
            r"(?:ngày\s+)?(\d{1,2})/(\d{1,2})/(\d{4})", hay, re.I)
        if m:
            comments = (f"{m.group(3)}-{int(m.group(2)):02d}"
                        f"-{int(m.group(1)):02d}")
    return effective, comments


def article_clean_fact(art: dict) -> str:
    """Câu quyết định sạch của mục kho cũ/mới; '' = chưa đọc sạch."""
    deep = ((art.get("fed_direct") or art.get("fed_mail") or {})
            .get("deep") or {})
    chosen = ""
    for cand in list(deep.get("decisive_sentences") or []) + [
            deep.get("fact") or "", art.get("excerpt") or ""]:
        clean = clean_decisive_sentence(cand)
        if clean:
            chosen = clean
            break
    body = decisive_sentences_of(
        art.get("original_excerpt") or deep.get("original_excerpt")
        or "", limit=1)
    # 5.6.10: câu thân bài có số liệu/quyết định rõ hơn hẳn câu
    # excerpt yếu (vd tỷ giá USD/CNY 6,68139) thì thắng.
    if body and (not chosen
                 or _sentence_score(body[0]) >= _sentence_score(chosen) + 3):
        return body[0]
    return chosen


SCAN_MAX_FETCH = int(os.environ.get("NARRATIVE_SCAN_MAX", "40"))
SCAN_MAX_ATTACH = 20
SCAN_SEEN_CAP = 800


def fold(text: str) -> str:
    """Bỏ dấu tiếng Việt để khớp tiêu chí với slug/tiêu đề."""
    text = unicodedata.normalize("NFD", text.lower())
    text = "".join(c for c in text if unicodedata.category(c) != "Mn")
    text = text.replace("đ", "d")
    # Dấu gạch dài/ngoặc không được phá cụm từ khóa nhiều chữ.
    return re.sub(r"[^a-z0-9/]+", " ", text)


def friendly_fetch_error(exc: Exception) -> str:
    """Lỗi nguồn ghi tiếng người (5.6.12): kho không còn chứa
    "<urlopen error timed out>" thô hiện đỏ trên app."""
    if isinstance(exc, SbvFetchError):
        return str(exc)
    if isinstance(exc, urllib.error.HTTPError):
        return f"nguồn trả lỗi HTTP {exc.code}"
    reason = str(getattr(exc, "reason", exc)).lower()
    if "timed out" in reason or "timeout" in reason:
        return "quá thời gian chờ khi tải danh mục"
    if "name or service not known" in reason or "getaddrinfo" in reason:
        return "không phân giải được địa chỉ nguồn"
    if "chặn máy quét" in reason or "request rejected" in reason:
        return "trang nguồn chặn máy quét bằng thử thách chống bot"
    if "không đọc được danh mục" in reason:
        return "trang nguồn tải được nhưng không đọc được danh mục"
    if "connection" in reason or "eof" in reason or "ssl" in reason:
        return "kết nối tới nguồn bị ngắt"
    return "không tải được lượt này"


def fetch_text(url: str, timeout: int = 25, headers=None) -> str:
    req = urllib.request.Request(url, headers=headers or UA)
    with urllib.request.urlopen(req, timeout=timeout) as res:
        return res.read(2_000_000).decode("utf-8", "ignore")


def article_links(raw: str) -> dict:
    """url -> tiêu đề từ trang danh mục (link bài <slug>-<id>.html)."""
    found = {}
    for url, title in re.findall(
            r'href="(https://tapchinganhang\.gov\.vn/[^"]+-\d{3,}\.html)"'
            r'(?:\s+title=[\'"]([^\'"]*)[\'"])?', raw):
        title = html.unescape(title or "").strip()
        if url not in found or len(title) > len(found[url]):
            found[url] = title
    return found


def article_meta(url: str, listing_title: str) -> dict:
    raw = fetch_text(url)
    published = ""
    m = re.search(
        r'article:published_time"\s+content="([^"]+)"', raw)
    if m:
        published = m.group(1)[:10]
    title = title_of(raw) or listing_title
    excerpt = ""
    m = re.search(
        r'(?:property="og:description"|name="description")'
        r'\s+content="([^"]*)"', raw)
    if m:
        excerpt = normalize(m.group(1))[:280]
    if not excerpt:
        excerpt = normalize(raw)[:280]
    # 5.6.4 khuôn đọc thực chiến: giữ trích đoạn thân bài đủ dài
    # để đọc thật trong app, không chỉ meta description 280 ký tự.
    paragraphs = [normalize(x) for x in re.findall(
        r"(?is)<p(?:\s[^>]*)?>(.*?)</p>", raw)]
    body = " ".join(x for x in paragraphs if len(x) > 60)
    original_excerpt = (body or excerpt)[:2400]
    slug = url.rsplit("/", 1)[-1]
    haystack = fold(slug.replace("-", " ") + " " + title)
    criteria = [name for name, keys in SCAN_CRITERIA.items()
                if any(k in haystack for k in keys)]
    relevance = assess_relevance(title, excerpt, criteria)
    if relevance["ceremonial"]:
        criteria = []
    else:
        excerpt_f = fold(excerpt)
        for topic, _label, terms in STRONG_SIGNALS:
            if topic not in criteria and any(
                    t in excerpt_f for t in terms):
                criteria.append(topic)
        relevance = assess_relevance(title, excerpt, criteria)
    return {
        "url": url, "title": title, "date": published,
        "criteria": criteria, "excerpt": excerpt,
        "original_excerpt": original_excerpt, "original_lang": "vi",
        "cluster_id": cluster_for(criteria, haystack),
        "relevance_score": relevance["score"],
        "relevance_priority": relevance["priority"],
        "relevance_reason": relevance["reason"],
        "primary_topic": relevance["primary_topic"],
        "ceremonial": relevance["ceremonial"],
    }


def cluster_for(criteria: list, haystack: str) -> str:
    """Gắn bài vào cụm hạt giống theo tiêu chí; không khớp cụm nào
    thì để trống — bài vẫn hiện trong khối scan, không bịa cụm mới
    kèm verdict khi chưa ai đọc sâu."""
    if "Trung tâm tài chính quốc tế" in criteria:
        return "ifc"
    if "Tài sản số" in criteria:
        return "digital-assets"
    if "can can tai chinh" in haystack or "mo cua von" in haystack \
            or "tu do hoa" in haystack:
        return "capital-account"
    if any(c in criteria for c in
           ("Tín dụng", "Kỳ vọng lãi suất", "Tỷ giá")):
        return "credit-rates-fx"
    if any(c in criteria for c in ("Plumbing", "Thanh khoản")):
        return "global-plumbing"
    return ""


def vn_stamp(iso: str) -> str:
    try:
        dt = datetime.fromisoformat(iso.replace("Z", "+00:00"))
    except ValueError:
        return iso
    return (dt + timedelta(hours=7)).strftime("%H:%M %d/%m/%Y")


def ddmmyyyy(iso_date: str) -> str:
    parts = iso_date.split("-")
    if len(parts) == 3:
        return f"{parts[2]}/{parts[1]}/{parts[0]}"
    return iso_date


SCAN_RECENT_CAP = 90
VIETNAM_SOURCE_IDS = (
    "sbv", "congbao", "nso", "baochinhphu", "thoibaonganhang",
    "tapchinganhang",
)
VIETNAM_SOURCE_NAMES = {
    "sbv": "NHNN · tin điều hành/văn bản",
    "congbao": "Công báo Chính phủ · văn bản luật",
    "nso": "Cục Thống kê · số liệu",
    "baochinhphu": "Báo Chính phủ",
    "thoibaonganhang": "Thời báo Ngân hàng",
    "tapchinganhang": "Tạp chí Ngân hàng",
}


def _merge_spread(host: dict, other: dict) -> dict:
    """5.6.13: gộp nút lan truy phả khi mục cũ được giữ lại qua
    lượt quét mới — bản mới ghi spread_nodes đủ ngày/link không bị
    bản cũ (chỉ tên nguồn/tiêu đề đổi) nuốt mất, và ngược lại."""
    out = dict(host)
    nodes = list(out.get("spread_nodes") or [])
    seen = {n.get("url") for n in nodes if isinstance(n, dict)}
    for node in other.get("spread_nodes") or []:
        if isinstance(node, dict) and node.get("url") \
                and node["url"] not in seen and len(nodes) < 12:
            nodes.append(node)
            seen.add(node["url"])
    out["spread_nodes"] = nodes
    sources = list(out.get("spread_sources") or [])
    for name in other.get("spread_sources") or []:
        if name and name not in sources:
            sources.append(name)
    out["spread_sources"] = sources
    titles = list(out.get("spread_titles") or [])
    for title in other.get("spread_titles") or []:
        if title and title not in titles:
            titles.append(title)
    out["spread_titles"] = titles
    out["dup_count"] = max(out.get("dup_count") or 0,
                           other.get("dup_count") or 0, len(nodes))
    return out


def merge_scan_recent(existing: list, fresh: list,
                      cap: int = SCAN_RECENT_CAP) -> list:
    """Gộp báo cáo bài đạt tiêu chí gần nhất.

    5.6.7: giữ quota tối đa 4 mục/nguồn Việt Nam trước khi lấp
    phần còn lại theo thứ tự mới/trọng yếu. Trước đây một danh
    sách toàn cầu trần 45/60 làm NHNN (không ngày, điểm 34) bị cắt
    sạch dù đã khớp, còn Công báo/Cục Thống kê chìm dưới mục Mỹ.
    Quota chỉ giữ chỗ trong kho, không nâng điểm hay gọi là mới.
    """
    existing_by_url = {
        a.get("url"): a for a in (existing or [])
        if isinstance(a, dict) and a.get("url")}
    # 5.6.22 chuẩn hóa theo link gốc trước quota: bài sbv.gov.vn
    # kho cũ thiếu source_id vẫn giữ chỗ quota NHNN.
    combined = [normalize_sbv_article(a)
                for a in list(fresh) + list(existing or [])
                if isinstance(a, dict) and a.get("url")]
    reserved = []
    reserved_urls = set()
    for source_id in VIETNAM_SOURCE_IDS:
        for art in combined:
            if art.get("source_id") != source_id:
                continue
            if art["url"] in reserved_urls:
                continue
            reserved.append(art)
            reserved_urls.add(art["url"])
            if sum(1 for x in reserved
                   if x.get("source_id") == source_id) >= 4:
                break
    ordered = reserved + [a for a in combined
                          if a["url"] not in reserved_urls]
    out = []
    seen_urls = set()
    for art in ordered:
        if not isinstance(art, dict):
            continue
        url = art.get("url") or ""
        if not url or url in seen_urls:
            continue
        seen_urls.add(url)
        # Trùng URL: giữ bản phát hiện đầu tiên (giờ phát hiện gốc),
        # trừ khi bản mới là Fed trực tiếp đã luận giải câu từ còn
        # bản cũ chỉ là RSS nông — bản giàu bằng chứng hơn thắng.
        old = existing_by_url.get(url)
        if old is not None and article_clean_fact(art) \
                and not article_clean_fact(old):
            out.append(_merge_spread(art, old))
        elif old is not None and art.get("fed_direct") \
                and not (old.get("fed_direct") or old.get("fed_mail")):
            out.append(_merge_spread(art, old))
        elif old is not None and art is not old:
            out.append(_merge_spread(old, art))
        else:
            out.append(old if old is not None else art)
        if len(out) >= cap:
            break
    # 5.6.14: gộp trùng cả giữa kho cũ và lượt mới (FOMC RSS +
    # Fed trực tiếp từng hiện hai thẻ cùng URL www/không www).
    return dedupe_spread(out)[:cap]


def select_recent_fresh(multi_matched: list, fresh_report: list,
                        cap: int = 72) -> list:
    """Chọn mục lượt này đưa vào kho mà không để một nước nuốt hết.

    Thứ tự: mới thật -> quota 4/nguồn Việt Nam -> tối thiểu theo
    ba trục -> phần còn lại theo xếp hạng sự kiện đã có trong
    multi_matched. Không đổi điểm, không biến mục nền thành mới.
    """
    pool = []
    seen = set()
    for art in list(fresh_report or []) + list(multi_matched or []):
        url = art.get("url") if isinstance(art, dict) else ""
        if not url or url in seen:
            continue
        seen.add(url)
        pool.append(art)
    out = []
    chosen = set()

    def take(art):
        if art["url"] not in chosen and len(out) < cap:
            chosen.add(art["url"])
            out.append(art)

    for art in pool:
        if art.get("is_new_publication"):
            take(art)
    for source_id in VIETNAM_SOURCE_IDS:
        count = 0
        for art in pool:
            if art.get("source_id") == source_id and count < 4:
                take(art)
                count += 1
    for axis in ("data", "policy", "expectation"):
        count = sum(1 for a in out if a.get("axis") == axis)
        for art in pool:
            if count >= 10:
                break
            if art.get("axis") == axis and art["url"] not in chosen:
                take(art)
                count += 1
    for art in pool:
        take(art)
    return out


def annotate_source_retention(statuses: list,
                              recent_articles: list) -> list:
    """Ghi số mục thật còn trong kho theo nguồn + trục để app nói
    rõ khớp lượt này khác còn hiện trong kho ở đâu."""
    for status in statuses:
        retained = [a for a in recent_articles
                    if a.get("source_id") == status.get("id")
                    and (a.get("relevance_score") or 0)
                    >= RELEVANCE_MAIN_MIN
                    and article_clean_fact(a)]
        status["retained_in_store"] = len(retained)
        status["retained_axis_counts"] = {
            axis: sum(1 for a in retained if a.get("axis") == axis)
            for axis in ("data", "policy", "expectation")}
    return statuses


def classify_scan_articles(fetched: list, baseline_active: bool,
                           prev_latest_date: str,
                           today: str = "") -> list:
    """Phân loại bài vừa tải: bài mới thật (badge/thông báo) là
    bài ngoài lượt nền, đăng mới hơn bài mới nhất trước đó —
    5.6.15 gồm cả bài thứ hai đăng CÙNG NGÀY với bài mới nhất
    trước đó nếu còn tươi trong 3 ngày (trước đây bài cùng ngày
    bị im lặng, sót badge). Bài cũ chưa thấy, bài không rõ ngày
    và mọi bài trong lượt nền là ghi nhận bổ sung im lặng."""
    out = []
    for art in fetched:
        date = art.get("date") or ""
        age = _days_between(date, today) if today else None
        is_new = bool(
            not baseline_active and date
            and (not prev_latest_date or date > prev_latest_date
                 or (date == prev_latest_date
                     and age is not None and 0 <= age <= 3)))
        out.append({**art, "is_new_publication": is_new,
                    "silent_backfill": not is_new})
    return out


# ---------- Quét đa nguồn ba trục (5.5.9) ----------
# Ba trục quyết định: số liệu (điều đã xảy ra) · chính sách/luật
# (luật chơi + dòng tiền bắt buộc sắp tới) · kỳ vọng/tâm lý (thị
# trường đã tin/định giá gì, bất ngờ nằm ở đâu). Chỉ quét nguồn gốc
# tải trực tiếp bền đã kiểm chứng thật 24/12/2026 (RSS/API/HTML danh
# mục chính thức). Nguồn chặn bot/không feed bền ghi CHƯA QUÉT trong
# app (UNSCANNED_SOURCES), không giả đủ. Lọc trùng/xào nấu bằng vân
# tay tiêu đề: bản tầng thấp trùng bản gốc chỉ ghi vào spread_sources
# (ai lan), không thành mục riêng. Baseline theo từng nguồn: lượt
# đầu của nguồn mới ghi nhận nền im lặng, không badge hàng loạt.
MULTI_SOURCES = [
    {"id": "fed-press", "name": "Fed · thông cáo", "tier": 1,
     "axis": "policy", "kind": "rss", "agency": "Federal Reserve",
     "url": "https://www.federalreserve.gov/feeds/press_all.xml"},
    {"id": "fed-speeches", "name": "Fed · phát biểu", "tier": 1,
     "axis": "expectation", "kind": "rss", "agency": "Federal Reserve",
     "url": "https://www.federalreserve.gov/feeds/speeches.xml"},
    {"id": "nyfed-news", "name": "NY Fed · tin/số liệu", "tier": 1,
     "axis": "data", "kind": "nyfed", "agency": "Federal Reserve Bank of New York",
     "url": "https://www.newyorkfed.org/newsevents/news"},
    {"id": "bea", "name": "BEA · GDP/PCE", "tier": 1,
     "axis": "data", "kind": "rss", "agency": "Bureau of Economic Analysis",
     "url": "https://apps.bea.gov/rss/rss.xml"},
    {"id": "sec-press", "name": "SEC · thông cáo", "tier": 1,
     "axis": "policy", "kind": "rss",
     "agency": "Securities and Exchange Commission",
     "url": "https://www.sec.gov/news/pressreleases.rss"},
    {"id": "sec-speeches", "name": "SEC · phát biểu", "tier": 1,
     "axis": "expectation", "kind": "rss",
     "agency": "Securities and Exchange Commission",
     "url": "https://www.sec.gov/news/speeches-statements.rss"},
    {"id": "federal-register", "name": "Federal Register · luật Fed/SEC/Treasury",
     "tier": 1, "axis": "policy", "kind": "fr",
     "agency": "Federal Register",
     "url": "https://www.federalregister.gov/api/v1/documents.json"
            "?per_page=40&order=newest"
            "&conditions%5Btype%5D%5B%5D=RULE"
            "&conditions%5Btype%5D%5B%5D=PRORULE"
            "&conditions%5Bagencies%5D%5B%5D=federal-reserve-system"
            "&conditions%5Bagencies%5D%5B%5D=securities-and-exchange-commission"
            "&conditions%5Bagencies%5D%5B%5D=treasury-department"},
    {"id": "bis-press", "name": "BIS · thông cáo", "tier": 1,
     "axis": "policy", "kind": "rss", "agency": "Bank for International Settlements",
     "url": "https://www.bis.org/doclist/all_pressrels.rss"},
    {"id": "treasury-press", "name": "Treasury · thông cáo Kho bạc Mỹ",
     "tier": 1, "axis": "policy", "kind": "treasury",
     "agency": "U.S. Department of the Treasury",
     "url": "https://home.treasury.gov/news/press-releases"},
    {"id": "ofr-briefs", "name": "OFR · rủi ro tài chính Mỹ",
     "tier": 1, "axis": "expectation", "kind": "rss",
     "agency": "Office of Financial Research",
     "url": "https://www.financialresearch.gov/briefs/feed.rss"},
    {"id": "cftc-press", "name": "CFTC · phái sinh/hàng hóa",
     "tier": 1, "axis": "policy", "kind": "cftc",
     "agency": "Commodity Futures Trading Commission",
     "url": "https://www.cftc.gov/PressRoom/PressReleases"},
    {"id": "bis-speeches", "name": "BIS · phát biểu lãnh đạo", "tier": 1,
     "axis": "expectation", "kind": "rss",
     "agency": "Bank for International Settlements",
     "url": "https://www.bis.org/doclist/mgmtspeeches.rss"},
    {"id": "sbv", "name": "NHNN · tin điều hành/văn bản", "tier": 1,
     "axis": "policy", "kind": "sbv", "agency": "Ngân hàng Nhà nước",
     "url": "https://sbv.gov.vn/vi/tin-tuc-su-kien"},
    {"id": "congbao", "name": "Công báo Chính phủ · văn bản luật", "tier": 1,
     "axis": "policy", "kind": "congbao", "agency": "Công báo Chính phủ",
     "url": "https://congbao.chinhphu.vn/"},
    {"id": "nso", "name": "Cục Thống kê · số liệu", "tier": 1,
     "axis": "data", "kind": "rss", "agency": "Cục Thống kê",
     "url": "https://www.nso.gov.vn/feed/"},
    {"id": "baochinhphu", "name": "Báo Chính phủ", "tier": 2,
     "axis": "policy", "kind": "rss", "agency": "Báo Chính phủ",
     "url": "https://baochinhphu.vn/rss"},
    {"id": "thoibaonganhang", "name": "Thời báo Ngân hàng", "tier": 2,
     "axis": "expectation", "kind": "rss", "agency": "Thời báo Ngân hàng",
     "url": "https://thoibaonganhang.vn/rss_feed/"},
]
# Nguồn quan trọng nhưng chưa quét trực tiếp bền (kiểm chứng
# 24/12/2026): app hiện rõ danh sách này kèm lý do + link mở tay,
# không tính vào số nguồn đang quét.
UNSCANNED_SOURCES = [
    {"name": "BLS (CPI/lao động Mỹ)", "url": "https://www.bls.gov/",
     "reason": "RSS/trang tin trả 403 cho máy quét; số BLS vẫn vào app qua snapshot FRED 113 mục."},
    {"name": "Congress.gov (dự luật Mỹ)", "url": "https://www.congress.gov/",
     "reason": "API cần khóa riêng/trả 403; luật Mỹ đã ban hành theo qua Federal Register."},
    {"name": "FDIC (bảo hiểm tiền gửi Mỹ)", "url": "https://www.fdic.gov/",
     "reason": "Trang thông cáo trả 403 cho máy quét (kiểm lại 26/12/2026); quy định ngân hàng theo qua Fed/Federal Register."},
    {"name": "Census (bán lẻ/nhà ở Mỹ)", "url": "https://www.census.gov/",
     "reason": "Không feed danh mục bền, trang rất nặng (kiểm lại 26/12/2026); số bán lẻ/nhà ở vào app qua snapshot FRED 113 mục."},
    {"name": "Quốc hội Việt Nam", "url": "https://quochoi.vn/",
     "reason": "Trang chặn bot (thử thách cookie); luật đã ban hành theo qua Công báo Chính phủ."},
    {"name": "Bộ Tài chính", "url": "https://www.mof.gov.vn/",
     "reason": "Trang dựng bằng JavaScript, không danh mục tải trực tiếp bền; văn bản qua Công báo/Báo Chính phủ."},
    {"name": "Ủy ban Chứng khoán", "url": "https://ssc.gov.vn/",
     "reason": "Cổng ADF/JavaScript, không feed bền; quy định chứng khoán qua Công báo/Báo Chính phủ."},
    {"name": "HOSE / HNX", "url": "https://www.hsx.vn/",
     "reason": "Trang JavaScript/HNX đóng kết nối máy quét; chưa có số thị trường Việt Nam trực tiếp trong app."},
]

LAW_FINANCE_TERMS = [
    "ngan hang", "tin dung", "lai suat", "ty gia", "ngoai hoi",
    "chung khoan", "trai phieu", "thue", "ngan sach", "no cong",
    "tai chinh", "tien te", "thanh toan", "bao hiem tien gui",
    "quy dau tu", "niem yet", "phai sinh", "tai san ma hoa",
    "tai san so", "trung tam tai chinh", "dau tu cong",
    "capital", "liquidity", "reserve", "margin", "disclosure",
    "market structure", "stablecoin", "crypto", "bank",
    "securities", "treasury", "interest rate", "payment",
]


def parse_pub_date(raw: str) -> str:
    """Mọi dạng ngày feed -> yyyy-mm-dd; không rõ thì ''."""
    text = (raw or "").strip()
    if not text:
        return ""
    m = re.search(r"(\d{4})-(\d{2})-(\d{2})", text)
    if m:
        return f"{m.group(1)}-{m.group(2)}-{m.group(3)}"
    m = re.search(r"(\d{1,2})/(\d{1,2})/(\d{4})", text)
    if m:
        a, b, y = int(m.group(1)), int(m.group(2)), m.group(3)
        # BaoChinhPhu ghi MM/DD/YYYY; ngày VN ghi DD/MM/YYYY.
        # a>12 chắc chắn là ngày; còn lại theo ngữ cảnh có giờ AM/PM.
        if a > 12:
            return f"{y}-{b:02d}-{a:02d}"
        if re.search(r"\b(AM|PM)\b", text):
            return f"{y}-{a:02d}-{b:02d}"
        return f"{y}-{b:02d}-{a:02d}"
    months = {m: i + 1 for i, m in enumerate(
        ["jan", "feb", "mar", "apr", "may", "jun",
         "jul", "aug", "sep", "oct", "nov", "dec"])}
    m = re.search(r"(\d{1,2})\s+([A-Za-z]{3})[a-z]*\s+(\d{4})", text)
    if m and m.group(2).lower() in months:
        return (f"{m.group(3)}-{months[m.group(2).lower()]:02d}"
                f"-{int(m.group(1)):02d}")
    m = re.search(r"([A-Za-z]{3})[a-z]*\s+(\d{1,2}),\s*(\d{4})", text)
    if m and m.group(1).lower() in months:
        return (f"{m.group(3)}-{months[m.group(1).lower()]:02d}"
                f"-{int(m.group(2)):02d}")
    return ""


def _xml_field(block: str, tags: tuple) -> str:
    for tag in tags:
        m = re.search(
            rf"<{tag}(?:\s[^>]*)?>(?:<!\[CDATA\[)?(.*?)(?:\]\]>)?</{tag}>",
            block, re.S | re.I)
        if m and m.group(1).strip():
            return normalize(m.group(1))
    return ""


def parse_rss_items(raw: str) -> list:
    """RSS 2.0 + RDF (BIS): title/link/date/description mỗi item."""
    items = []
    for block in re.findall(r"<item(?:\s[^>]*)?>(.*?)</item>",
                            raw, re.S | re.I):
        title = _xml_field(block, ("title",))
        link = _xml_field(block, ("link",))
        if not title or not link:
            continue
        items.append({
            "title": title, "url": link,
            "date": parse_pub_date(_xml_field(
                block, ("pubDate", "dc:date", "date", "published"))),
            "excerpt": _xml_field(
                block, ("description", "summary"))[:280],
            "original_excerpt": _xml_field(
                block, ("description", "summary", "content:encoded"))[:2400],
        })
    return items


def _anchors(raw: str) -> list:
    out = []
    for href, text in re.findall(
            r'<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>',
            raw, re.S | re.I):
        title = normalize(text)
        if title:
            out.append((html.unescape(href), title))
    return out


def _sbv_canonical_url(href: str) -> str:
    """Link bài NHNN chuẩn: tuyệt đối sbv.gov.vn, bỏ redirect/
    tracking để cùng một bài gốc không thành hai mục/Truy phả."""
    url = html.unescape(href or "").strip()
    if url.startswith("/"):
        url = "https://sbv.gov.vn" + url
    url = url.replace("https://www.sbv.gov.vn/",
                      "https://sbv.gov.vn/")
    return url.split("?")[0].split("#")[0]


def parse_sbv_items(raw: str) -> list:
    """Danh mục NHNN gốc (5.6.21): ngày đăng + tiêu đề + đoạn mở
    đầu trong cùng khối. Parser chịu được khối thiếu đoạn mở đầu,
    link tương đối, tiêu đề nằm ở thuộc tính title, ngày nằm
    trước link trong cùng khối; link chuẩn hóa bỏ redirect, ngày
    tương lai vô lý bị bỏ ngày (không bịa). Chỉ nhận bài /vi/w/
    của sbv.gov.vn, tối đa 30 mục mới nhất theo ngày."""
    by_url = {}

    def add(href, title, date_raw, excerpt):
        url = _sbv_canonical_url(href)
        title = normalize(title or "")
        if "/vi/w/" not in url or len(title) < 25:
            return
        date = parse_pub_date(date_raw or "")
        if date:
            today_vn = (datetime.now(timezone.utc)
                        + timedelta(hours=7)).date().isoformat()
            if date > today_vn:
                date = ""
        excerpt = normalize(excerpt or "")
        old = by_url.get(url)
        if old is None:
            by_url[url] = {
                "title": title, "url": url, "date": date,
                "excerpt": excerpt[:280],
                "original_excerpt": excerpt[:2400],
                "original_lang": "vi", "origin": "original",
            }
        else:
            if not old["date"] and date:
                old["date"] = date
            if len(excerpt) > len(old["excerpt"]):
                old["excerpt"] = excerpt[:280]
                old["original_excerpt"] = excerpt[:2400]

    # Khối chuẩn: ngày metadata -> link -> đoạn mở đầu (tùy chọn).
    pattern = re.compile(
        r'metadata-publish-date.*?(\d{1,2}/\d{1,2}/\d{4})'
        r'.*?<a[^>]+href=["\']([^"\']*?/vi/w/[^"\']+)["\'][^>]*>'
        r'(.*?)</a>(?:\s*<span[^>]*class=["\'][^"\']*'
        r'top-news-detail[^"\']*["\'][^>]*>(.*?)</span>)?',
        re.S | re.I)
    for date_raw, href, title_html, excerpt_html in \
            pattern.findall(raw):
        add(href, title_html, date_raw, excerpt_html or "")
    # Bổ sung mục còn sót: mọi anchor /vi/w/, ngày/đoạn mở đầu
    # tìm trong cửa sổ quanh link của chính khối đó.
    anchor_re = re.compile(
        r'<a([^>]+href=["\']([^"\']*?/vi/w/[^"\']+)["\'][^>]*)>'
        r'(.*?)</a>', re.S | re.I)
    for attrs, href, title_html in anchor_re.findall(raw):
        title = normalize(title_html)
        if len(title) < 25:
            m = re.search(r'title=["\']([^"\']+)["\']', attrs, re.I)
            title = normalize(m.group(1)) if m else title
        if len(title) < 25:
            continue
        pos = raw.find(href)
        before = raw[max(0, pos - 900):pos] if pos >= 0 else ""
        # Ngày chỉ lấy trong chính khối: sau link bài trước đó,
        # không mượn ngày của bài kề trước.
        cut = before.rfind("</a>")
        if cut >= 0:
            before = before[cut:]
        after = raw[pos:pos + 1600] if pos >= 0 else ""
        date_m = None
        for m in re.finditer(
                r'metadata-publish-date.*?(\d{1,2}/\d{1,2}/\d{4})',
                before, re.S | re.I):
            date_m = m
        excerpt_m = re.search(
            r'top-news-detail[^>]*>(.*?)</span>', after, re.S | re.I)
        add(href, title,
            date_m.group(1) if date_m else "",
            excerpt_m.group(1) if excerpt_m else "")
    items = sorted(by_url.values(),
                   key=lambda i: i["date"] or "", reverse=True)
    return items[:30]


def _vn_date_to_iso(raw: str) -> str:
    m = re.search(r"(\d{1,2})/(\d{1,2})/(\d{4})", raw or "")
    if not m:
        return ""
    return f"{m.group(3)}-{int(m.group(2)):02d}-{int(m.group(1)):02d}"


def parse_congbao_detail(raw: str, title: str) -> dict:
    """Thuộc tính cấu trúc trên trang Công báo: cơ quan, ngày ban
    hành, trích yếu, ngày hiệu lực, số Công báo. Thân văn bản nằm
    trong PDF/DOCX; thuộc tính này là bằng chứng gốc để hiện mục,
    không lấy địa chỉ/email chân trang làm sự thật."""
    text = normalize(raw)
    # Trang có menu "Cơ quan ban hành" ở đầu; chỉ đọc khối
    # "Thuộc tính" thật, không lấy menu làm cơ quan.
    marker = text.rfind("Thuộc tính Loại văn bản")
    if marker >= 0:
        text = text[marker:]
    def grab(pattern):
        m = re.search(pattern, text, re.I)
        return m.group(1).strip(" .") if m else ""
    agency = grab(
        r"Cơ quan ban hành\s+(.+?)\s+Ngày ban hành\s+"
        r"\d{1,2}/\d{1,2}/\d{4}")
    issued = _vn_date_to_iso(grab(
        r"Ngày ban hành\s+(\d{1,2}/\d{1,2}/\d{4})")
        or grab(r"Ban hành:\s*(\d{1,2}/\d{1,2}/\d{4})"))
    effective = _vn_date_to_iso(grab(
        r"Ngày hiệu lực\s+(\d{1,2}/\d{1,2}/\d{4})")
        or grab(r"Hiệu lực:\s*(\d{1,2}/\d{1,2}/\d{4})"))
    abstract = grab(
        r"Trích yếu\s+(.+?)\s+Người ký\s+")
    issue = grab(r"Công báo\s+(\d+)")
    if not issued and not effective and not abstract:
        return {}
    agency = {
        "QUỐC HỘI": "Quốc hội",
        "NGÂN HÀNG NHÀ NƯỚC VIỆT NAM": "Ngân hàng Nhà nước Việt Nam",
        "CHÍNH PHỦ": "Chính phủ",
        "THỦ TƯỚNG CHÍNH PHỦ": "Thủ tướng Chính phủ",
        "BỘ TÀI CHÍNH": "Bộ Tài chính",
    }.get(agency, agency.title() if agency == agency.upper() else agency)
    fact_parts = [title.rstrip(".")]
    if agency:
        fact_parts.append(f"do {agency} ban hành")
    if issued:
        fact_parts.append(f"ngày {ddmmyyyy(issued)}")
    fact = " ".join(fact_parts) + "."
    if effective:
        fact += f" Văn bản có hiệu lực từ ngày {ddmmyyyy(effective)}."
    if abstract and fold(abstract) not in fold(title):
        fact += f" Trích yếu: {abstract}."
    if issue:
        fact += f" Đăng Công báo số {issue}."
    today = datetime.now(timezone.utc).date().isoformat()
    law_status = ("upcoming" if effective and effective > today
                  else "in_force" if effective else "enacted")
    return {
        "date": issued, "effective_date": effective,
        "law_status": law_status, "agency": agency,
        "excerpt": fact[:460], "original_excerpt": fact[:2400],
        "original_lang": "vi",
    }


def fetch_article_body_text(url: str) -> str:
    """Thân bài HTML cho nguồn VN khi RSS chỉ có mở đầu chung
    chung/chưa đọc sạch. Chỉ lấy đoạn văn dài, bỏ chân trang."""
    raw = fetch_text(url, timeout=12)
    paras = [normalize(x) for x in re.findall(
        r"(?is)<p(?:\s[^>]*)?>(.*?)</p>", raw)]
    kept = []
    for para in paras:
        if len(para) < 60:
            continue
        if clean_decisive_sentence(para) or len(para) > 180:
            kept.append(para)
    return " ".join(kept)


def parse_treasury_items(raw: str) -> list:
    """Danh mục thông cáo Kho bạc Mỹ có datetime + link sb####;
    kiểm chứng trực tiếp 26/12/2026. Chỉ lấy trang đầu mới nhất."""
    items, seen = [], set()
    pattern = re.compile(
        r'<time[^>]+datetime="?([0-9]{4}-[0-9]{2}-[0-9]{2})[^>]*>'
        r'.*?<a[^>]+href="?(/news/press-releases/sb[0-9]+/?)"?'
        r'[^>]*>(.*?)</a>', re.S | re.I)
    for date, href, title_html in pattern.findall(raw):
        title = normalize(title_html)
        url = "https://home.treasury.gov" + href
        if len(title) < 25 or url in seen:
            continue
        seen.add(url)
        items.append({"title": title, "url": url, "date": date,
                      "excerpt": "", "original_lang": "en"})
    return items


def parse_cftc_items(raw: str) -> list:
    """Danh mục thông cáo CFTC (kiểm trực tiếp 26/12/2026): mỗi
    mục có <time datetime> + link /PressRoom/PressReleases/NNNN-YY.
    Chỉ trang đầu mới nhất; xử phạt đơn lẻ bị cổng trọng yếu loại
    như SEC, quy định phái sinh/margin/crypto mới vào kho."""
    items, seen = [], set()
    pattern = re.compile(
        r'<time[^>]+datetime="([0-9]{4}-[0-9]{2}-[0-9]{2})[^"]*"'
        r'[^>]*>.*?<a[^>]+href="(/PressRoom/PressReleases/'
        r'[0-9]+-[0-9]+)"[^>]*>(.*?)</a>', re.S | re.I)
    for date, href, title_html in pattern.findall(raw):
        title = normalize(title_html)
        url = "https://www.cftc.gov" + href
        if len(title) < 25 or url in seen:
            continue
        seen.add(url)
        items.append({"title": title, "url": url, "date": date,
                      "excerpt": "", "original_lang": "en"})
    # Thứ tự time/link trong HTML có thể đảo: bổ sung mục còn sót
    # bằng cặp link gần nhất phía trước time của nó.
    if not items:
        for href, title in _anchors(raw):
            if not re.search(r"/PressRoom/PressReleases/[0-9]+-[0-9]+$",
                             href) or len(title) < 25:
                continue
            url = ("https://www.cftc.gov" + href
                   if href.startswith("/") else href)
            if url in seen:
                continue
            seen.add(url)
            items.append({"title": title, "url": url, "date": "",
                          "excerpt": "", "original_lang": "en"})
    return items[:30]


class SbvFetchError(RuntimeError):
    """NHNN từ chối lượt tải: ghi HTTP để app nói đúng nguyên
    nhân; collector dừng ngay, không thử lại trong cùng lượt."""

    def __init__(self, message, http_status=None, retry_after=""):
        super().__init__(message)
        self.http_status = http_status
        self.retry_after = retry_after


def fetch_sbv_items(src: dict, mode: str = "full") -> list:
    """NHNN gốc qua GitHub collector (5.6.21), đúng điều kiện
    truy cập: robots.txt sbv.gov.vn không cấm danh mục (kiểm
    26/12/2026); mỗi lượt sâu chỉ MỘT request tới đúng danh mục
    công khai, định danh thật của máy quét, không giả trình
    duyệt, không cookie phiên, không thử host/trang chủ khác,
    không vượt thử thách chống bot/CAPTCHA. WAF/HTTP lỗi thì
    dừng ngay lượt này, ghi HTTP + lần thành công gần nhất;
    gương chính thức vẫn dùng và gắn nhãn gương. Lượt nhanh
    không gọi NHNN (scan_multi_sources giữ trạng thái lượt sâu
    gần nhất) để giảm tải nguồn."""
    req = urllib.request.Request(src["url"], headers={
        **UA, "Accept": "text/html",
        "Accept-Language": "vi-VN,vi;q=0.9",
    })
    try:
        with urllib.request.urlopen(req, timeout=28) as res:
            status = getattr(res, "status", 200)
            raw = res.read(2_000_000).decode("utf-8", "ignore")
    except urllib.error.HTTPError as exc:
        raise SbvFetchError(
            f"NHNN trả HTTP {exc.code} cho máy quét; đã dừng, "
            "không thử lại trong lượt này",
            http_status=exc.code,
            retry_after=exc.headers.get("Retry-After", "")
            if exc.headers else "")
    items = parse_sbv_items(raw)
    if items:
        return items
    if "Request Rejected" in raw or "/TSPD/" in raw \
            or "Please enable JavaScript" in raw:
        raise SbvFetchError(
            "trang NHNN chặn máy quét bằng thử thách chống bot; "
            "đã dừng, không vượt thử thách",
            http_status=status)
    raise SbvFetchError(
        "trang NHNN tải được nhưng không đọc được danh mục",
        http_status=status)


def fetch_source_items(src: dict, mode: str = "full") -> list:
    kind = src["kind"]
    if kind == "sbv":
        return fetch_sbv_items(src, mode)
    if kind == "treasury":
        return parse_treasury_items(fetch_text(src["url"], timeout=20))
    if kind == "cftc":
        return parse_cftc_items(fetch_text(src["url"], timeout=20))
    if kind == "rss":
        return parse_rss_items(fetch_text(src["url"]))
    if kind == "fr":
        url = src["url"].replace(
            "per_page=40", "per_page=40" if mode == "full" else "per_page=20")
        data = json.loads(fetch_text(url))
        today = datetime.now(timezone.utc).date().isoformat()
        items = []
        for r in data.get("results") or []:
            agencies = ", ".join(
                a.get("name", "") for a in r.get("agencies") or [])
            effective = r.get("effective_on") or ""
            if r.get("type") == "PRORULE":
                status = "draft"
            elif effective and effective > today:
                status = "upcoming"
            elif effective:
                status = "in_force"
            else:
                status = "enacted"
            items.append({
                "title": r.get("title") or "", "url": r.get("html_url") or "",
                "date": r.get("publication_date") or "",
                "excerpt": normalize(r.get("abstract") or "")[:280],
                "original_excerpt": normalize(
                    r.get("abstract") or "")[:2400],
                "original_lang": "en",
                "agency": agencies or src["agency"],
                "law_status": status, "effective_date": effective,
                "comments_close": r.get("comments_close_on") or "",
            })
        return [i for i in items if i["title"] and i["url"]]
    raw = fetch_text(src["url"])
    items = []
    seen = set()
    for href, title in _anchors(raw):
        if kind == "nyfed":
            m = re.search(r"/newsevents/news/[^\"']*/(\d{4})(\d{2})(\d{2})[a-z]?$",
                          href)
            if not m or len(title) < 25:
                continue
            url = ("https://www.newyorkfed.org" + href
                   if href.startswith("/") else href)
            date = f"{m.group(1)}-{m.group(2)}-{m.group(3)}"
        elif kind == "sbv":
            if "/vi/w/" not in href or len(title) < 25:
                continue
            url = href.split("?redirect=")[0]
            date = ""
        elif kind == "congbao":
            if "/van-ban/" not in href or len(title) < 12:
                continue
            url = ("https://congbao.chinhphu.vn" + href
                   if href.startswith("/") else href)
            date = ""
        else:
            continue
        if url in seen:
            continue
        seen.add(url)
        items.append({"title": title, "url": url, "date": date,
                      "excerpt": ""})
    return items


def classify_axis(item: dict, src: dict) -> str:
    if item.get("law_status"):
        return "policy"
    text = fold(item.get("title", "") + " " + item.get("excerpt", ""))
    if any(t in text for t in (
            "inflation expectations", "survey of consumer expectations",
            "ky vong lam phat", "tam ly thi truong", "market sentiment",
            "outlook", "trien vong")):
        return "expectation"
    if any(t in text for t in (
            "gross domestic product", "personal income", "pce",
            "tinh hinh kinh te", "chi so gia", "cpi", "gdp",
            "san xuat cong nghiep", "xuat khau", "nhap khau",
            "giai ngan von dau tu cong", "du toan ngan sach",
            "household debt", "delinquency")):
        return "data"
    if any(t in text for t in (
            "thong tu", "nghi dinh", "quyet dinh", "ban hanh",
            "quy dinh", "xep hang", "chinh sach tien te",
            "lai suat cho vay", "tin dung", "thue", "sandbox")):
        return "policy"
    return src["axis"]


def law_status_of(item: dict, src: dict) -> str:
    if item.get("law_status"):
        return item["law_status"]
    text = fold(item.get("title", ""))
    if src["id"] == "congbao":
        return "enacted"
    if any(t in text for t in (
            "du thao", "lay y kien", "proposed rule", "request for comment")):
        return "draft"
    if any(t in text for t in (
            "ban hanh thong tu", "ban hanh nghi dinh", "ban hanh quyet dinh",
            "luat so", "nghi dinh so", "thong tu so", "final rule",
            "adopts amendments", "adopting amendments")):
        return "enacted"
    return ""


def title_fingerprint(title: str) -> set:
    stop = {"the", "and", "for", "with", "cua", "va", "trong",
            "tai", "ve", "cho", "cac", "mot", "nam", "2026", "2027"}
    return {w for w in re.findall(r"[a-z0-9]+", fold(title))
            if len(w) > 2 and w not in stop}


# ---------- Fed trực tiếp: RSS + báo cáo gốc (5.6.1) ----------
# Đơn giản tận gốc theo yêu cầu người dùng 24/12/2026: KHÔNG Gmail
# OAuth, KHÔNG GitHub Secret mới, KHÔNG setup script. Collector tự
# quét RSS công khai của Fed (thông cáo chính sách tiền tệ, quy định
# ngân hàng, thông cáo khác, phát biểu, điều trần) + trang báo cáo
# gốc (H.4.1, Z.1, SCOOS, Beige Book, G.17, G.19), tải TOÀN VĂN gốc
# + file PDF đính kèm trên federalreserve.gov và đọc sâu (bảng/số
# gốc, câu quyết định, giả định/giới hạn, điều không nói, truyền
# dẫn, bên bị ràng buộc, dòng tiền bắt buộc). Không tải được gốc =
# chưa xác thực, không vào luồng đọc, không badge. Kho chỉ giữ
# metadata + hash + trích đoạn ngắn + hồ sơ đọc sâu; không lưu toàn
# văn. Mail Fed (nếu người dùng còn nhận) chỉ là chuông báo tùy
# chọn qua Muse đã kết nối — app/collector không đọc hộp thư.
# Nhận định máy là từ điển/quy tắc công khai, KHÔNG phải AI và
# không đổi đèn/tỷ trọng. Nguồn đã kiểm chứng thật 24/12/2026:
# 5 feed dưới đây HTTP 200 có mục thật (FOMC/SEP 09/12/2026 đứng
# đầu press_monetary); trang báo cáo HTTP 200.
FED_DIRECT_FEEDS = [
    ("Fed · thông cáo chính sách tiền tệ",
     "https://www.federalreserve.gov/feeds/press_monetary.xml"),
    ("Fed · quy định ngân hàng/tiêu dùng",
     "https://www.federalreserve.gov/feeds/press_bcreg.xml"),
    ("Fed · thông cáo khác",
     "https://www.federalreserve.gov/feeds/press_other.xml"),
    ("Fed · phát biểu",
     "https://www.federalreserve.gov/feeds/speeches.xml"),
    ("Fed · điều trần",
     "https://www.federalreserve.gov/feeds/testimony.xml"),
    ("Fed · FEDS working papers",
     "https://www.federalreserve.gov/feeds/feds.xml"),
    ("Fed · IFDP working papers",
     "https://www.federalreserve.gov/feeds/ifdp.xml"),
    ("Fed · FEDS Notes",
     "https://www.federalreserve.gov/feeds/feds_notes.xml"),
]
# Trang báo cáo gốc: nội dung đổi (hash mới) mới là kỳ mới; cùng
# hash là trùng, không badge lại. Beige Book/SCOOS/SLOOS: trang
# cổng chỉ là chỉ mục, phải theo link kỳ mới nhất có ngày cụ thể
# (5.6.5). All Regulations (reglisting.htm) đã BỎ khỏi danh sách
# mục: đó là trang menu chỉ mục, không phải văn bản luật — lỗi máy
# thật 24/12/2026 chấm nó Đọc ngay 85/100 với "sự thật" là menu và
# hiệu lực cũ 22/01/2018. Quy định cụ thể vào qua RSS press_bcreg
# + Federal Register (văn bản có trạng thái/mốc tương lai).
FED_DIRECT_REPORTS = [
    ("h41", "Factors Affecting Reserve Balances (H.4.1)",
     "https://www.federalreserve.gov/releases/h41/current/"),
    ("z1", "Financial Accounts of the United States (Z.1)",
     "https://www.federalreserve.gov/releases/z1/default.htm"),
    ("scoos", "Senior Credit Officer Opinion Survey (SCOOS)",
     "https://www.federalreserve.gov/data/scoos.htm"),
    ("beige_book", "Beige Book",
     "https://www.federalreserve.gov/monetarypolicy/publications/"
     "beige-book-default.htm"),
    ("release_data", "Industrial Production (G.17)",
     "https://www.federalreserve.gov/releases/g17/current/"),
    ("sloos", "Senior Loan Officer Opinion Survey (SLOOS)",
     "https://www.federalreserve.gov/data/sloos.htm"),
    ("release_data", "Consumer Credit (G.19)",
     "https://www.federalreserve.gov/releases/g19/current/"),
]
# Cổng chỉ mục -> mẫu link kỳ cụ thể mới nhất trên chính trang cổng.
FED_REPORT_INDEX_RESOLVERS = {
    "beige_book": r"beigebook(\d{6})-summary\.htm",
    "scoos": r"data/scoos/scoos-(\d{6})\.htm",
    "sloos": r"data/sloos/sloos-(\d{6})\.htm",
}
FED_DIRECT_MAX_ATTACH = 3
FED_DIRECT_MAX_ATTACH_BYTES = 5_000_000
FED_DIRECT_MAX_FETCH = 18

FED_HAWKISH = [
    ("inflation remains elevated", 3), ("inflation is too high", 3),
    ("simply too high", 3), ("too high", 1.5),
    ("restore price stability", 2.5), ("deliver price stability", 2.5),
    ("price stability", 1), ("timely return", 1.5),
    ("further tightening", 3), ("additional tightening", 3),
    ("raise the federal funds rate", 2), ("rate hike", 2),
    ("restrictive", 1.5), ("overheating", 2.5), ("unanchored", 2.5),
    ("must act", 2), ("tightening", 1), ("higher for longer", 2.5),
    ("insufficient progress", 2), ("further action was needed", 2),
    ("remains elevated", 1.5), ("persistent inflation", 2),
    ("inflation pressures", 1), ("upside risks to inflation", 2),
    ("not yet confident", 2), ("greater confidence", 1.5),
]
FED_DOVISH = [
    ("rate cut", 2.5), ("cut rates", 2.5), ("lower rates", 2),
    ("easing", 1.5), ("labor market cooling", 2),
    ("labor market weakening", 2.5),
    ("downside risks to employment", 2.5), ("patient", 1.5),
    ("disinflation", 1.5), ("inflation is coming down", 2.5),
    ("inflation has come down", 2), ("progress on inflation", 1.5),
    ("risks are balanced", 1), ("cooling labor market", 2),
    ("softening labor market", 2), ("job losses", 1.5),
    ("downside risks", 1.5), ("weaker labor", 2),
]
# Chủ đề im lặng có ý nghĩa: kỳ trước nhắc mà kỳ này bỏ, hoặc văn bản
# quyết định không nhắc chủ đề thị trường đang chờ.
FED_WATCH_TOPICS = {
    "bảng cân đối / QT": ("balance sheet", "quantitative tightening",
                          "runoff", "securities holdings"),
    "lạm phát dai dẳng": ("persistent inflation", "inflation remains",
                          "price pressures"),
    "thị trường lao động": ("labor market", "unemployment",
                            "employment gains", "job gains"),
    "điều kiện tài chính": ("financial conditions", "credit conditions",
                            "bank lending"),
    "đường lãi suất": ("federal funds rate", "policy rate",
                       "appropriate stance"),
    "thanh khoản / dự trữ": ("reserve balances", "liquidity",
                             "standing repo", "discount window"),
    "rủi ro hai phía": ("risks are balanced", "two-sided",
                        "downside risks", "upside risks"),
}
FED_POLICY_TERMS = (
    "monetary policy", "federal funds", "inflation", "interest rate",
    "policy rate", "price stability", "labor market", "fomc",
    "balance sheet", "reserve balances", "financial conditions",
    "financial stability")
FED_REJECT_TERMS = (
    "enforcement action", "consent order", "civil money penalty",
    "cease and desist", "prohibition order", "appointed",
    "appointment of", "resignation", "retirement of",
    "federal reserve announces holiday", "conference",
    "award", "commemorat", "branch opening")
# category -> (nhãn, trục, điểm, tiêu chí, cơ chế truyền dẫn,
#              bên bị ràng buộc, dòng tiền bắt buộc, giải thích khác,
#              điều kiện bác bỏ, mốc kiểm chứng)
FED_CATEGORIES = {
    "fomc_statement": (
        "Tuyên bố FOMC", "policy", 95, ["Kỳ vọng lãi suất"],
        "Khung lãi suất + câu chữ đường đi lãi suất đổi chi phí vốn ngắn hạn, kỳ vọng futures và điều kiện tài chính; bảng cân đối (nếu nhắc) đổi dự trữ trực tiếp.",
        "Ngân hàng/tổ chức vay qua thị trường tiền tệ; người vay lãi thả nổi.",
        "Không có dòng tiền bắt buộc ngay ngoài lãi suất thị trường tiền tệ neo theo khung; mua/bán chứng khoán chỉ khi tuyên bố đổi chính sách bảng cân đối.",
        "Câu chữ có thể chỉ giữ nguyên lập trường để chờ số liệu, không phải cam kết đường lãi suất.",
        "SEP/futures kỳ tới đi ngược hẳn cách đọc này, hoặc tuyên bố kỳ sau bỏ câu quyết định vừa thêm.",
        "Biên bản FOMC (3 tuần sau), SEP kỳ tới và số CPI/PCE/lao động trước kỳ họp kế."),
    "sep": (
        "Dự báo kinh tế SEP / dot plot", "expectation", 92,
        ["Kỳ vọng lãi suất"],
        "Dot plot là kỳ vọng của chính người ra quyết định; lệch với futures tạo bất ngờ định giá lại toàn đường cong.",
        "Thị trường trái phiếu/cổ phiếu định giá lại; người vay dài hạn chịu lãi dài.",
        "Không dòng tiền bắt buộc; chỉ định giá lại kỳ vọng.",
        "Dot là trung vị ý kiến cá nhân dưới giả định chính sách phù hợp, không phải cam kết tập thể.",
        "Dot kỳ sau đảo hướng hoặc số liệu thực lệch xa giả định SEP (GDP/thất nghiệp/PCE).",
        "SEP quý tới; đối chiếu futures trước/sau giờ công bố ở đèn Kỳ vọng."),
    "minutes": (
        "Biên bản FOMC", "expectation", 88, ["Kỳ vọng lãi suất"],
        "Biên bản lộ phân bổ ý kiến và điều kiện đổi lập trường — gốc của kỳ vọng về kỳ họp tới.",
        "Thị trường định giá xác suất họp tới; chưa ràng buộc pháp lý ai.",
        "Không dòng tiền bắt buộc.",
        "Biên bản ghi lại tranh luận 3 tuần trước, số liệu sau họp có thể đã làm ý kiến cũ hết hạn.",
        "Phát biểu thành viên sau biên bản phủ nhận điều kiện được ghi, hoặc số liệu mới phá tiền đề tranh luận.",
        "Phát biểu Chủ tịch/thành viên trước kỳ họp kế; số liệu lạm phát/lao động kế tiếp."),
    "speech": (
        "Phát biểu chính sách Fed", "expectation", 68,
        ["Kỳ vọng lãi suất"],
        "Phát biểu thăm dò/định hướng kỳ vọng; chỉ thành dòng tiền khi FOMC hành động theo.",
        "Chưa ràng buộc ai; thị trường tự định giá xác suất.",
        "Không dòng tiền bắt buộc.",
        "Ý kiến cá nhân một thành viên, có thể không đại diện đa số FOMC.",
        "Chủ tịch/biên bản đi ngược, hoặc người phát biểu không có phiếu bầu kỳ này.",
        "Biên bản/tuyên bố FOMC kế tiếp có nhắc lại lập luận này không."),
    "testimony": (
        "Điều trần Fed", "expectation", 72, ["Kỳ vọng lãi suất"],
        "Điều trần chốt lập trường trước Quốc hội; câu chữ về luật/quy định có thể mở đường thay đổi ràng buộc.",
        "Chưa ràng buộc trực tiếp; cơ quan lập pháp nhận tín hiệu.",
        "Không dòng tiền bắt buộc trừ khi kèm đề xuất quy định.",
        "Câu trả lời điều trần mang tính chính trị, ít cam kết vận hành.",
        "Văn bản quy định/tuyên bố sau đó không theo hướng điều trần.",
        "Dự thảo quy định hoặc tuyên bố chính sách kế tiếp cùng chủ đề."),
    "h41": (
        "H.4.1 bảng cân đối Fed", "data", 78,
        ["Thanh khoản", "Plumbing"],
        "WALCL/TGA/ON RRP/dự trữ là số gốc của Net Liquidity và ống Plumbing; đổi trực tiếp đệm thanh khoản hệ thống.",
        "Ngân hàng giữ dự trữ; quỹ tiền tệ gửi ON RRP; Kho bạc qua TGA.",
        "Dòng tiền thật đã xảy ra: mua/bán/đáo hạn chứng khoán, thuế/chi Kho bạc, gửi/rút ON RRP.",
        "Một tuần có thể nhiễu bởi ngày thuế/phát hành Kho bạc; xu hướng 4 tuần mới là chế độ.",
        "Kỳ H.4.1 sau đảo ngược toàn bộ biến động tuần này.",
        "H.4.1 tuần tới (thứ Năm) và phiên ON RRP hằng ngày ở snapshot."),
    "z1": (
        "Z.1 tài khoản tài chính", "data", 76, ["Tín dụng"],
        "Z.1 cho thấy ai đang vay/nắm tài sản trong toàn hệ thống — gốc của Credit Impulse và đòn bẩy.",
        "Hộ gia đình, doanh nghiệp, chính phủ, ngân hàng theo từng bảng.",
        "Dòng vay/trả nợ đã xảy ra trong quý; không phải cam kết tương lai.",
        "Số quý bị sửa lớn ở kỳ sau; một quý không đổi chế độ tín dụng.",
        "Z.1 kỳ sau sửa ngược dấu dòng tín dụng quý này.",
        "Z.1 quý tới và H.8 tín dụng ngân hàng hằng tuần trong snapshot."),
    "scoos": (
        "SCOOS điều kiện tài trợ dealer", "expectation", 74, ["Tín dụng"],
        "Điều kiện tài trợ dealer/đòn bẩy qua repo thắt hay nới cho thấy plumbing thị trường trái phiếu đang căng hay dễ thở.",
        "Ngân hàng cho vay và người vay doanh nghiệp/hộ gia đình.",
        "Chưa có dòng tiền bắt buộc; chuẩn cho vay đổi thì dòng vay quý tới đổi theo.",
        "Khảo sát ý kiến, mẫu ngân hàng lớn; chuẩn thắt có thể do cầu vay yếu chứ không phải cung.",
        "Tín dụng H.8 quý sau tăng mạnh ngược tín hiệu thắt chuẩn.",
        "SCOOS quý tới + TOTLL/BUSLOANS trong snapshot."),
    "beige_book": (
        "Beige Book", "expectation", 70, ["Kỳ vọng lãi suất"],
        "Báo cáo định tính 12 quận là nguyên liệu thảo luận FOMC; đổi xác suất chính sách qua kỳ vọng.",
        "Chưa ràng buộc ai.",
        "Không dòng tiền bắt buộc.",
        "Giai thoại chọn lọc, không phải số liệu đại diện; dễ bị xào thành xu hướng.",
        "Số liệu cứng (lao động/bán lẻ/sản xuất) cùng kỳ đi ngược hẳn.",
        "Tuyên bố FOMC kỳ tới có dùng cùng ngôn ngữ điều kiện kinh tế không."),
    "capital_liquidity_rule": (
        "Quy định vốn/thanh khoản", "policy", 85,
        ["Plumbing", "Tín dụng"],
        "Ngưỡng vốn/thanh khoản đổi khả năng cho vay, nắm trái phiếu và chi phí tuân thủ của ngân hàng — dòng tiền bắt buộc khi hiệu lực.",
        "Ngân hàng/tổ chức thuộc phạm vi quy định ghi trong văn bản gốc.",
        "Bắt buộc giữ thêm vốn/tài sản thanh khoản hoặc cắt hoạt động khi tới mốc hiệu lực/thực thi.",
        "Dự thảo có thể bị pha loãng/bỏ; final rule vẫn có lộ trình chuyển đổi dài.",
        "Tới mốc hiệu lực mà không có hướng dẫn thực thi, hoặc ngưỡng bị hạ rõ trong bản cuối.",
        "Mốc góp ý/hiệu lực ghi trong văn bản; Federal Register cùng chủ đề."),
    "liquidity_facility": (
        "Cơ chế thanh khoản/bảng cân đối", "policy", 82,
        ["Thanh khoản", "Plumbing"],
        "Cơ chế cho vay/repo/bảng cân đối đổi đệm dự trữ và giá thanh khoản biên của hệ thống.",
        "Ngân hàng/đối tác đủ điều kiện tham gia cơ chế.",
        "Dòng tiền bắt buộc chỉ khi cơ chế được dùng; hạn mức/điều kiện đổi ngay khi công bố.",
        "Công bố cơ chế có thể chỉ là bảo hiểm, mức dùng thật bằng 0.",
        "Mức dùng cơ chế trong H.4.1 bằng 0 kéo dài và dự trữ không đổi.",
        "H.4.1 tuần tới: mức dùng cơ chế và dự trữ hệ thống."),
    "release_data": (
        "Số liệu Fed công bố", "data", 58, ["Số liệu vĩ mô"],
        "Số gốc vào chẩn đoán chế độ; một kỳ chỉ đổi nhận định khi lệch kỳ vọng và giữ hướng kỳ sau.",
        "Không ràng buộc trực tiếp.",
        "Không dòng tiền bắt buộc.",
        "Số bị sửa kỳ sau hoặc nhiễu mùa vụ.",
        "Kỳ sau sửa ngược dấu biến động này.",
        "Kỳ công bố kế tiếp cùng chuỗi trong snapshot."),
    "sloos": (
        "SLOOS chuẩn cho vay ngân hàng", "expectation", 76, ["Tín dụng"],
        "Chuẩn cho vay thắt/nới và cầu vay của ngân hàng truyền thẳng tới tín dụng thật quý sau — gốc Credit Impulse phía cung.",
        "Ngân hàng cho vay và người vay doanh nghiệp/hộ gia đình.",
        "Chưa có dòng tiền bắt buộc; chuẩn đổi thì dòng vay quý tới đổi theo.",
        "Khảo sát ý kiến ngân hàng lớn; chuẩn thắt có thể do cầu vay yếu chứ không phải cung.",
        "Tín dụng H.8 quý sau tăng mạnh ngược tín hiệu thắt chuẩn.",
        "SLOOS quý tới + TOTLL/BUSLOANS trong snapshot."),
    "working_paper": (
        "Working paper Fed (FEDS/IFDP/Notes)", "expectation", 42,
        ["Kỳ vọng lãi suất"],
        "Nghiên cứu của chuyên viên Fed lộ khung phân tích đang được cân nhắc; chỉ thành chính sách khi FOMC/văn bản chính thức dùng lại lập luận.",
        "Chưa ràng buộc ai; quan điểm tác giả, không phải lập trường Board/FOMC.",
        "Không dòng tiền bắt buộc.",
        "Bài nghiên cứu có thể bị phản biện/bỏ; đọc như tín hiệu khung tư duy, không phải quyết định.",
        "Tuyên bố/biên bản kỳ tới đi ngược lập luận, hoặc không văn bản chính thức nào nhắc lại.",
        "Biên bản/tuyên bố FOMC kế tiếp có dùng cùng cơ chế/kết luận không."),
    "other_policy": (
        "Thông cáo chính sách Fed", "policy", 55,
        ["Kỳ vọng lãi suất"],
        "Thông cáo chính sách đổi ràng buộc/kỳ vọng tùy nội dung văn bản gốc.",
        "Đối tượng ghi trong văn bản gốc.",
        "Chỉ bắt buộc khi văn bản đặt ngưỡng/mốc hiệu lực cụ thể.",
        "Có thể là thông cáo kỹ thuật, tác động dòng tiền nhỏ.",
        "Không có văn bản thực thi/số liệu xác nhận sau mốc nêu trong thông cáo.",
        "Văn bản thực thi hoặc số liệu cùng chủ đề kỳ tới."),
}


def canonical_fed_url(url: str) -> str:
    u = html.unescape((url or "").strip()).rstrip(".,;")
    u = u.split("#")[0]
    parsed = urllib.parse.urlparse(u)
    host = parsed.netloc.lower().replace("www.", "")
    path = re.sub(r"/+$", "", parsed.path)
    return f"https://{host}{path}"


def classify_fed_doc(subject: str, body: str, url: str = "") -> str:
    text = fold(subject + " " + body[:4000] + " " + url)
    subj = fold(subject)
    if any(t in subj for t in FED_REJECT_TERMS):
        return ""
    if "summary of economic projections" in text or "dot plot" in text \
            or "economic projections" in text:
        return "sep"
    if "minutes of the federal open market committee" in text \
            or "fomc minutes" in text:
        return "minutes"
    if "fomc statement" in text or (
            "federal open market committee" in text and any(
                t in text for t in ("statement", "decided to",
                                    "target range", "monetarypolicy"))):
        return "fomc_statement"
    if "/econres/feds/" in url or "/econres/ifdp/" in url \
            or "/econres/notes/" in url or "feds paper" in subj \
            or "feds notes" in subj:
        return "working_paper"
    if "beige book" in text or "summary of commentary on current economic" in text:
        return "beige_book"
    if "senior credit officer opinion survey" in text or "scoos" in text:
        return "scoos"
    if "financial accounts of the united states" in text or "z 1" in subj \
            or "/releases/z1" in url:
        return "z1"
    if "factors affecting reserve balances" in text or "h 4 1" in subj \
            or "/releases/h41" in url:
        return "h41"
    if "testimony" in subj or "/testimony/" in url \
            or "statement before the" in text:
        return "testimony"
    if any(t in text for t in (
            "capital requirements", "liquidity requirements",
            "stress test", "basel", "supplementary leverage",
            "long-term debt", "resolution plan", "final rule",
            "proposed rule", "request for comment")) and any(
            t in text for t in ("bank", "capital", "liquidity",
                                "regulation", "rule")):
        return "capital_liquidity_rule"
    if any(t in text for t in (
            "standing repo facility", "discount window",
            "bank term funding", "liquidity facility",
            "balance sheet", "quantitative tightening",
            "securities holdings", "runoff")):
        return "liquidity_facility"
    if "speech" in subj or "remarks by" in text or "/speech/" in url \
            or "/speeches/" in url:
        if any(t in text for t in FED_POLICY_TERMS):
            return "speech"
        return ""
    if any(t in text for t in (
            "industrial production", "consumer credit",
            "g 17", "g 19", "household debt")):
        return "release_data"
    if any(t in text for t in FED_POLICY_TERMS):
        return "other_policy"
    return ""


def _sentences(text: str) -> list:
    return [c for c in (clean_decisive_sentence(x)
                        for x in split_sentences(text or "")) if c]


def _lexicon_hits(text: str, lexicon: list) -> tuple:
    low = (text or "").lower()
    total, hits = 0.0, []
    for phrase, weight in lexicon:
        count = low.count(phrase)
        if count:
            total += weight * count
            hits.append(phrase)
    return total, hits


def fed_tone(text: str) -> dict:
    h, h_hits = _lexicon_hits(text, FED_HAWKISH)
    d, d_hits = _lexicon_hits(text, FED_DOVISH)
    relevance = sum((text or "").lower().count(t)
                    for t in FED_POLICY_TERMS)
    score = None
    if h + d >= 4 and relevance >= 4:
        score = round(5 * (h - d) / (h + d + 6), 1)
    label = ("chưa đủ cụm từ chính sách để chấm giọng"
             if score is None else
             "rất hawkish" if score >= 2.5 else
             "hawkish" if score >= 1 else
             "trung tính" if score > -1 else
             "dovish" if score > -2.5 else "rất dovish")
    return {"score": score, "label": label,
            "hawkish_terms": h_hits, "dovish_terms": d_hits}


def _key_sentences(text: str, limit: int = 5) -> list:
    """Câu quyết định sạch từ thân văn bản (5.6.6): footnote/menu/
    garbled bị loại trước khi chấm, vị trí đầu thân bài được ưu
    tiên để chú thích nhiều số không thắng quyết định chính."""
    return decisive_sentences_of(text, limit=limit)


def _assumption_sentences(text: str) -> list:
    keys = ("assuming", "assumption", "estimate", "estimated",
            "subject to revision", "preliminary", "seasonally adjusted",
            "annual rate", "projection", "uncertainty", "risks",
            "conditional", "if appropriate", "data dependent")
    return [s[:320] for s in _sentences(text)
            if any(k in s.lower() for k in keys)][:3]


def _number_lines(text: str) -> list:
    """Số/bảng gốc: dòng/câu chứa số kèm đơn vị, giữ nguyên văn ngắn."""
    out = []
    for s in _sentences(text):
        if re.search(r"(\$|percent|billion|trillion|basis points|"
                     r"target range)", s.lower()) and re.search(r"\d", s):
            out.append(s[:500])
        if len(out) >= 6:
            break
    return out


def _speaker_of(subject: str, text: str) -> str:
    m = re.search(r"(?:Speech|Remarks|Testimony) by (?:Chair |Vice Chair |"
                  r"Governor |President )?([A-Z][a-z]+ [A-Z][a-z]+)",
                  subject + " " + (text or "")[:2000])
    if m:
        return m.group(1)
    m = re.search(r"\b(Chair|Vice Chair|Governor|President) "
                  r"([A-Z][a-z]+ [A-Z][a-z]+)", (text or "")[:3000])
    return f"{m.group(1)} {m.group(2)}" if m else "Federal Reserve (cơ quan)"


def _period_of(subject: str, text: str, date: str) -> str:
    hay = subject + " " + (text or "")[:3000]
    m = re.search(r"(week ending [A-Z][a-z]+ \d{1,2}, \d{4}|"
                  r"Q[1-4] \d{4}|[A-Z][a-z]+ \d{1,2}, \d{4}|"
                  r"[A-Z][a-z]+ \d{4}|"
                  r"as of [A-Z][a-z]+ \d{1,2}, \d{4})", hay, re.I)
    return m.group(1) if m else (f"công bố {date}" if date else "chưa rõ kỳ")


def _release_date_of(title: str, text: str, url: str = "") -> str:
    """Ngày công bố/kỳ thật của văn bản Fed: Release Date trong văn
    bản, ngày trong tiêu đề, kỳ YYYYMM trong URL khảo sát/Beige
    Book. Không suy ngày quét thành ngày đăng (5.6.5)."""
    hay = title + " " + (text or "")
    m = re.search(
        r"release date\s*\*?\s*:?\s*([A-Z][a-z]+ \d{1,2}, \d{4})",
        hay, re.I)
    if m:
        return parse_pub_date(m.group(1))
    m = re.search(r"for release[^.]{0,80}?([A-Z][a-z]+ \d{1,2}, \d{4})",
                  hay, re.I)
    if m:
        return parse_pub_date(m.group(1))
    found = parse_pub_date(_period_of(title, text, ""))
    if found:
        return found
    m = re.search(r"(?:scoos|sloos|beigebook)-?(\d{4})(\d{2})", url or "",
                  re.I)
    if m:
        return f"{m.group(1)}-{m.group(2)}-01"
    return ""


def _effective_of(text: str) -> str:
    """Chỉ ngày hiệu lực văn bản nói rõ (5.6.6); hạn góp ý tách
    riêng ở evidenced_milestones, không lấy làm hiệu lực."""
    return evidenced_milestones(text)[0]


def pdf_text(data: bytes) -> str:
    """Trích chữ PDF đơn giản (stream FlateDecode + chuỗi Tj/TJ).
    Không đủ thì trả rỗng và ghi rõ chưa trích được, không bịa."""
    chunks = []
    for stream in re.findall(rb"stream\r?\n(.*?)endstream", data, re.S):
        try:
            raw = zlib.decompress(stream.strip())
        except Exception:
            raw = stream
        for s in re.findall(rb"\((?:[^()\\]|\\.)*\)\s*Tj", raw):
            chunks.append(s[1:s.rfind(b")")].decode("latin-1", "ignore"))
        for arr in re.findall(rb"\[(.*?)\]\s*TJ", raw, re.S):
            parts = re.findall(rb"\((?:[^()\\]|\\.)*\)", arr)
            chunks.append("".join(
                p[1:-1].decode("latin-1", "ignore") for p in parts))
    return normalize(decode_pdf_escapes(" ".join(chunks)))


def attachment_text(filename: str, mime: str, data: bytes) -> str:
    name = (filename or "").lower()
    if mime == "application/pdf" or name.endswith(".pdf"):
        return pdf_text(data)
    if mime.startswith("text/") or name.endswith(
            (".txt", ".csv", ".html", ".htm")):
        return normalize(data.decode("utf-8", "ignore"))
    return ""


def fetch_bytes(url: str, timeout: int = 30) -> bytes:
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as res:
        return res.read(8_000_000)


def fetch_fed_original(url: str) -> dict:
    """Tải toàn văn gốc federalreserve.gov (HTML hoặc PDF) + liệt kê
    file PDF đính kèm trên chính trang gốc để tải đọc kèm."""
    data = fetch_bytes(url)
    links = []
    if url.lower().endswith(".pdf") or data[:4] == b"%PDF":
        text = pdf_text(data)
        title = ""
    else:
        raw = data.decode("utf-8", "ignore")
        text = normalize(raw)
        title = title_of(raw)
        seen = set()
        for href in re.findall(r'href=["\']([^"\']+\.pdf[^"\']*)["\']',
                               raw, re.I):
            full = urllib.parse.urljoin(url, html.unescape(href))
            host = urllib.parse.urlparse(full).netloc.lower()
            if host != "federalreserve.gov" and not host.endswith(
                    ".federalreserve.gov"):
                continue
            canon = canonical_fed_url(full)
            if canon not in seen and canon != canonical_fed_url(url):
                seen.add(canon)
                links.append(canon)
    if len(text) < 200:
        raise RuntimeError("văn bản gốc tải được nhưng trích chữ quá ngắn")
    return {"title": title, "text": text, "links": links[:6],
            "sha256": hashlib.sha256(
                hashable(text).encode()).hexdigest()}


def deep_read_fed(category: str, subject: str, text: str,
                  attach_texts: list, date: str,
                  prev_doc: dict | None) -> dict:
    """Hồ sơ đọc sâu một văn bản gốc + đính kèm. Nguyên văn ngắn,
    suy luận và nhận định máy tách riêng từng trường."""
    label, axis, score, criteria, transmission, constrained, \
        mandatory, alternative, falsify, milestone = \
        FED_CATEGORIES[category]
    full = text + "\n" + "\n".join(attach_texts)
    tone = fed_tone(full)
    present_topics = [name for name, terms in FED_WATCH_TOPICS.items()
                      if any(t in full.lower() for t in terms)]
    terms_now = set(tone["hawkish_terms"] + tone["dovish_terms"])
    prev = prev_doc or {}
    prev_terms = set(prev.get("terms") or [])
    prev_topics = set(prev.get("topics") or [])
    silence = [f"Kỳ trước nhắc “{t}”, kỳ này bỏ hẳn."
               for t in sorted(prev_topics - set(present_topics))]
    if category in ("fomc_statement", "minutes") and \
            "bảng cân đối / QT" not in present_topics:
        silence.append("Không nhắc bảng cân đối/QT — im lặng này chỉ "
                       "có nghĩa nếu thị trường đang chờ đổi nhịp runoff.")
    tone_delta = None
    if tone["score"] is not None and prev.get("tone_score") is not None:
        tone_delta = round(tone["score"] - prev["tone_score"], 1)
    # Thân văn bản chính trước; đính kèm chỉ bổ sung câu sạch khi
    # thân bài chưa đủ, không để footnote PDF thành Sự thật.
    key = _key_sentences(text)
    if len(key) < 2:
        for attach in attach_texts:
            for cand in _key_sentences(attach):
                if cand not in key:
                    key.append(cand)
            if len(key) >= 5:
                break
        key = key[:5]
    numbers = _number_lines(text) or _number_lines(full)
    # Trích đoạn gốc liên tục quanh câu quyết định đầu tiên (5.6.4):
    # đủ ngữ cảnh để đọc/dịch trong app, vẫn là trích đoạn ngắn kèm
    # link gốc chứ không lưu toàn văn vào kho.
    # Nguyên văn lưu chỉ gồm câu sạch quanh câu quyết định; đoạn
    # chú thích/menu/garbled không vào kho để khuôn đọc lặp lại.
    clean_body = clean_original_text(text)
    if key and key[0] in clean_body:
        anchor = clean_body.find(key[0])
        original_excerpt = clean_body[
            max(0, anchor - 400):anchor + 2000]
    else:
        original_excerpt = (clean_body or " ".join(key))[:2400]
    assumptions = _assumption_sentences(text)
    effective, comments_close = evidenced_milestones(text)
    law_status = ""
    if category == "capital_liquidity_rule":
        low = full.lower()
        # Hiệu lực đã qua thắng chữ "proposed" còn sót trong văn bản
        # (5.6.5: không ghi Dự thảo kèm hiệu lực 2018). Dự thảo chỉ
        # khi chưa có hiệu lực quá khứ; sắp hiệu lực khi mốc ở tương
        # lai so với ngày văn bản.
        if effective and date and effective <= date:
            law_status = "in_force"
        elif "proposed rule" in low or "request for comment" in low \
                or comments_close:
            law_status = "draft"
        elif effective and date and effective > date:
            law_status = "upcoming"
        else:
            law_status = "enacted"
    mandatory_specific = ""
    for cand in _sentences(text):
        low_c = cand.lower()
        if any(w in low_c for w in ("must", "required", "shall",
                                    "bắt buộc")) \
                and re.search(r"\d", cand):
            mandatory_specific = cand[:420]
            break
    if mandatory_specific:
        mandatory = mandatory_specific
    elif category == "capital_liquidity_rule":
        mandatory = ("Chưa đo được dòng tiền bắt buộc cụ thể từ "
                     "câu quyết định đọc sạch; không suy từ loại "
                     "văn bản hay mốc hiệu lực không có trong "
                     "văn bản.")
    interpretation = (
        f"Giọng từ điển {tone['score']:+.1f} ({tone['label']})"
        if tone["score"] is not None else
        "Chưa đủ cụm từ chính sách để chấm giọng bằng từ điển")
    if tone_delta is not None:
        interpretation += (f", đổi {tone_delta:+.1f} so kỳ trước "
                           f"({prev.get('date', '')}).")
    elif prev:
        interpretation += "; kỳ trước chưa chấm được giọng nên không so Δ."
    else:
        interpretation += "; chưa có kỳ trước trong kho để so câu từ."
    if silence:
        interpretation += " Điểm im lặng: " + " ".join(silence)
    return {
        "category": category, "category_label": label,
        "speaker": _speaker_of(subject, full),
        "period": _period_of(subject, full, date),
        "effective_date": effective,
        "comments_close": comments_close, "law_status": law_status,
        "fact": (key[0] if key else ""),
        "decisive_sentences": key,
        "numbers_tables": numbers,
        "assumptions_limits": assumptions or [
            "Văn bản không nêu giả định/giới hạn riêng trong phần "
            "trích được; đọc mục phương pháp/ghi chú bảng ở link gốc."],
        "silence": silence,
        "transmission": transmission,
        "constrained": constrained,
        "mandatory_flow": mandatory,
        "alternative": alternative,
        "falsify": falsify,
        "milestone": milestone,
        "expectation": ("Chưa đo consensus/futures riêng cho mục này "
                        "trong kho; phần bất ngờ chỉ rõ khi đối chiếu "
                        "futures/lợi suất trước–sau ở đèn Kỳ vọng, "
                        "không suy từ tiêu đề."),
        "interpretation": interpretation,
        "original_excerpt": original_excerpt,
        "original_lang": "en",
        "tone_score": tone["score"], "tone_label": tone["label"],
        "tone_delta": tone_delta,
        "new_terms": sorted(terms_now - prev_terms) if prev else [],
        "removed_terms": sorted(prev_terms - terms_now) if prev else [],
        "prev_date": prev.get("date", ""), "prev_url": prev.get("url", ""),
        "topics": present_topics, "terms": sorted(terms_now),
        "full_text_chars": len(full),
    }


def process_fed_direct_items(items: list, state: dict, now: str,
                             fetch_original=None,
                             download_attachment=None) -> tuple:
    """Đọc sâu mục Fed trực tiếp (RSS + báo cáo gốc). Fixture kiểm
    chứng không cần mạng qua fetch_original/download_attachment.
    Trả (articles, summary, history_lines). State cập nhật tại chỗ:
    mã sự kiện đã thấy, văn bản kỳ trước theo loại để so câu từ."""
    fetch_original = fetch_original or fetch_fed_original
    download_attachment = download_attachment or fetch_bytes
    baseline = not state.get("baseline_done")
    prev_latest_date = state.get("latest_date") or ""
    seen_events = list(state.get("seen_event_ids") or [])
    docs = state.setdefault("docs", {})
    counts = {"listed": len(items), "matched": 0, "rejected": 0,
              "unverified": 0, "duplicates": 0, "new_count": 0,
              "unread_clean": 0}
    # Lọc trước khi tải: đúng miền Fed + loại trọng yếu. Enforcement/
    # hành chính/lễ nghi bị loại ở classify_fed_doc.
    candidates = []
    for item in items:
        url = canonical_fed_url(item.get("url", ""))
        host = urllib.parse.urlparse(url).netloc.lower()
        if host != "federalreserve.gov" and not host.endswith(
                ".federalreserve.gov"):
            counts["rejected"] += 1
            continue
        if is_index_page(url, item.get("title", "")):
            counts["rejected"] += 1
            continue
        category = item.get("category_hint") or classify_fed_doc(
            item.get("title", ""), item.get("excerpt", ""), url)
        if not category:
            counts["rejected"] += 1
            continue
        candidates.append({**item, "url": url, "category": category})
    # Mỗi lượt tải sâu tối đa FED_DIRECT_MAX_FETCH mục mới nhất chưa
    # thấy; phần còn lại lượt sau xử tiếp, không badge hàng loạt.
    fresh = []
    for item in sorted(candidates, key=lambda x: (
            FED_CATEGORIES[x["category"]][2], x.get("date") or ""),
            reverse=True):
        pre_id = hashlib.sha256(
            f"{item['category']}|{item['url']}|{item.get('date','')}"
            .encode()).hexdigest()[:24]
        if pre_id in seen_events and not item.get("category_hint"):
            counts["duplicates"] += 1
            continue
        fresh.append({**item, "pre_id": pre_id})
        if len(fresh) >= FED_DIRECT_MAX_FETCH:
            break
    # Tải toàn văn gốc song song có giới hạn (6 luồng như quét đa
    # nguồn); xử lý/so kỳ trước vẫn tuần tự theo ngày cho đúng Δ.
    prefetched = {}
    def _load(item):
        try:
            return item["url"], fetch_original(item["url"])
        except Exception:
            return item["url"], None
    if fresh:
        with ThreadPoolExecutor(max_workers=6) as pool:
            for url_key, original in pool.map(_load, fresh):
                prefetched[url_key] = original
    articles, lines = [], []
    latest_date = prev_latest_date
    for item in sorted(fresh, key=lambda x: x.get("date") or ""):
        category, url = item["category"], item["url"]
        original = prefetched.get(url)
        if original is None:
            counts["unverified"] += 1
            continue
        # Báo cáo gốc cùng URL mọi kỳ: mã sự kiện theo hash nội
        # dung, kỳ mới hash mới; hash cũ là trùng.
        event_id = hashlib.sha256(
            f"{category}|{url}|{original.get('sha256','')}"
            .encode()).hexdigest()[:24] if item.get("category_hint") \
            else item["pre_id"]
        if event_id in seen_events or (
                item.get("category_hint")
                and (docs.get(category) or {}).get("sha256")
                == original.get("sha256")):
            counts["duplicates"] += 1
            continue
        seen_events.append(event_id)
        attach_meta, attach_texts = [], []
        for link in (original.get("links") or [])[:FED_DIRECT_MAX_ATTACH]:
            meta = {"filename": link.rsplit("/", 1)[-1][:160],
                    "mime": "application/pdf", "size": 0,
                    "sha256": "", "text_chars": 0, "excerpt": "",
                    "url": link}
            try:
                data = download_attachment(link)
                meta["size"] = len(data)
                meta["sha256"] = hashlib.sha256(data).hexdigest()
                if len(data) <= FED_DIRECT_MAX_ATTACH_BYTES:
                    text = attachment_text(
                        meta["filename"], meta["mime"], data)
                    meta["text_chars"] = len(text)
                    meta["excerpt"] = text[:800]
                    if text:
                        attach_texts.append(text)
                else:
                    meta["excerpt"] = "File gốc quá lớn, chỉ ghi hash."
            except Exception:
                meta["excerpt"] = "Chưa tải/trích được file đính kèm."
            attach_meta.append(meta)
        title = original.get("title") or item.get("title", "")
        if is_index_page(url, title):
            counts["rejected"] += 1
            continue
        # Ngày công bố/kỳ thật từ văn bản; không lấy ngày quét giả
        # làm ngày đăng (5.6.5). Không rõ ngày thì để trống và cổng
        # sự kiện hạ xuống tối đa Theo dõi.
        date = item.get("date") or _release_date_of(
            title, original["text"], url)
        prev_doc = docs.get(category)
        deep = deep_read_fed(category, item.get("title", ""),
                             original["text"], attach_texts,
                             date, prev_doc)
        label, axis, score, criteria = FED_CATEGORIES[category][:4]
        is_new = bool(not baseline and date and (
            not prev_latest_date or date > prev_latest_date))
        law_status = normalize_law_status(
            deep["law_status"], deep["effective_date"], now[:10])
        score, gate_note = apply_event_gate(
            score, date, is_new, law_status,
            deep["effective_date"],
            deep.get("comments_close") or "", now[:10])
        if not deep.get("fact"):
            counts["rejected"] += 1
            counts["unread_clean"] += 1
            docs[category] = {
                "date": date, "url": url,
                "tone_score": deep["tone_score"],
                "terms": deep["terms"], "topics": deep["topics"],
                "sha256": original.get("sha256", ""),
            }
            continue
        if score < RELEVANCE_MAIN_MIN:
            counts["rejected"] += 1
            docs[category] = {
                "date": date, "url": url,
                "tone_score": deep["tone_score"],
                "terms": deep["terms"], "topics": deep["topics"],
                "sha256": original.get("sha256", ""),
            }
            continue
        if is_new:
            counts["new_count"] += 1
        counts["matched"] += 1
        latest_date = max(latest_date, date)
        deep["law_status"] = law_status
        art = {
            "title": title[:300], "date": date, "url": url,
            "criteria": criteria,
            "cluster_id": cluster_for(
                criteria, fold(title + " " + deep["fact"])),
            "excerpt": deep["fact"][:280],
            "original_excerpt": deep.get("original_excerpt", ""),
            "original_lang": "en",
            "relevance_score": score,
            "relevance_priority": ("now" if score >= 55 else
                                   "watch" if score >= RELEVANCE_MAIN_MIN
                                   else "reference"),
            "relevance_reason": (
                f"Quét trực tiếp {item.get('feed') or 'Fed'}: "
                f"{label.lower()}; đã tải và đọc toàn văn gốc "
                f"{deep['full_text_chars']} ký tự"
                + (f" + {len(attach_texts)} file PDF đính kèm "
                   "trích được chữ" if attach_texts else "")
                + ". Không qua mail, không qua bản xào."
                + (f" {gate_note}" if gate_note else "")),
            "primary_topic": criteria[0] if criteria else "Kỳ vọng lãi suất",
            "source_id": "fed-direct",
            "source_name": "Fed trực tiếp → văn bản gốc",
            "source_tier": 1, "agency": deep["speaker"],
            "axis": axis, "law_status": law_status,
            "effective_date": deep["effective_date"],
            "comments_close": deep.get("comments_close") or "",
            "detected_at": now, "baseline": baseline,
            "is_new_publication": is_new,
            "silent_backfill": not is_new,
            "spread_sources": [], "spread_nodes": [], "dup_count": 0,
            "event_id": event_id,
            "fed_direct": {
                "event_id": event_id,
                "feed": item.get("feed") or "Fed trực tiếp",
                "original_url": url,
                "original_sha256": original.get("sha256", ""),
                "attachments": attach_meta,
                "deep": {k: v for k, v in deep.items()
                         if k not in ("topics", "terms")},
                "timeline": [
                    {"stage": "Văn bản gốc công bố", "at": date},
                    {"stage": "Collector quét trực tiếp + đọc sâu",
                     "at": now},
                ] + ([{"stage": "Hiệu lực/góp ý tới",
                       "at": deep["effective_date"]}]
                     if deep["effective_date"]
                     and deep["effective_date"] >= now[:10] else []),
            },
        }
        articles.append(art)
        docs[category] = {
            "date": date, "url": url,
            "tone_score": deep["tone_score"],
            "terms": deep["terms"], "topics": deep["topics"],
            "sha256": original.get("sha256", ""),
        }
        if is_new:
            lines.append(json.dumps({
                "checked_at": now, "event_id": event_id,
                "stage": "fed-direct", "url": url, "title": art["title"],
                "date": date, "source": "fed-direct",
                "axis": axis, "category": category,
                "status": "new-article", "relevance_score": score,
            }, ensure_ascii=False))
    state["seen_event_ids"] = seen_events[-800:]
    state["latest_date"] = latest_date
    state["baseline_done"] = True
    state["last_checked_at"] = now
    for legacy in ("seen_message_hashes", "latest_received_at"):
        state.pop(legacy, None)
    summary = {
        "status": "partial" if counts["unverified"] else "ok",
        "configured": True, "checked_at": now,
        "baseline": baseline, "latest_date": latest_date or None,
        "error": None, **counts,
    }
    articles.sort(key=lambda a: event_rank_key(a, now[:10]),
                  reverse=True)
    return articles[:12], summary, lines


def scan_fed_direct(data: dict, now: str, mode: str = "full") -> tuple:
    """Quét thẳng RSS + báo cáo gốc Fed công khai. Không Gmail,
    không Secret, không cấu hình. Một feed lỗi ghi lỗi riêng; chỉ
    khi mọi nguồn Fed đều lỗi mới là trạng thái error."""
    legacy = data.pop("fed_mail_state", None)
    state = data.setdefault(
        "fed_direct_state", legacy if isinstance(legacy, dict) else {})
    items, errors = [], []
    feeds_ok = 0
    feeds = FED_DIRECT_FEEDS if mode == "full" else [
        f for f in FED_DIRECT_FEEDS
        if "working papers" not in f[0] and "FEDS Notes" not in f[0]]
    for name, url in feeds:
        try:
            for item in parse_rss_items(fetch_text(url)):
                items.append({**item, "feed": name})
            feeds_ok += 1
        except Exception as exc:
            errors.append(f"{name}: {str(exc)[:120]}")
    reports_ok = 0
    # Lượt nhanh: báo cáo kỳ (H.4.1/Z.1/SLOOS...) chỉ đào ở quét
    # sâu; thông cáo/phát biểu/điều trần gốc vẫn bắt ngay 2 giờ/lượt.
    reports = FED_DIRECT_REPORTS if mode == "full" else []
    for category, title, url in reports:
        item_url = url
        resolver = FED_REPORT_INDEX_RESOLVERS.get(category)
        if resolver:
            # Trang cổng là chỉ mục: chỉ theo link kỳ mới nhất có
            # ngày; không tìm thấy kỳ cụ thể thì bỏ qua, không bao
            # giờ đưa chính trang cổng vào danh sách mục (5.6.5).
            try:
                raw = fetch_text(url)
                found = re.findall(resolver, raw, re.I)
                if not found:
                    errors.append(
                        f"{title}: trang cổng không có link kỳ cụ thể")
                    continue
                latest = max(found)
                if category == "beige_book":
                    item_url = ("https://www.federalreserve.gov/"
                                "monetarypolicy/beigebook"
                                f"{latest}-summary.htm")
                elif category == "scoos":
                    item_url = ("https://www.federalreserve.gov/data/"
                                f"scoos/scoos-{latest}.htm")
                else:
                    item_url = ("https://www.federalreserve.gov/data/"
                                f"sloos/sloos-{latest}.htm")
                reports_ok += 1
            except Exception as exc:
                errors.append(f"{title}: {str(exc)[:120]}")
                continue
        items.append({"title": title, "url": item_url, "date": "",
                      "excerpt": "", "feed": "Fed · báo cáo gốc",
                      "category_hint": category})
    if feeds_ok == 0 and reports_ok == 0 and not items:
        return [], {
            "status": "error", "configured": True, "checked_at": now,
            "baseline": not state.get("baseline_done"),
            "latest_date": state.get("latest_date"),
            "listed": 0, "matched": 0, "rejected": 0, "unverified": 0,
            "duplicates": 0, "new_count": 0, "unread_clean": 0,
            "feeds_ok": 0, "feeds_total": len(feeds),
            "error": "; ".join(errors[:3]) or "Không quét được Fed",
        }, []
    articles, summary, lines = process_fed_direct_items(
        items, state, now)
    summary["feeds_ok"] = feeds_ok
    summary["feeds_total"] = len(FED_DIRECT_FEEDS)
    if errors:
        summary["status"] = "partial"
        summary["error"] = "; ".join(errors[:3])
    return articles, summary, lines


def attach_fed_direct(data: dict, now: str, multi_matched: list,
                      multi_statuses: list, mode: str = "full") -> tuple:
    """Gộp Fed trực tiếp vào luồng ba trục: trùng sự kiện với RSS
    nông thì bản đã đọc sâu thắng, bản lan ghi spread."""
    direct_articles, summary, lines = scan_fed_direct(data, now, mode)
    before = len(multi_matched) + len(direct_articles)
    combined = dedupe_spread(list(multi_matched) + direct_articles)
    data["_funnel_fed_dedupe"] = before - len(combined)
    combined = [a for a in combined
                if not is_index_page(a.get("url", ""),
                                     a.get("title", ""))]
    combined.sort(key=lambda a: event_rank_key(a, now[:10]),
                  reverse=True)
    statuses = list(multi_statuses)
    statuses.append({
        "id": "fed-direct", "name": "Fed trực tiếp → văn bản gốc",
        "tier": 1, "axis": "policy",
        "url": "https://www.federalreserve.gov/",
        "ok": summary["status"] in ("ok", "partial"),
        "error": summary.get("error"),
        "listed": summary["listed"], "matched": summary["matched"],
        "matched_before_dedupe": summary["matched"],
        "new_count": summary["new_count"],
        "baseline": summary["baseline"],
        "latest_date": summary["latest_date"],
        "latest_title": None, "latest_matched_date":
            summary["latest_date"], "latest_matched_title": None,
        "axis_counts": {"data": 0, "policy": summary["matched"],
                        "expectation": 0},
        "filtered": summary.get("rejected", 0),
        "filtered_unread_clean": summary.get("unread_clean", 0),
        "filtered_index": 0, "filtered_old": 0,
        "filtered_ceremonial": 0, "filtered_low_relevance": 0,
        "capped_out": 0,
        "duplicates_merged": summary.get("duplicates", 0),
        "retained_in_store": 0,
        "retained_axis_counts": {
            "data": 0, "policy": 0, "expectation": 0},
    })
    return combined, statuses, list(UNSCANNED_SOURCES), summary, lines


_EVENT_STOP = {
    "ngan", "hang", "viet", "nam", "trung", "tam", "tai", "chinh",
    "quoc", "te", "bank", "federal", "reserve", "board", "announces",
    "thong", "bao", "quyet", "dinh", "chinh", "sach", "kinh",
    "thi", "truong", "dau", "tien", "von", "luat", "quy",
}


def _rare_tokens(title: str) -> set:
    return {w for w in title_fingerprint(title)
            if len(w) >= 6 and w not in _EVENT_STOP}


def _same_event(a: dict, b: dict) -> bool:
    """5.6.15 trùng theo SỰ KIỆN khi tiêu đề viết khác hẳn: cùng
    thực thể hiếm (vd techcombank) + cùng cụm chủ đề + ngày đăng
    cách nhau <=4 ngày + vân tay giao nhau >=0,22. Kho thật
    26/12: hai thẻ Techcombank VIFC (Báo Chính phủ + Thời báo
    Ngân hàng) là một sự kiện nhưng vân tay chỉ ~0,3 nên lọt."""
    ra, rb = _rare_tokens(a.get("title", "")), _rare_tokens(
        b.get("title", ""))
    if not (ra & rb):
        return False
    da, db = a.get("date") or "", b.get("date") or ""
    if da and db:
        gap = _days_between(min(da, db), max(da, db))
        if gap is None or gap > 4:
            return False
    fa, fb = title_fingerprint(a.get("title", "")), \
        title_fingerprint(b.get("title", ""))
    union = fa | fb
    return bool(union) and len(fa & fb) / len(union) >= 0.22


def is_sbv_original_url(url: str) -> bool:
    """5.6.22 link bài gốc NHNN: đúng tên miền sbv.gov.vn (kể cả
    www), đường link bài — không phải trang chủ/danh mục. Kho cũ
    đã có bài sbv.gov.vn mà thiếu origin/source_id nên app không
    hiện nhãn NHNN gốc; nhận diện theo link gốc thắng trường ghi
    kèm, gương ở tên miền khác không thành gốc."""
    try:
        parsed = urllib.parse.urlparse((url or "").strip())
    except ValueError:
        return False
    if parsed.netloc.lower() not in ("sbv.gov.vn", "www.sbv.gov.vn"):
        return False
    path = parsed.path.rstrip("/")
    return path not in ("", "/vi/tin-tuc-su-kien", "/tin-tuc-su-kien")


def sbv_origin_of(art: dict) -> str:
    if (is_sbv_original_url(art.get("url", ""))
            or art.get("origin") == "original"
            or art.get("source_id") == "sbv"):
        return "original"
    if art.get("origin") == "mirror" or art.get("mirror_of") == "sbv":
        return "mirror"
    return ""


def normalize_sbv_article(art: dict) -> dict:
    """Bài link sbv.gov.vn luôn thuộc nguồn NHNN trong kho (app
    đếm khu Việt Nam/ba trục đúng) kể cả mục cũ ghi thiếu/lệch
    source_id/tầng/trục; chỉ bổ sung phần thiếu, không đổi quét
    nguồn khác."""
    out = dict(art)
    out["origin"] = sbv_origin_of(out)
    nodes = out.get("spread_nodes")
    if isinstance(nodes, list):
        out["spread_nodes"] = [
            {**n, "origin": sbv_origin_of(
                {"url": n.get("url", ""), "origin": n.get("origin", "")})}
            if isinstance(n, dict) else n for n in nodes]
    if out["origin"] == "original":
        out["mirror_of"] = ""
        out["source_id"] = "sbv"
        out["source_name"] = "NHNN · tin điều hành/văn bản"
        if not out.get("source_tier"):
            out["source_tier"] = 1
        if not out.get("agency"):
            out["agency"] = "Ngân hàng Nhà nước"
        if not out.get("axis"):
            out["axis"] = "policy"
    return out


def dedupe_spread(items: list) -> list:
    """Trùng/xào nấu: cùng URL gốc/mã sự kiện hoặc vân tay tiêu đề
    gần nhau thì giữ một bản — bản Fed trực tiếp đọc sâu thắng RSS,
    còn lại bản tầng gốc nhất. Bản lan ghi ai lan + tiêu đề bị đổi,
    không thành mục riêng, không badge riêng. 5.6.13 truy phả từng
    mục: ghi thêm spread_nodes (tiêu đề/nguồn/tầng/ngày/link từng
    bản lan, tối đa 12) để app hiện nút lan đủ nguồn/ngày/link;
    kho cũ chỉ có tên nguồn + tiêu đề đổi, app ghi chưa có ngày/link."""
    items = [normalize_sbv_article(a) if isinstance(a, dict) else a
             for a in items]

    def richness(a):
        # 5.6.22 bản gốc NHNN thắng bản gương đăng lại.
        return (1 if (a.get("fed_direct") or a.get("fed_mail")) else 0,
                1 if sbv_origin_of(a) == "original" else 0,
                -a.get("source_tier", 9), a.get("relevance_score", 0))
    ordered = sorted(items, key=richness, reverse=True)
    kept = []
    for art in ordered:
        fp = title_fingerprint(art.get("title", ""))
        canon = canonical_fed_url(art.get("url", "")).split("?")[0]
        host = None
        for other in kept:
            if canon and canon == canonical_fed_url(
                    other.get("url", "")).split("?")[0]:
                host = other
                break
            if art.get("event_id") and \
                    art["event_id"] == other.get("event_id"):
                host = other
                break
            ofp = title_fingerprint(other.get("title", ""))
            union = fp | ofp
            if union and len(fp & ofp) / len(union) >= 0.55:
                host = other
                break
            if _same_event(art, other):
                host = other
                break
        if host is None:
            kept.append(art)
        else:
            host.setdefault("spread_sources", [])
            label = art.get("source_name", "")
            if label and art.get("source_id") != host.get("source_id") \
                    and label not in host["spread_sources"]:
                host["spread_sources"].append(label)
            if art.get("title") and art["title"] != host.get("title"):
                host.setdefault("spread_titles", [])
                if art["title"] not in host["spread_titles"]:
                    host["spread_titles"].append(art["title"][:200])
            host.setdefault("spread_nodes", [])
            if art.get("url") and len(host["spread_nodes"]) < 12 \
                    and all(n.get("url") != art["url"]
                            for n in host["spread_nodes"]):
                host["spread_nodes"].append({
                    "title": (art.get("title") or "")[:200],
                    "source_name": art.get("source_name", ""),
                    "source_tier": art.get("source_tier", 0),
                    "date": art.get("date", ""),
                    "url": art["url"],
                    "origin": sbv_origin_of(art),
                })
            host["dup_count"] = host.get("dup_count", 0) + 1
            # Trùng của sự kiện cũ không badge lại: chỉ khi mọi bản
            # đều mới đăng thật mới giữ cờ mới; giờ máy thấy giữ
            # mốc sớm nhất để ngày đăng/máy thấy không nhảy.
            host["is_new_publication"] = bool(
                host.get("is_new_publication")
                and art.get("is_new_publication"))
            host["silent_backfill"] = not host["is_new_publication"]
            detected = [x for x in (host.get("detected_at"),
                                    art.get("detected_at")) if x]
            if detected:
                host["detected_at"] = min(detected)
    return kept


def scan_multi_sources(data: dict, now: str, mode: str = "full") -> tuple:
    """Quét mọi nguồn ba trục; trả (mục đạt, trạng thái nguồn, dòng
    lịch sử). Một nguồn lỗi không hỏng cả lượt và không bị gọi là
    0 tin: trạng thái nguồn ghi ok/error riêng từng nguồn."""
    state = data.setdefault("scan_sources_state", {})
    results = {}

    def load(src):
        return src, fetch_source_items(src, mode)

    # 5.6.21 NHNN chỉ thử ở lượt sâu/chạy tay: lượt nhanh giữ
    # trạng thái lượt sâu gần nhất, không gọi sbv.gov.vn.
    to_load = [s for s in MULTI_SOURCES
               if not (mode == "fast" and s["id"] == "sbv")]
    with ThreadPoolExecutor(max_workers=6) as pool:
        futures = {pool.submit(load, s): s for s in to_load}
        for future, src in futures.items():
            try:
                _, items = future.result()
                results[src["id"]] = (items, None, None)
            except Exception as exc:
                results[src["id"]] = (
                    [], friendly_fetch_error(exc), exc)
    matched_all = []
    statuses = []
    lines = []
    funnel = {"listed": 0, "filtered": 0, "filtered_unread_clean": 0,
              "matched_before_dedupe": 0, "duplicates_merged": 0}
    for src in MULTI_SOURCES:
        if src["id"] not in results:
            # Lượt nhanh: NHNN không bị gọi; hiện trạng thái lượt
            # sâu gần nhất + cờ skipped_fast, gương vẫn quét.
            st = state.get(src["id"]) or {}
            prev = dict(st.get("last_status") or {})
            prev.update({
                "id": src["id"], "name": src["name"],
                "tier": src["tier"], "axis": src["axis"],
                "url": src["url"], "scan_mode": mode,
                "skipped_fast": True,
                "ok": bool(prev.get("ok")),
                "error": prev.get("error") or (
                    "Lượt nhanh không thử NHNN; chỉ lượt sâu "
                    "06:07/18:07 VN và chạy tay mới tải danh mục "
                    "gốc một lượt lịch sự"),
                "last_success_at": st.get("last_success_at"),
                "last_attempt_at": st.get("last_attempt_at"),
                "consecutive_failures": int(
                    st.get("consecutive_failures") or 0),
                "listed": prev.get("listed") or 0,
                "listed_checked": prev.get("listed_checked") or 0,
                "matched": prev.get("matched") or 0,
                "matched_before_dedupe":
                    prev.get("matched_before_dedupe") or 0,
                "new_count": 0,
                "baseline": bool(prev.get("baseline")),
                "latest_date": prev.get("latest_date"),
                "latest_title": prev.get("latest_title"),
                "latest_matched_date":
                    prev.get("latest_matched_date"),
                "latest_matched_title":
                    prev.get("latest_matched_title"),
                "axis_counts": prev.get("axis_counts") or {
                    "data": 0, "policy": 0, "expectation": 0},
                "capped_out": prev.get("capped_out") or 0,
                "duplicates_merged": 0,
                "retained_in_store": 0,
                "retained_axis_counts": {
                    "data": 0, "policy": 0, "expectation": 0},
                "http_status": prev.get("http_status"),
                "mirror_count": prev.get("mirror_count") or 0,
            })
            for key in ("filtered", "filtered_unread_clean",
                        "filtered_index", "filtered_old",
                        "filtered_ceremonial",
                        "filtered_low_relevance"):
                prev.setdefault(key, 0)
            statuses.append(prev)
            continue
        items, error, fetch_exc = results[src["id"]]
        if error is None and not items:
            # 5.6.10: NHNN liệt kê 0 mục lượt 15:57 25/12/2026 mà
            # báo ok/16-16 — trang nguồn không đọc được danh mục là
            # lỗi nguồn, không kết luận 0 tin.
            error = ("Liệt kê 0 mục — trang nguồn không đọc được "
                     "danh mục trong lượt này")
        st = state.get(src["id"]) or {}
        baseline = not st.get("seen_urls")
        seen = list(st.get("seen_urls") or [])
        prev_latest = st.get("latest_date") or ""
        matched = []
        new_count = 0
        detail_budget = 16 if mode == "full" else 8
        # NHNN: đoạn mở đầu danh mục là chính; thân bài gốc chỉ
        # tải tối đa 3 mục/lượt sâu khi chưa đọc sạch, giảm tải
        # sbv.gov.vn thay vì đốt 16 request như nguồn khác.
        body_budget = (3 if src["id"] == "sbv"
                       else 16 if mode == "full" else 8)
        # Danh mục lưu trữ khổng lồ (NY Fed 384 mục) không đốt lượt
        # nhanh: chỉ xét cửa sổ mới nhất. 5.6.15 phễu ghi listed
        # THẬT của nguồn, listed_checked là số thật sự xét — trước
        # đây listed bị cắt theo cửa sổ nên phễu thiếu mục.
        listed_true = len(items)
        if mode == "fast" and len(items) > 60:
            items = sorted(items, key=lambda x: x.get("date") or "",
                           reverse=True)[:60]
        diag = {
            "filtered": 0, "filtered_unread_clean": 0,
            "filtered_index": 0, "filtered_old": 0,
            "filtered_ceremonial": 0, "filtered_low_relevance": 0,
        }
        funnel["listed"] += listed_true
        # Cửa sổ tươi 120 ngày: kho lưu trữ NY Fed/BEA chứa nhiều
        # năm, mục cũ không phải sự thật mới. Luật sắp hiệu lực giữ
        # bất kể ngày đăng. Nguồn không ngày (danh mục hiện tại
        # NHNN/Công báo) giữ vì chính danh mục là hiện tại.
        cutoff = (datetime.fromisoformat(now.replace("Z", "+00:00"))
                  - timedelta(days=120)).date().isoformat()
        for raw_item in items:
            item_date = raw_item.get("date") or ""
            if is_index_page(raw_item.get("url", ""),
                             raw_item.get("title", "")):
                funnel["filtered"] += 1
                diag["filtered"] += 1
                diag["filtered_index"] += 1
                continue
            if item_date and item_date < cutoff and not has_future_milestone(
                    raw_item.get("law_status") or "",
                    raw_item.get("effective_date") or "",
                    raw_item.get("comments_close") or "", now[:10]):
                funnel["filtered"] += 1
                diag["filtered"] += 1
                diag["filtered_old"] += 1
                continue
            title = raw_item.get("title", "")
            excerpt = raw_item.get("excerpt", "")
            # Công báo: thuộc tính trang chi tiết là nguồn cấu trúc
            # cho ngày ban hành/hiệu lực/trích yếu. Chỉ tải khi tiêu
            # đề chạm tài chính/luật để không đốt request mọi văn bản.
            if src["id"] == "congbao" and detail_budget > 0 and any(
                    term in fold(title) for term in LAW_FINANCE_TERMS):
                detail_budget -= 1
                try:
                    detail = parse_congbao_detail(
                        fetch_text(raw_item["url"], timeout=12), title)
                    if detail:
                        raw_item = {**raw_item, **detail}
                        excerpt = raw_item.get("excerpt", "")
                except Exception:
                    pass
            haystack = fold(title + " " + excerpt)
            criteria = [name for name, keys in SCAN_CRITERIA.items()
                        if any(k in haystack for k in keys)]
            rel = assess_relevance(title, excerpt, criteria)
            score = rel["score"]
            # Nguồn gốc tầng 1 tự nó là tín hiệu: thông cáo Fed/SEC/
            # NHNN/Công báo chạm tài chính thì không bị chìm vì thiếu
            # từ khóa tiếng Việt; vẫn phải qua lọc lễ nghi/penalty.
            title_f = fold(title)
            # 5.6.10: boost tầng nguồn không hồi sinh mục đã bị
            # penalty nặng (dự toán nội bộ, học viện, bán lẻ...).
            hard_penalty = (rel.get("penalty_points") or 0) >= 16
            # 5.6.14 cổng trọng yếu: tầng nguồn chỉ là độ tin cậy,
            # không tự nâng tin rác thành Theo dõi. Nguồn gốc tầng 1
            # chạm tài chính ở tiêu đề được sàn 34 (vào danh sách
            # chính); báo tầng 2 phải tự có tín hiệu mạnh ở tiêu đề/
            # trích đoạn, không còn sàn 28 cho sản phẩm bán lẻ/PR.
            # 5.6.21 gương quyết định NHNN ở báo chính thức:
            # khi sbv.gov.vn chặn máy quét, bản gương là bản duy
            # nhất của mục quan trọng nên được sàn 34 như nguồn
            # gốc; lễ nghi/penalty nặng vẫn bị loại như thường.
            sbv_mirror = bool(
                src["id"] in ("baochinhphu", "thoibaonganhang",
                              "congbao")
                and "nhnn" in haystack and any(
                    t in haystack for t in (
                        "ban hanh", "chi dao", "dieu hanh",
                        "quyet dinh", "thong tu", "lai suat",
                        "tin dung", "ty gia")))
            if not rel["ceremonial"] and not hard_penalty and (
                    sbv_mirror or (src["tier"] == 1 and any(
                        t in title_f for t in LAW_FINANCE_TERMS))):
                score = max(score, 34)
            if rel["ceremonial"] or score < RELEVANCE_MAIN_MIN:
                funnel["filtered"] += 1
                diag["filtered"] += 1
                if rel["ceremonial"]:
                    diag["filtered_ceremonial"] += 1
                else:
                    diag["filtered_low_relevance"] += 1
                continue
            date = raw_item.get("date") or ""
            # 5.6.15: bài thứ hai cùng ngày với bài mới nhất trước
            # đó vẫn là mới thật nếu còn tươi <=3 ngày và URL chưa
            # thấy; bài tồn đọng cũ (ngày cũ) vẫn im lặng.
            age_days = _days_between(date, now[:10]) if date else None
            is_new = bool(not baseline and raw_item["url"] not in seen
                          and (not date or not prev_latest
                               or date > prev_latest
                               or (date == prev_latest
                                   and age_days is not None
                                   and 0 <= age_days <= 3)))
            law_status = normalize_law_status(
                law_status_of(raw_item, src),
                raw_item.get("effective_date") or "", now[:10])
            # 5.6.15: công bố số liệu gốc mới đăng thật = Đọc ngay
            # (badge), không kẹt Theo dõi như tin thường.
            if is_new and is_data_release(title):
                score = max(score, RELEVANCE_REPORT_MIN)
            score, gate_note = apply_event_gate(
                score, date, is_new, law_status,
                raw_item.get("effective_date") or "",
                raw_item.get("comments_close") or "", now[:10])
            if score < RELEVANCE_MAIN_MIN:
                funnel["filtered"] += 1
                diag["filtered"] += 1
                diag["filtered_old"] += 1
                continue
            # Cổng câu quyết định sạch (5.6.6): excerpt garbled/menu
            # thì tìm câu sạch trong nguyên văn; nguồn chỉ có tiêu
            # đề (NHNN/Công báo/NY Fed) thì tải thân bài gốc. Không
            # câu sạch -> ẩn mục, đếm tầng chưa đọc sạch.
            original = raw_item.get("original_excerpt") or excerpt
            fact = clean_decisive_sentence(excerpt)
            if not fact:
                body = decisive_sentences_of(original, limit=1)
                fact = body[0] if body else ""
            weak_data_fact = bool(
                fact and src["id"] == "nso"
                and not re.search(r"\d", fact))
            if (not fact or weak_data_fact) and body_budget > 0 and src["id"] in (
                    "sbv", "congbao", "nso", "baochinhphu",
                    "thoibaonganhang", "nyfed-news", "treasury-press",
                    "cftc-press"):
                body_budget -= 1
                try:
                    if src["id"] == "congbao" and detail_budget > 0:
                        detail_budget -= 1
                        detail = parse_congbao_detail(
                            fetch_text(raw_item["url"], timeout=12), title)
                        if detail:
                            raw_item = {**raw_item, **detail}
                            date = raw_item.get("date") or date
                            fact = clean_decisive_sentence(
                                raw_item.get("excerpt", ""))
                            original = raw_item.get(
                                "original_excerpt") or fact
                    if not fact:
                        body_text = fetch_article_body_text(
                            raw_item["url"])
                        body = decisive_sentences_of(body_text, limit=5)
                        if weak_data_fact:
                            body = [x for x in body
                                    if re.search(r"\d", x)] or body
                        if body:
                            fact = body[0]
                            original = clean_original_text(
                                body_text)[:2400] or fact
                except Exception:
                    pass
            if not fact:
                funnel["filtered"] += 1
                funnel["filtered_unread_clean"] += 1
                diag["filtered"] += 1
                diag["filtered_unread_clean"] += 1
                continue
            fact = re.sub(r"^\(Chinhphu\.vn\)\s*-\s*", "", fact)
            excerpt = fact
            original = clean_original_text(original)[:2400] or fact
            # Ngày hiệu lực/góp ý chỉ khi văn bản nói rõ; Federal
            # Register là nguồn cấu trúc effective_on của API gốc.
            if src["id"] == "federal-register":
                eff_date = raw_item.get("effective_date") or ""
                com_date = raw_item.get("comments_close") or ""
            else:
                eff_date, com_date = evidenced_milestones(
                    title + " " + fact + " " + original)
            if law_status == "upcoming" and not eff_date:
                law_status = "enacted"
            if is_new:
                new_count += 1
            art = {
                "title": title, "date": date, "url": raw_item["url"],
                "criteria": criteria,
                "cluster_id": cluster_for(criteria, haystack),
                "excerpt": excerpt,
                "original_excerpt": original[:2400],
                "original_lang": raw_item.get("original_lang") or (
                    "vi" if src["id"] in (
                        "sbv", "congbao", "nso", "baochinhphu",
                        "thoibaonganhang") else "en"),
                "relevance_score": score,
                "relevance_priority": (
                    "now" if score >= 55 else
                    "watch" if score >= RELEVANCE_MAIN_MIN
                    else "reference"),
                "relevance_reason": rel["reason"]
                + (f" {gate_note}" if gate_note else ""),
                "primary_topic": rel["primary_topic"],
                "source_id": src["id"], "source_name": src["name"],
                "source_tier": src["tier"],
                "agency": raw_item.get("agency") or src["agency"],
                "axis": classify_axis(raw_item, src),
                "law_status": law_status,
                "effective_date": eff_date,
                "comments_close": com_date,
                "detected_at": now, "baseline": baseline,
                "is_new_publication": is_new,
                "silent_backfill": not is_new,
                "spread_sources": [], "spread_nodes": [], "dup_count": 0,
                # Gương chính thức NHNN khi sbv.gov.vn chặn máy quét:
                # báo nhà nước dẫn quyết định NHNN, ghi rõ là gương,
                # không giả là đã quét trực tiếp NHNN.
                "mirror_of": "sbv" if sbv_mirror else "",
                # 5.6.21 gốc/gương rõ từng mục: bài sbv.gov.vn là
                # original; bản đăng lại quyết định NHNN là mirror.
                "origin": ("original" if src["id"] == "sbv"
                           else "mirror" if sbv_mirror
                           else ""),
            }
            art["rank_score"] = rank_score_of(art, now[:10])
            matched.append(art)
            if is_new and score >= RELEVANCE_REPORT_MIN:
                lines.append(json.dumps({
                    "checked_at": now, "event_id": art["cluster_id"],
                    "stage": "scan-multi", "url": art["url"],
                    "title": title, "date": date,
                    "source": src["id"], "axis": art["axis"],
                    "law_status": art["law_status"],
                    "status": "new-article",
                    "relevance_score": score,
                }, ensure_ascii=False))
        matched.sort(key=lambda a: event_rank_key(a, now[:10]),
                     reverse=True)
        capped_out = max(0, len(matched) - 12)
        funnel["matched_before_dedupe"] += len(matched[:12])
        funnel["filtered"] += capped_out
        funnel["capped_out"] = funnel.get("capped_out", 0) + capped_out
        diag["filtered"] += capped_out
        matched_all.extend(matched[:12])
        latest_matched = max(
            matched, key=lambda a: a.get("date") or "", default={})
        # Công báo: danh mục không ghi ngày, ngày ban hành nằm ở
        # thuộc tính trang chi tiết của mục khớp (5.6.8: trước đây
        # latest_date trống dù kho có văn bản ghi ngày rõ).
        latest_date = max(
            [prev_latest] + [i.get("date") or "" for i in items]
            + [a.get("date") or "" for a in matched])
        latest_item = max(
            items, key=lambda i: i.get("date") or "", default={})
        if not (latest_item.get("date") or "") and latest_matched:
            latest_item = latest_matched
        for raw_item in items:
            if raw_item["url"] not in seen:
                seen.append(raw_item["url"])
        failures = 0 if error is None else int(
            st.get("consecutive_failures") or 0) + 1
        last_success = now if error is None else st.get("last_success_at")
        state[src["id"]] = {
            "seen_urls": seen[-500:], "latest_date": latest_date,
            "last_checked_at": now,
            "last_attempt_at": now,
            "last_error": error,
            "last_success_at": last_success,
            "consecutive_failures": failures,
            "last_status": (state.get(src["id"]) or {}).get(
                "last_status"),
        }
        statuses.append({
            "id": src["id"], "name": src["name"], "tier": src["tier"],
            "axis": src["axis"], "url": src["url"],
            "ok": error is None, "error": error,
            "last_success_at": last_success,
            "consecutive_failures": failures,
            "scan_mode": mode,
            "listed": listed_true, "listed_checked": len(items),
            "matched": len(matched),
            "matched_before_dedupe": len(matched),
            "new_count": new_count, "baseline": baseline,
            "latest_date": latest_date or None,
            "latest_title": latest_item.get("title") or None,
            "latest_matched_date":
                latest_matched.get("date") or None,
            "latest_matched_title":
                latest_matched.get("title") or None,
            "axis_counts": {
                axis: sum(1 for a in matched
                          if a.get("axis") == axis)
                for axis in ("data", "policy", "expectation")},
            "capped_out": capped_out,
            "duplicates_merged": 0,
            "retained_in_store": 0,
            "retained_axis_counts": {
                "data": 0, "policy": 0, "expectation": 0},
            "skipped_fast": False,
            "last_attempt_at": now,
            "http_status": getattr(fetch_exc, "http_status", None),
            **diag,
        })
        # Giữ trạng thái lượt thật gần nhất để lượt nhanh (NHNN
        # không bị gọi) hiện đúng số lượt sâu, không hiện 0 giả.
        state[src["id"]]["last_status"] = {
            k: v for k, v in statuses[-1].items()
            if k not in ("retained_in_store",
                         "retained_axis_counts")}
    before_dedupe = len(matched_all)
    before_by_source = {}
    for art in matched_all:
        before_by_source[art.get("source_id")] = (
            before_by_source.get(art.get("source_id"), 0) + 1)
    matched_all = dedupe_spread(matched_all)
    after_by_source = {}
    for art in matched_all:
        after_by_source[art.get("source_id")] = (
            after_by_source.get(art.get("source_id"), 0) + 1)
    for status in statuses:
        if status["id"] == "sbv":
            status["mirror_count"] = sum(
                1 for a in matched_all if a.get("mirror_of") == "sbv")
        status["duplicates_merged"] = max(
            0, before_by_source.get(status["id"], 0)
            - after_by_source.get(status["id"], 0))
    funnel["duplicates_merged"] = before_dedupe - len(matched_all)
    data["_funnel_multi"] = funnel
    matched_all.sort(key=lambda a: event_rank_key(a, now[:10]),
                     reverse=True)
    return matched_all, statuses, lines



def clean_recent_articles_with_stats(prev_recent: list,
                                     now: str) -> tuple:
    """Thanh lọc kho cũ mỗi lượt (5.6.5 + cổng sạch 5.6.6): chỉ
    mục/menu, lễ nghi, cũ không mốc tương lai và mục chưa đọc
    sạch câu quyết định bị loại; fact garbled được thay bằng câu
    sạch còn lưu, ngày hiệu lực không bằng chứng bị bỏ. Trả
    (mục giữ lại, thống kê loại) cho phễu minh bạch."""
    today = now[:10]
    out = []
    stats = {"filtered": 0, "filtered_unread_clean": 0}
    for art in prev_recent or []:
        if not isinstance(art, dict) or not art.get("url"):
            stats["filtered"] += 1
            continue
        if is_index_page(art.get("url", ""), art.get("title", "")):
            stats["filtered"] += 1
            continue
        rel = assess_relevance(
            art.get("title", ""), art.get("excerpt", ""),
            art.get("criteria") or [])
        stored = art.get("relevance_score")
        # 5.6.10: điểm lưu sẵn không ghi đè chấm lại — mục cũ lọt
        # vì luật chấm cũ (luật hình sự, dự toán nội bộ, sandbox
        # đô thị) phải rời kho ở lượt thanh lọc này. Trần điểm =
        # chấm lại, hoặc boost tầng nguồn khi chạm tài chính thật
        # và không penalty nặng (gương đường quét mới).
        haystack = fold(art.get("title", "") + " "
                        + art.get("excerpt", "") + " "
                        + (art.get("original_excerpt") or ""))
        boost = 0
        if (rel.get("penalty_points") or 0) < 16 and (
                art.get("mirror_of") == "sbv"
                or sbv_origin_of(art) == "original"
                or ((art.get("source_tier") or 9) == 1 and any(
                    t in fold(art.get("title", ""))
                    for t in LAW_FINANCE_TERMS))):
            # Gương quyết định NHNN + bài gốc NHNN kho cũ giữ
            # sàn 34 như đường quét mới (5.6.21/5.6.22), không
            # bị thanh lọc kho cũ cắt mất.
            boost = 34
        ceiling = max(rel["score"], boost)
        score = min(stored, ceiling) \
            if isinstance(stored, (int, float)) else rel["score"]
        # 5.6.15: công bố số liệu gốc chấm lại theo luật mới được
        # nâng (điểm lưu cũ 34 phẳng không chặn), và mục số liệu
        # mới đăng thật giữ Đọc ngay trong cửa sổ cổng sự kiện.
        if is_data_release(art.get("title", "")):
            score = max(score, ceiling)
            if art.get("is_new_publication") and isinstance(
                    stored, (int, float)) and stored >= 55:
                score = max(score, 55)
        if rel["ceremonial"]:
            stats["filtered"] += 1
            continue
        fact = article_clean_fact(art)
        if not fact:
            stats["filtered"] += 1
            stats["filtered_unread_clean"] += 1
            continue
        # Mốc ngày chỉ giữ khi văn bản nói rõ (trừ Federal
        # Register cấu trúc); sắp hiệu lực suy diễn -> đã công bố.
        if art.get("source_id") == "federal-register":
            eff_date = art.get("effective_date") or ""
            com_date = art.get("comments_close") or ""
        else:
            deep = ((art.get("fed_direct") or art.get("fed_mail")
                     or {}).get("deep") or {})
            eff_date, com_date = evidenced_milestones(" ".join([
                art.get("title", ""), fact,
                art.get("original_excerpt") or "",
                deep.get("original_excerpt") or "",
                " ".join(deep.get("decisive_sentences") or []),
            ]))
        law_status = art.get("law_status") or ""
        if law_status == "upcoming" and not eff_date:
            law_status = "enacted"
        law_status = normalize_law_status(law_status, eff_date, today)
        score, gate_note = apply_event_gate(
            int(score), art.get("date") or "",
            bool(art.get("is_new_publication")
                 and art.get("detected_at") == now),
            law_status, eff_date, com_date, today)
        if score < RELEVANCE_MAIN_MIN:
            stats["filtered"] += 1
            continue
        if (art.get("silent_backfill")
                or art.get("is_new_publication") is False) \
                and not art.get("source_id"):
            stats["filtered"] += 1
            continue
        repaired = {
            **art,
            "excerpt": fact,
            "original_excerpt": clean_original_text(
                art.get("original_excerpt") or "")[:2400] or fact,
            "effective_date": eff_date,
            "comments_close": com_date,
            "relevance_score": score,
            "relevance_priority": (
                "now" if score >= 55 else
                "watch" if score >= RELEVANCE_MAIN_MIN
                else "reference"),
            "relevance_reason": (art.get("relevance_reason")
                                 or rel["reason"])
            + (f" {gate_note}" if gate_note
               and gate_note not in (art.get("relevance_reason") or "")
               else ""),
            "primary_topic": art.get("primary_topic")
            or rel["primary_topic"],
            "law_status": law_status,
            # 5.6.22 kho cũ chưa có origin: suy từ link gốc
            # sbv.gov.vn trước, rồi nguồn/gương đã ghi.
            "origin": sbv_origin_of(art),
        }
        repaired = normalize_sbv_article(repaired)
        fd = repaired.get("fed_direct") or repaired.get("fed_mail")
        if isinstance(fd, dict) and isinstance(fd.get("deep"), dict):
            deep = dict(fd["deep"])
            deep["fact"] = fact
            deep["decisive_sentences"] = [
                c for c in (clean_decisive_sentence(x) for x in
                            deep.get("decisive_sentences") or [])
                if c]
            deep["numbers_tables"] = [
                c for c in (clean_decisive_sentence(x) for x in
                            deep.get("numbers_tables") or []) if c]
            deep["effective_date"] = eff_date
            deep["comments_close"] = com_date
            deep["law_status"] = law_status
            deep["original_excerpt"] = clean_original_text(
                deep.get("original_excerpt") or "")[:2400]
            fd = dict(fd)
            fd["deep"] = deep
            if repaired.get("fed_direct"):
                repaired["fed_direct"] = fd
            else:
                repaired["fed_mail"] = fd
        out.append(repaired)
    out.sort(key=lambda a: event_rank_key(a, today), reverse=True)
    return out, stats


def clean_recent_articles(prev_recent: list, now: str) -> list:
    return clean_recent_articles_with_stats(prev_recent, now)[0]


ARCHIVE_CAP = 300
RECENT_MAX_AGE_DAYS = 60


def split_recent_archive(recent: list, prev_archive: list,
                         now: str) -> tuple:
    """5.6.15 kho hai tầng: danh sách chính chỉ mục <=60 ngày
    hoặc còn mốc luật tương lai; mục cũ hơn chuyển kho lưu trữ
    (tối đa 300, vẫn tìm bài cũ được, ghi rõ lưu trữ) thay vì
    chiếm chỗ mục mới hoặc bị trần 90 xóa mất. Truy phả/nút lan
    giữ nguyên trong mục lưu trữ. Mục lưu trữ không badge lại:
    cờ mới thật tắt khi rời danh sách chính."""
    today = now[:10]
    keep, aged = [], []
    for art in recent or []:
        age = _days_between(art.get("date") or "", today)
        future = has_future_milestone(
            art.get("law_status") or "",
            art.get("effective_date") or "",
            art.get("comments_close") or "", today)
        if future or age is None or age <= RECENT_MAX_AGE_DAYS:
            keep.append(art)
        else:
            aged.append({**art, "is_new_publication": False,
                         "silent_backfill": True,
                         "archived_at": now})
    pool = aged + [a for a in (prev_archive or [])
                   if isinstance(a, dict) and a.get("url")]
    pool = [a for a in pool
            if not is_index_page(a.get("url", ""), a.get("title", ""))
            and article_clean_fact(a)
            and (a.get("relevance_score") or 0) >= RELEVANCE_MAIN_MIN]
    archive = dedupe_spread(pool)
    archive.sort(key=lambda a: (a.get("date") or "",
                                a.get("rank_score") or 0),
                 reverse=True)
    for art in keep + archive:
        art["rank_score"] = rank_score_of(art, today)
    return keep, archive[:ARCHIVE_CAP]


def build_scan_funnel(data: dict, fed_direct: dict,
                      tapchi_listed: int, tapchi_matched: int,
                      matched_this_run: int,
                      recent_articles: list,
                      clean_stats: dict,
                      archive_articles: list = None) -> dict:
    """Phễu minh bạch từng tầng (5.6.6): tổng liệt kê theo nguồn,
    trùng/xào gộp, loại chỉ mục/lễ nghi/cũ/không đủ liên quan,
    trong đó chưa đọc sạch, đủ liên quan lượt này và trong kho."""
    multi = data.pop("_funnel_multi", {}) or {}
    fed_dedupe = data.pop("_funnel_fed_dedupe", 0) or 0
    listed = (multi.get("listed", 0)
              + (fed_direct.get("listed") or 0) + tapchi_listed)
    duplicates = (multi.get("duplicates_merged", 0) + fed_dedupe
                  + (fed_direct.get("duplicates") or 0))
    filtered = (multi.get("filtered", 0)
                + (fed_direct.get("rejected") or 0)
                + max(0, tapchi_listed - tapchi_matched)
                + (clean_stats.get("filtered") or 0))
    unread = (multi.get("filtered_unread_clean", 0)
              + (fed_direct.get("unread_clean") or 0)
              + (clean_stats.get("filtered_unread_clean") or 0))
    relevant_in_store = sum(
        1 for a in recent_articles
        if (a.get("relevance_score") or 0) >= RELEVANCE_MAIN_MIN
        and article_clean_fact(a))
    return {
        "listed_total": listed,
        "duplicates_merged": duplicates,
        "filtered_total": filtered,
        "filtered_index_ceremonial_old": max(
            0, filtered - unread),
        "filtered_unread_clean": unread,
        "relevant_matched_this_run": matched_this_run,
        "relevant_in_store": relevant_in_store,
        "archive_in_store": len(archive_articles or []),
        "capped_out": multi.get("capped_out", 0) or 0,
    }


def scan_new_articles(data: dict, now: str, mode: str = "full") -> tuple:
    """Quét bài mới; trả (số bài đạt tiêu chí vừa gắn, dòng history).

    Lần đầu sau nâng cấp (chưa có scan_seen_urls) là lượt nền:
    ghi nhận bài hiện có trên danh mục, không gọi tất cả là "bài
    mới đăng". Từ lượt sau, bài mới = link chưa từng thấy.
    """
    events = data.get("events", [])
    known = set(data.get("scan_seen_urls") or [])
    prev_scan = data.get("scan") if isinstance(data.get("scan"), dict) else {}
    baseline = not known
    for event in events:
        for node in event.get("provenance", []):
            if node.get("url"):
                known.add(node["url"])
    listed = {}
    pages_ok = 0
    page_errors = []

    def load_page(page):
        return page, article_links(fetch_text(page))

    # Song song có giới hạn: trang tạp chí chậm, quét tuần tự 9 trang
    # + 40 bài mất nhiều phút; 6 luồng vẫn lịch sự với nguồn.
    pages = SCAN_PAGES if mode == "full" else SCAN_PAGES[:1]
    with ThreadPoolExecutor(max_workers=6) as pool:
        futures = {pool.submit(load_page, p): p for p in pages}
        for future, page in futures.items():
            try:
                _, links = future.result()
                listed.update(links)
                pages_ok += 1
            except Exception as exc:  # một trang lỗi không hỏng cả lượt
                page_errors.append(f"{page}: {exc}")
    if pages_ok == 0:
        # Tạp chí lỗi không được nuốt cả kho: các nguồn ba trục còn
        # lại vẫn quét, lỗi ghi riêng từng nguồn, không gọi là 0 tin.
        multi_matched, multi_statuses, multi_lines = \
            scan_multi_sources(data, now, mode)
        multi_matched, multi_statuses, unscanned, fed_direct, \
            direct_lines = attach_fed_direct(
                data, now, multi_matched, multi_statuses, mode)
        multi_lines = multi_lines + direct_lines
        multi_fresh = [a for a in multi_matched
                       if a["is_new_publication"]][:30]
        prev_recent, clean_stats = \
            clean_recent_articles_with_stats(
                prev_scan.get("recent_articles") or [], now)
        recent_articles = merge_scan_recent(
            prev_recent,
            select_recent_fresh(multi_matched, multi_fresh))
        recent_articles, archive_articles = split_recent_archive(
            recent_articles,
            prev_scan.get("archive_articles") or [], now)
        multi_statuses = annotate_source_retention(
            multi_statuses, recent_articles)
        tapchi_error_status = {
            "id": "tapchinganhang", "name": "Tạp chí Ngân hàng",
            "tier": 2, "axis": "expectation",
            "url": "https://tapchinganhang.gov.vn/",
            "ok": False,
            "error": "; ".join(page_errors[:2]) or "Không tải được",
            "listed": 0, "matched": 0, "matched_before_dedupe": 0,
            "new_count": 0, "baseline": baseline,
            "latest_date": (prev_scan.get("latest_article") or {})
            .get("date"),
            "latest_title": (prev_scan.get("latest_article") or {})
            .get("title"),
            "latest_matched_date": None,
            "latest_matched_title": None,
            "axis_counts": {"data": 0, "policy": 0,
                            "expectation": 0},
            "filtered": 0, "filtered_unread_clean": 0,
            "filtered_index": 0, "filtered_old": 0,
            "filtered_ceremonial": 0,
            "filtered_low_relevance": 0, "capped_out": 0,
            "duplicates_merged": 0, "retained_in_store": 0,
            "retained_axis_counts": {
                "data": 0, "policy": 0, "expectation": 0},
        }
        annotate_source_retention(
            [tapchi_error_status], recent_articles)
        data["scan"] = {
            **prev_scan,
            "checked_at": now,
            "error": "Không tải được trang danh mục nào của "
                     "tapchinganhang.gov.vn trong lượt này: "
                     + "; ".join(page_errors[:3]),
            "message": "Tạp chí Ngân hàng lỗi lượt này; các nguồn "
                       "ba trục còn lại vẫn đã quét. Không kết luận "
                       "là không có bài mới ở nguồn lỗi.",
            "sources": multi_statuses + [tapchi_error_status],
            "unscanned_sources": unscanned,
            "sources_ok": sum(1 for x in multi_statuses if x["ok"]),
            "sources_total": len(multi_statuses) + 1,
            "multi_new_count": len(multi_fresh),
            "fed_direct": fed_direct,
            "axis_counts": {
                axis: sum(1 for a in multi_matched
                          if a["axis"] == axis
                          and (a.get("relevance_score") or 0)
                          >= RELEVANCE_MAIN_MIN)
                for axis in ("data", "policy", "expectation")},
            "law_upcoming_count": sum(
                1 for a in multi_matched
                if has_future_milestone(
                    a.get("law_status") or "",
                    a.get("effective_date") or "",
                    a.get("comments_close") or "", now[:10])),
            "new_articles": multi_fresh,
            "important_new_count": sum(
                1 for a in multi_fresh
                if a.get("relevance_score", 0) >= RELEVANCE_REPORT_MIN),
            "recent_articles": recent_articles,
            "archive_articles": archive_articles,
            "funnel": build_scan_funnel(
                data, fed_direct, 0, 0, len(multi_matched),
                recent_articles, clean_stats, archive_articles),
            "scan_version": 12,
        "scan_mode": mode,
        }
        return 0, multi_lines
    unseen = [u for u in listed if u not in known]
    # Lượt nền kéo dài tới khi tồn đọng về 0, bất kể còn ít hơn
    # trần tải một lượt (lỗi 21/12/2026: tồn đọng 35 <= 40 bị gọi
    # sai thành 35 bài mới). Lượt nền chỉ kết thúc ở lượt không
    # còn bài chưa ghi nhận; bài trong lượt nền luôn im lặng.
    if prev_scan.get("baseline") and unseen:
        baseline = True
    elif prev_scan.get("baseline") and not unseen:
        baseline = False
    unseen.sort(
        key=lambda u: int(re.search(r"-(\d+)\.html$", u).group(1)),
        reverse=True)
    # 5.6.7: không có bài chưa thấy không còn đồng nghĩa Tạp chí
    # biến mất khỏi kho. Kiểm thêm tối đa 12 bài mới nhất đã biết
    # để giữ mục trọng yếu gần nhất; chúng là nền/lưu trữ im lặng,
    # không badge, không gọi là mới đăng.
    archive_urls = []
    if mode == "full" and len(unseen) < 12:
        known_listed = [u for u in listed if u not in unseen]
        known_listed.sort(
            key=lambda u: int(
                re.search(r"-(\d+)\.html$", u).group(1)),
            reverse=True)
        archive_urls = known_listed[:12 - len(unseen)]
    fetch_urls = unseen[:SCAN_MAX_FETCH] + archive_urls
    fetched = []
    with ThreadPoolExecutor(max_workers=6) as pool:
        futures = {
            pool.submit(article_meta, url, listed.get(url, "")): url
            for url in fetch_urls
        }
        for future in futures:
            try:
                fetched.append(future.result())
            except Exception:
                continue  # chưa thấy thật: để lượt sau thử lại
    seen = list(data.get("scan_seen_urls") or [])
    for art in fetched:
        if art["url"] not in seen:
            seen.append(art["url"])
    data["scan_seen_urls"] = seen[-SCAN_SEEN_CAP:]
    # Bài mới nhất TRƯỚC lượt này: mốc phân biệt bài mới thật với
    # bài cũ tồn đọng, kể cả khi trạng thái cũ đã lỡ hết nền.
    prev_latest_date = (prev_scan.get("latest_article") or {}).get("date") or ""
    if not prev_latest_date:
        for event in events:
            for node in event.get("provenance", []):
                if "tapchinganhang.gov.vn" not in (node.get("url") or ""):
                    continue
                m = re.search(r"(\d{2})/(\d{2})/(\d{4})",
                              node.get("time") or "")
                if m:
                    cand = f"{m.group(3)}-{m.group(2)}-{m.group(1)}"
                    if cand > prev_latest_date:
                        prev_latest_date = cand
    fetched = classify_scan_articles(fetched, baseline,
                                     prev_latest_date, now[:10])
    unseen_set = set(unseen)
    fetched_unseen = sum(1 for a in fetched if a["url"] in unseen_set)
    pending_after = max(0, len(unseen) - fetched_unseen)
    # Nền hoàn tất khi không còn bài chưa ghi nhận sau lượt này;
    # bài của chính lượt nền vẫn im lặng, lượt sau mới tính mới.
    baseline_complete = pending_after == 0
    new_publications = [a for a in fetched if a["is_new_publication"]]
    silent_backfill = [a for a in fetched if a["silent_backfill"]]

    # Bài mới nhất trên tạp chí: xét bài vừa tải, kết quả quét
    # trước và ngày các nút truy phả tapchinganhang đã biết.
    latest = prev_scan.get("latest_article") or {}
    candidates = [a for a in fetched if a["date"]]
    for event in events:
        for node in event.get("provenance", []):
            if "tapchinganhang.gov.vn" not in (node.get("url") or ""):
                continue
            m = re.search(r"(\d{2})/(\d{2})/(\d{4})",
                          node.get("time") or "")
            if m:
                candidates.append({
                    "url": node["url"], "title": node.get("title", ""),
                    "date": f"{m.group(3)}-{m.group(2)}-{m.group(1)}",
                })
    for art in candidates:
        if art["date"] > (latest.get("date") or ""):
            latest = {"title": art["title"], "date": art["date"],
                      "url": art["url"]}

    matched = [a for a in fetched
               if a["criteria"] and not a.get("ceremonial")
               and a.get("relevance_score", 0) >= RELEVANCE_MAIN_MIN
               and article_clean_fact(a)]
    matched.sort(key=lambda a: (a.get("relevance_score", 0),
                                a["date"]), reverse=True)
    matched_new = [a for a in matched if a["is_new_publication"]]
    matched_backfill = [a for a in matched if a["silent_backfill"]]
    by_id = {e.get("id"): e for e in events}
    attached = 0
    lines = []
    for art in matched[:SCAN_MAX_ATTACH]:
        event = by_id.get(art["cluster_id"])
        if not event:
            continue
        if any(n.get("url") == art["url"]
               for n in event.get("provenance", [])):
            continue
        event.setdefault("provenance", []).append({
            "stage": "scan",
            "time": ddmmyyyy(art["date"]) if art["date"] else "chưa rõ ngày",
            "actor": "Quét tự động — Tạp chí Ngân hàng",
            "title": art["title"],
            "url": art["url"],
            "phrase": ", ".join(art["criteria"])
            + f" · liên quan {art.get('relevance_score', 0)}/100",
            "change": "Bài đủ liên quan phát hiện khi quét "
                      "tapchinganhang.gov.vn; chưa phân tích ẩn ý, "
                      "chờ đọc sâu nếu cụm dày lên.",
            "reliability": "Tầng 2 — tạp chí ngành NHNN, metadata "
                           "quét tự động (tiêu đề/ngày/trích đoạn).",
            "limit": "Chưa đo đăng lại ngoài tạp chí (B) cho bài "
                     "này; không tự đổi verdict, 3 đèn hay tỷ trọng.",
            "excerpt": art["excerpt"],
        })
        event.setdefault("timeline", []).append({
            "date": ddmmyyyy(art["date"]) if art["date"] else "chưa rõ ngày",
            "stage": "Bài mới" if art["is_new_publication"]
                     else "Ghi nhận bổ sung",
            "label": art["title"][:160],
            "detail": "Quét tự động phát hiện; chạm tiêu chí "
                      + ", ".join(art["criteria"])
                      + ". Chưa phân tích ẩn ý.",
        })
        attached += 1
        lines.append(json.dumps({
            "checked_at": now, "event_id": art["cluster_id"],
            "stage": "scan", "url": art["url"], "title": art["title"],
            "date": art["date"], "criteria": art["criteria"],
            "status": "new-article" if art["is_new_publication"]
                      else "backfill-article",
            "is_new_publication": art["is_new_publication"],
            "silent_backfill": art["silent_backfill"],
            "excerpt": art["excerpt"],
            "relevance_score": art.get("relevance_score"),
            "relevance_priority": art.get("relevance_priority"),
            "relevance_reason": art.get("relevance_reason"),
        }, ensure_ascii=False))

    latest_text = ddmmyyyy(latest.get("date") or "") or "chưa rõ"
    if baseline:
        message = (
            f"Lượt quét nền {vn_stamp(now)} giờ VN: ghi nhận "
            f"{len(listed)} bài trên trang danh mục, "
            f"{len(matched)} bài đủ liên quan chưa có trong kho"
            + (f", đã gắn {attached} bài vào cụm" if attached else "")
            + (f"; còn {pending_after} bài cũ chờ ghi nhận ở lượt sau, "
               "vẫn là lượt nền" if pending_after
               else "; tồn đọng đã về 0, nền hoàn tất từ lượt sau")
            + f"; bài mới nhất trên tạp chí ngày {latest_text}. "
            "Bài trong lượt nền không tính bài mới, không badge/thông báo.")
    elif new_publications:
        message = (
            f"Đã quét {vn_stamp(now)} giờ VN: {len(new_publications)} bài "
            "đăng mới hơn bài mới nhất trước đó"
            + (f", {len(matched_new)} bài đủ liên quan" if matched_new
               else ", chưa bài nào đủ liên quan")
            + (f"; ghi nhận bổ sung im lặng {len(silent_backfill)} bài cũ"
               if silent_backfill else "")
            + f"; bài mới nhất trên tạp chí ngày {latest_text}.")
    else:
        message = (
            f"Đã quét tapchinganhang.gov.vn {vn_stamp(now)} giờ VN: "
            "0 bài đăng mới hơn bài mới nhất trước đó"
            + (f"; ghi nhận bổ sung im lặng {len(silent_backfill)} bài cũ "
               "chưa thấy, không tính bài mới" if silent_backfill else "")
            + (f"; còn {pending_after} bài chưa ghi nhận, lượt sau quét tiếp"
               if pending_after else "")
            + f"; bài mới nhất trên tạp chí ngày {latest_text} — tạp chí "
            "đăng theo số, không phải kho chết.")
    # Báo cáo bài mới cho app (5.4.6): mỗi bài đạt tiêu chí mang giờ
    # phát hiện + cờ lượt nền; danh sách gần nhất tích lũy qua các
    # lượt để badge/báo cáo chưa đọc không mất khi app đóng vài
    # lượt. cluster_attached cho app nói cụm nào vừa dày bài
    # (tăng tốc gieo bài) so với lượt trước.
    # Quét đa nguồn ba trục (5.5.9) cùng lượt: Fed/SEC/BEA/NY Fed/
    # BIS/Federal Register + NHNN/Công báo/Thống kê/Báo Chính phủ/
    # Thời báo Ngân hàng. Bài mới thật của mọi nguồn vào cùng báo
    # cáo/badge; mục nền/current của nguồn mới hiện trong ba trục
    # nhưng im lặng, không badge.
    multi_matched, multi_statuses, multi_lines = \
        scan_multi_sources(data, now, mode)
    multi_matched, multi_statuses, unscanned, fed_direct, direct_lines = \
        attach_fed_direct(data, now, multi_matched, multi_statuses, mode)
    lines.extend(multi_lines)
    lines.extend(direct_lines)
    multi_new = [a for a in multi_matched if a["is_new_publication"]]
    tapchi_src = {"axis": "expectation"}
    fresh_report = [{
        "title": a["title"], "date": a["date"], "url": a["url"],
        "criteria": a["criteria"], "cluster_id": a["cluster_id"],
        "excerpt": a.get("excerpt", ""),
        "original_excerpt": a.get("original_excerpt", ""),
        "original_lang": "vi",
        "detected_at": now,
        "baseline": baseline or not a.get("is_new_publication"),
        "relevance_score": a.get("relevance_score"),
        "relevance_priority": a.get("relevance_priority"),
        "relevance_reason": a.get("relevance_reason"),
        "primary_topic": a.get("primary_topic"),
        "is_new_publication": bool(a.get("is_new_publication")),
        "silent_backfill": not bool(a.get("is_new_publication")),
        "source_id": "tapchinganhang",
        "source_name": "Tạp chí Ngân hàng", "source_tier": 2,
        "agency": "Tạp chí Ngân hàng (NHNN)",
        "axis": classify_axis(a, tapchi_src),
        "law_status": law_status_of(a, {"id": "tapchinganhang"}),
        "effective_date": "", "comments_close": "",
        "spread_sources": [], "spread_nodes": [], "dup_count": 0,
    } for a in matched[:20]] + multi_new[:30]
    # Kho cũ thanh lọc qua cổng sự kiện (5.6.5): chỉ mục/menu và
    # mục cũ không mốc tương lai rời kho, không tích lũy rác.
    prev_recent, clean_stats = clean_recent_articles_with_stats(
        prev_scan.get("recent_articles") or [], now)
    recent_articles = merge_scan_recent(
        prev_recent,
        select_recent_fresh(multi_matched, fresh_report))
    recent_articles, archive_articles = split_recent_archive(
        recent_articles, prev_scan.get("archive_articles") or [], now)
    failed_sources = [x["name"] for x in multi_statuses if not x["ok"]]
    direct_text = (
        f" Fed trực tiếp lỗi: {fed_direct.get('error') or 'không rõ'} "
        "(không kết luận 0 tin)."
        if fed_direct["status"] == "error" else
        f" Fed trực tiếp: {fed_direct['matched']} mục đọc sâu từ văn "
        f"bản gốc, {fed_direct['new_count']} mới thật, "
        f"{fed_direct['rejected']} loại "
        f"(enforcement/hành chính/không chính sách), "
        f"{fed_direct['unverified']} chưa tải được gốc, "
        f"{fed_direct['duplicates']} trùng"
        + ("; lượt nền im lặng." if fed_direct["baseline"] else "."))
    message += (
        f" Ba trục: quét {sum(1 for x in multi_statuses if x['ok']) + 1}"
        f"/{len(multi_statuses) + 1} nguồn trực tiếp, "
        f"{len(multi_new)} mục mới thật ngoài tạp chí"
        + (f"; nguồn lỗi: {', '.join(failed_sources)} "
           "(không kết luận 0 tin ở nguồn lỗi)" if failed_sources else "")
        + "." + direct_text)
    cluster_attached = {}
    for a in matched_new[:SCAN_MAX_ATTACH]:
        if a["cluster_id"]:
            cluster_attached[a["cluster_id"]] = (
                cluster_attached.get(a["cluster_id"], 0) + 1)
    tapchi_checked = len(fetched)
    tapchi_unread = sum(
        1 for a in fetched
        if a.get("criteria") and not a.get("ceremonial")
        and a.get("relevance_score", 0) >= RELEVANCE_MAIN_MIN
        and not article_clean_fact(a))
    tapchi_ceremonial = sum(
        1 for a in fetched if a.get("ceremonial"))
    tapchi_low = max(
        0, tapchi_checked - len(matched) - tapchi_unread
        - tapchi_ceremonial)
    tapchi_latest_matched = max(
        matched, key=lambda a: a.get("date") or "", default={})
    tapchi_status = {
        "id": "tapchinganhang", "name": "Tạp chí Ngân hàng",
        "tier": 2, "axis": "expectation",
        "url": "https://tapchinganhang.gov.vn/",
        "ok": pages_ok > 0,
        "error": "; ".join(page_errors[:2]) or None,
        "listed": len(listed), "matched": len(matched),
        "matched_before_dedupe": len(matched),
        "new_count": len(matched_new), "baseline": baseline,
        "latest_date": latest.get("date") or None,
        "latest_title": latest.get("title") or None,
        "latest_matched_date":
            tapchi_latest_matched.get("date") or None,
        "latest_matched_title":
            tapchi_latest_matched.get("title") or None,
        "axis_counts": {
            axis: sum(1 for a in fresh_report
                      if a.get("source_id") == "tapchinganhang"
                      and a.get("axis") == axis)
            for axis in ("data", "policy", "expectation")},
        "filtered": max(0, len(listed) - len(matched)),
        "filtered_unread_clean": tapchi_unread,
        "filtered_index": 0, "filtered_old": 0,
        "filtered_ceremonial": tapchi_ceremonial,
        "filtered_low_relevance": tapchi_low,
        "capped_out": max(0, len(matched) - 20),
        "duplicates_merged": 0,
        "retained_in_store": 0,
        "retained_axis_counts": {
            "data": 0, "policy": 0, "expectation": 0},
        "archive_checked": len(archive_urls),
        "checked_articles": tapchi_checked,
    }
    multi_statuses = annotate_source_retention(
        multi_statuses, recent_articles)
    annotate_source_retention([tapchi_status], recent_articles)
    data["scan"] = {
        "checked_at": now,
        "source": "tapchinganhang.gov.vn",
        "pages_ok": pages_ok,
        "pages_total": len(pages),
        "page_errors": page_errors[:3],
        "articles_listed": len(listed),
        "baseline": baseline,
        "baseline_complete": baseline_complete,
        "baseline_pending_count": pending_after if baseline else 0,
        "prev_latest_article_date": prev_latest_date or None,
        "new_count": None if baseline else len(new_publications),
        "new_publication_count": len(new_publications),
        "silent_backfill_count": len(silent_backfill),
        "matched_count": len(matched),
        "new_matched_count": len(matched_new),
        "matched_backfill_count": len(matched_backfill),
        "attached_count": attached,
        "pending_count": pending_after,
        "latest_article": latest or None,
        "new_articles": fresh_report,
        "important_new_count": sum(
            1 for a in fresh_report
            if a.get("relevance_score", 0) >= RELEVANCE_REPORT_MIN),
        "recent_articles": recent_articles,
        "archive_articles": archive_articles,
        "funnel": build_scan_funnel(
            data, fed_direct, len(listed), len(matched),
            len(multi_matched) + len(matched),
            recent_articles, clean_stats, archive_articles),
        "relevance_version": 4,
        "scan_version": 12,
        "scan_mode": mode,
        "fed_direct": fed_direct,
        "sources": multi_statuses + [tapchi_status],
        "unscanned_sources": unscanned,
        "sources_ok": sum(1 for x in multi_statuses if x["ok"])
        + (1 if pages_ok > 0 else 0),
        "sources_total": len(multi_statuses) + 1,
        "multi_new_count": len(multi_new),
        # 5.6.10: gồm cả mục Tạp chí khớp lượt này (trước đây thiếu
        # 1, tổng ba trục 66 ≠ 67 đủ liên quan).
        "axis_counts": {
            axis: sum(1 for a in multi_matched
                      if a["axis"] == axis
                      and (a.get("relevance_score") or 0)
                      >= RELEVANCE_MAIN_MIN)
            + sum(1 for a in fresh_report
                  if a.get("source_id") == "tapchinganhang"
                  and a.get("axis") == axis
                  and (a.get("relevance_score") or 0)
                  >= RELEVANCE_MAIN_MIN)
            for axis in ("data", "policy", "expectation")},
        "law_upcoming_count": sum(
            1 for a in multi_matched
            if has_future_milestone(
                a.get("law_status") or "",
                a.get("effective_date") or "",
                a.get("comments_close") or "", now[:10])),
        "cluster_attached": cluster_attached,
        "prev_matched_count": prev_scan.get("matched_count"),
        "prev_new_count": prev_scan.get("new_count"),
        "prev_checked_at": prev_scan.get("checked_at"),
        "message": message,
    }
    return attached, lines


def main(argv: list[str]) -> int:
    seed_only = argv == ["--seed-only"]
    if argv and not seed_only:
        print("Cách dùng: python3 narrative.py [--seed-only]", file=sys.stderr)
        return 2
    now = datetime.now(timezone.utc).isoformat()
    data, seeded = load_or_seed(now)
    events = data.get("events", [])
    nodes = sum(len(e.get("provenance", [])) for e in events)
    if seed_only:
        print(f"narrative-history: {'đã tự sinh' if seeded else 'đã có sẵn'} "
              f"data/narrative/events.json ({len(events)} sự kiện, {nodes} nút) "
              f"+ history.jsonl")
        return 0
    changed = 0
    lines = []
    for event in events:
        for node in event.get("provenance", []):
            url = node.get("url")
            if not url:
                continue
            try:
                req = urllib.request.Request(url, headers=UA)
                with urllib.request.urlopen(req, timeout=30) as res:
                    raw = res.read(2_000_000).decode("utf-8", "ignore")
                text = normalize(raw)
                digest = hashlib.sha256(hashable(text).encode()).hexdigest()
                title = title_of(raw)
                status = "ok"
            except Exception as exc:  # ghi lỗi, giữ hash/lịch sử cũ
                digest, title, text, status = "", "", "", f"error: {exc}"
            if status == "ok":
                node_changed = node.get("sha256") != digest \
                    or node.get("seen_title") != title \
                    or node.get("last_status") != "ok"
                if node_changed:
                    node["sha256"] = digest
                    node["seen_title"] = title
                    node["excerpt"] = text[:280]
            else:
                node_changed = node.get("last_status") != status
            node["last_status"] = status
            if not node_changed:
                continue
            # Chỉ nút đổi mới cập nhật mốc: file không churn mỗi lượt.
            node["last_checked_at"] = now
            lines.append(json.dumps({
                "checked_at": now, "event_id": event.get("id"),
                "stage": node.get("stage"), "url": url,
                "title": title, "sha256": digest, "status": status,
                "excerpt": text[:280],
            }, ensure_ascii=False))
            changed += 1
    # Quét bài mới thật (5.4.6): không có bước này kho chỉ băm lại
    # link cũ và tab Thông tin đứng yên ở bản đo hạt giống.
    scan_attached, scan_lines = scan_new_articles(data, now, scan_mode(now))
    lines.extend(scan_lines)
    scan = data.get("scan") or {}
    # Nhịp kiểm tra mỗi lượt chạy thật: app chấm Tươi/Đang chờ/Quá
    # hạn theo mốc này. Nội dung không đổi thì generated_at và
    # history.jsonl giữ nguyên, chỉ last_checked_at tiến lên.
    data["last_checked_at"] = now
    if seeded or changed or scan_attached or scan.get("baseline") \
            or (scan.get("matched_count") or 0) > 0:
        data["generated_at"] = now
    write_events(data)
    if lines:
        with open(HISTORY, "a", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")
    print(f"narrative-history: {'tự sinh events.json + ' if seeded else ''}"
          f"{len(events)} sự kiện, {changed} nút đổi/lỗi mới, "
          f"quét bài mới: {scan.get('message', 'không có kết quả')}, "
          f"ghi {len(lines)} dòng lịch sử, nhịp kiểm tra {now}"
          f"{'' if seeded or changed or scan_attached else '; nội dung cụm không đổi'}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
