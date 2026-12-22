#!/usr/bin/env python3
"""Kho lịch sử narrative trên GitHub (5.4.6: quét bài mới thật).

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
chấm tuổi kho theo lịch 06:17/18:17 giờ VN và tự kích hoạt lại khi
quá hạn — không có nhịp này, kho không đổi trông quá hạn giả.
generated_at chỉ đổi khi gieo hạt/nội dung kho đổi. Commit nhịp
kiểm tra 2 lần/ngày là diff một dòng, đổi lại kho bền như snapshot.
KHÔNG lưu toàn văn bài báo: chỉ metadata + hash + trích đoạn
ngắn (<=280 ký tự). Git tự giữ mọi phiên bản để so sánh hai mốc và
chấm đúng/sai. Lỗi tải một link chỉ ghi trạng thái lỗi, giữ hash cũ,
không làm hỏng snapshot 115 mục.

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
from concurrent.futures import ThreadPoolExecutor
import urllib.request
from datetime import datetime, timedelta, timezone

ROOT = os.path.dirname(os.path.abspath(__file__))
NARRATIVE_DIR = os.path.join(ROOT, "data", "narrative")
EVENTS = os.path.join(NARRATIVE_DIR, "events.json")
HISTORY = os.path.join(NARRATIVE_DIR, "history.jsonl")
UA = {"User-Agent": "Mozilla/5.0 (narrative-history; metadata only)"}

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
     "role": "Chuỗi số Mỹ app đang dùng qua snapshot GitHub 115 mục",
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
     "label": "Đèn Plumbing từ snapshot 115 mục",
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
     "title": "Số plumbing gốc trong snapshot GitHub 115 mục: SOFR, repo, dealer, dự trữ, TGA",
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
    text = re.sub(r"(?is)<(script|style).*?</\1>", " ", raw)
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
                                    "vifc", "sandbox"],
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
    "cuoc thi viet", "thu cam on",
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
     ["trung tam tai chinh quoc te", "vifc", "sandbox",
      "dong von toan cau"]),
    ("Tài sản số", "thí điểm tài sản mã hóa/stablecoin/CBDC",
     ["thi diem thi truong tai san ma hoa", "tai san ma hoa",
      "stablecoin", "cbdc", "tien ma hoa", "tai san so"]),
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
]
RELEVANCE_MAIN_MIN = 20
RELEVANCE_REPORT_MIN = 28


def assess_relevance(title: str, excerpt: str, criteria: list) -> dict:
    """Điểm 0..100 + ưu tiên + lý do, gương của narrativeStore.ts."""
    title_f = fold(title or "")
    excerpt_f = fold(excerpt or "")
    if any(t in title_f or t in excerpt_f for t in CEREMONIAL_TERMS):
        return {"score": 0, "priority": "reference",
                "primary_topic": "Lễ nghi", "ceremonial": True,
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
    score = max(0, min(100, score))
    priority = ("now" if score >= 55 else
                "watch" if score >= RELEVANCE_REPORT_MIN else "reference")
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
    }

SCAN_MAX_FETCH = int(os.environ.get("NARRATIVE_SCAN_MAX", "40"))
SCAN_MAX_ATTACH = 20
SCAN_SEEN_CAP = 800


def fold(text: str) -> str:
    """Bỏ dấu tiếng Việt để khớp tiêu chí với slug/tiêu đề."""
    text = unicodedata.normalize("NFD", text.lower())
    text = "".join(c for c in text if unicodedata.category(c) != "Mn")
    return text.replace("đ", "d")


def fetch_text(url: str, timeout: int = 25) -> str:
    req = urllib.request.Request(url, headers=UA)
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


SCAN_RECENT_CAP = 30


def merge_scan_recent(existing: list, fresh: list,
                      cap: int = SCAN_RECENT_CAP) -> list:
    """Gộp báo cáo bài đạt tiêu chí gần nhất (5.4.6): bài mới phát
    hiện đứng trước, trùng URL giữ bản phát hiện đầu tiên, trần 30
    bài để app hiện báo cáo chưa đọc kể cả khi người dùng không mở
    app vài lượt quét. Hàm thuần để kiểm chứng bằng fixture."""
    existing_by_url = {
        a.get("url"): a for a in (existing or [])
        if isinstance(a, dict) and a.get("url")}
    out = []
    seen_urls = set()
    for art in list(fresh) + list(existing or []):
        if not isinstance(art, dict):
            continue
        url = art.get("url") or ""
        if not url or url in seen_urls:
            continue
        seen_urls.add(url)
        # Trùng URL: giữ bản phát hiện đầu tiên (giờ phát hiện gốc).
        out.append(existing_by_url.get(url, art))
        if len(out) >= cap:
            break
    return out


def classify_scan_articles(fetched: list, baseline_active: bool,
                           prev_latest_date: str) -> list:
    """Phân loại bài vừa tải: chỉ bài đăng mới hơn bài mới nhất
    trước đó, ngoài lượt nền, mới là bài mới thật (badge/thông
    báo). Bài cũ chưa thấy, bài không rõ ngày và mọi bài trong
    lượt nền là ghi nhận bổ sung im lặng (5.5.0)."""
    out = []
    for art in fetched:
        date = art.get("date") or ""
        is_new = bool(
            not baseline_active and date
            and (not prev_latest_date or date > prev_latest_date))
        out.append({**art, "is_new_publication": is_new,
                    "silent_backfill": not is_new})
    return out


def scan_new_articles(data: dict, now: str) -> tuple:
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
    with ThreadPoolExecutor(max_workers=6) as pool:
        futures = {pool.submit(load_page, p): p for p in SCAN_PAGES}
        for future, page in futures.items():
            try:
                _, links = future.result()
                listed.update(links)
                pages_ok += 1
            except Exception as exc:  # một trang lỗi không hỏng cả lượt
                page_errors.append(f"{page}: {exc}")
    if pages_ok == 0:
        data["scan"] = {
            **prev_scan,
            "checked_at": now,
            "error": "Không tải được trang danh mục nào của "
                     "tapchinganhang.gov.vn trong lượt này: "
                     + "; ".join(page_errors[:3]),
            "message": "Đã thử quét tapchinganhang.gov.vn nhưng không "
                       "tải được trang danh mục; giữ kết quả quét "
                       "trước, không kết luận là không có bài mới.",
        }
        return 0, []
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
    fetched = []
    with ThreadPoolExecutor(max_workers=6) as pool:
        futures = {
            pool.submit(article_meta, url, listed.get(url, "")): url
            for url in unseen[:SCAN_MAX_FETCH]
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
    fetched = classify_scan_articles(fetched, baseline, prev_latest_date)
    pending_after = max(0, len(unseen) - len(fetched))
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
               and a.get("relevance_score", 0) >= RELEVANCE_MAIN_MIN]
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
    fresh_report = [{
        "title": a["title"], "date": a["date"], "url": a["url"],
        "criteria": a["criteria"], "cluster_id": a["cluster_id"],
        "excerpt": a.get("excerpt", ""),
        "detected_at": now, "baseline": baseline,
        "relevance_score": a.get("relevance_score"),
        "relevance_priority": a.get("relevance_priority"),
        "relevance_reason": a.get("relevance_reason"),
        "primary_topic": a.get("primary_topic"),
        "is_new_publication": True, "silent_backfill": False,
    } for a in matched_new[:20]]
    prev_recent = []
    for art in prev_scan.get("recent_articles") or []:
        if not isinstance(art, dict):
            continue
        rel = assess_relevance(
            art.get("title", ""), art.get("excerpt", ""),
            art.get("criteria") or [])
        if rel["ceremonial"] or rel["score"] < RELEVANCE_MAIN_MIN:
            continue
        if art.get("silent_backfill") or art.get("is_new_publication") is False:
            continue
        prev_recent.append({
            **art,
            "relevance_score": art.get("relevance_score", rel["score"]),
            "relevance_priority": art.get(
                "relevance_priority", rel["priority"]),
            "relevance_reason": art.get(
                "relevance_reason", rel["reason"]),
            "primary_topic": art.get(
                "primary_topic", rel["primary_topic"]),
        })
    cluster_attached = {}
    for a in matched_new[:SCAN_MAX_ATTACH]:
        if a["cluster_id"]:
            cluster_attached[a["cluster_id"]] = (
                cluster_attached.get(a["cluster_id"], 0) + 1)
    data["scan"] = {
        "checked_at": now,
        "source": "tapchinganhang.gov.vn",
        "pages_ok": pages_ok,
        "pages_total": len(SCAN_PAGES),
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
        "recent_articles": merge_scan_recent(prev_recent, fresh_report),
        "relevance_version": 1,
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
    scan_attached, scan_lines = scan_new_articles(data, now)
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
