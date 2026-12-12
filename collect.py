#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Máy tự lấy dữ liệu vĩ mô — chạy trên GitHub Actions, $0/tháng.

Nguyên tắc:
- Chỉ dùng thư viện chuẩn của Python, trừ xlrd (đọc file ie_data.xls của
  Shiller — định dạng Excel cũ). Không cần key trả phí nào.
- Mỗi mục ghi rõ: trạng thái ok / fallback / error, nguồn, link gốc,
  thời điểm lấy. Nguồn thứ cấp ghi rõ là thứ cấp, không giả là tải trực tiếp.
- Mục nào lỗi thì giữ nguyên dữ liệu lần trước và ghi lỗi, không bịa số mới.
- Bài phát biểu lấy qua đường dự phòng (BIS/thứ cấp) ghi "chưa kiểm chứng
  tay" và KHÔNG chấm điểm hawkish/dovish tự động.
- Cross-currency basis không có series miễn phí trực tiếp: chỉ ghi proxy
  DTWEXBGS + tín hiệu định tính, không bịa số basis tuyệt đối. FRED CSV
  timeout thì lấy cùng chỉ số Broad Dollar Index từ H.10 của Fed Board
  (nguồn gốc của DTWEXBGS, công bố tuần nên ngày số cũ hơn, ghi rõ ngày).
- Mục nào tải mới lỗi nhưng còn số cũ dùng được thì trạng thái là
  fallback (giữ số cũ kèm ngày số), chỉ error khi không còn số nào.
  Seed kiểm chứng tay nhúng trong file (bài Musalem/Schmid, lịch BLS tới
  hết 2027, CAPE, DTWEXBGS) để repo trống/thiếu file cũ cũng không trắng
  mục; seed luôn ghi rõ ngày và là dự phòng, không giả là số tươi.
- CAPE có kiểm tra chéo: tính lại từ Real Price / trung bình Real
  Earnings 120 tháng trong cùng ie_data.xls, ghi chênh lệch %.
- Log ngắn 1 dòng/mục trong trường "log" của collector.json, rõ tên mục
  lỗi/dự phòng và ngày số đang giữ.
- Auction tail cần giá when-issued (TreasuryDirect không công bố): máy ghi
  tail = null kèm lý do, còn bid-to-cover / indirects / directs / dealer
  lấy trực tiếp từ TreasuryDirect.

Kết quả ghi vào data/collector.json. App chỉ đọc file JSON này.
Đổi nguồn khi link gốc thay đổi: sửa các hằng số URL ở đầu file này.
"""

import json
import os
import re
import sys
import urllib.request
import urllib.error
import zlib
from datetime import date, datetime, timedelta, timezone

# --------------------------------------------------------------------------
# Nguồn gốc — sửa tại đây nếu cơ quan gốc đổi link
# --------------------------------------------------------------------------
URLS = {
    "musalem_listing": "https://www.stlouisfed.org/from-the-president/remarks",
    "schmid_listing": "https://www.kansascityfed.org/speeches/",
    "bis_rss": "https://www.bis.org/doclist/cbspeeches.rss",
    "shiller_home": "https://shillerdata.com/",
    "gdpnow_pdf": "https://www.atlantafed.org/-/media/Project/Atlanta/FRBA/Documents/research-and-data/data/gdpnow/RealGDPTrackingSlides.pdf",
    "fiscal_debt": "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/dts/debt_subject_to_limit?sort=-record_date&page%5Bsize%5D=60",
    "treasury_auctioned": "https://www.treasurydirect.gov/TA_WS/securities/auctioned?format=json&pagesize=60",
    "buyback_pdf": "https://home.treasury.gov/system/files/221/Tentative-Buyback-Schedule.pdf",
    "bls_schedule": "https://www.bls.gov/schedule/{year}/{month:02d}_sched_list.htm",
    "fred_csv": "https://fred.stlouisfed.org/graph/fredgraph.csv?id={series}&cosd={start}",
    # Broad Dollar Index ngày của Fed Board H.10 — nguồn gốc của
    # DTWEXBGS trên FRED; trang công bố tuần, số ngày ghi rõ trong bảng.
    "h10_broad": "https://www.federalreserve.gov/releases/h10/summary/jrxwtfb_nb.htm",
}

# --------------------------------------------------------------------------
# Seed kiểm chứng tay — chỉ dùng khi nguồn gốc + dự phòng đều lỗi VÀ
# không còn dữ liệu lần trước (repo mới/trống). Luôn kèm ngày số; app hạ
# độ tin cậy theo tuổi số. Cập nhật khi có bài/lịch mới kiểm chứng tay.
# --------------------------------------------------------------------------
SPEAKER_SEED = {
    "Musalem": {
        "date": "2026-11-17", "direct": False, "surname": "Musalem",
        "title": "Remarks on the U.S. Economy and Monetary Policy — "
                 "Money and Banking Conference, Buenos Aires",
        "url": "https://www.reuters.com/business/feds-musalem-us-likely-needs-several-rate-hikes-by-spring-control-inflation-2026-11-17/",
    },
    "Schmid": {
        "date": "2026-11-16", "direct": False, "surname": "Schmid",
        "title": "The Economic Outlook, Monetary Policy and Payments — Hawaii",
        "url": "https://www.businesstimes.com.sg/companies-markets/banking-finance/federal-reserve-has-some-work-do-inflation-kansas-city-fed-chief-says",
    },
}
# Lịch BLS đã công bố: tháng 12/2026 còn PPI 15/12; năm 2027 theo lịch
# BLS (cập nhật 09/11/2026) đối chiếu lịch Principal Federal Economic
# Indicators 2027 của OMB, kiểm chứng 12/12/2026. Giờ 08:30 ET.
_BLS_2027 = {
    "Employment Situation": [8, 5, 5, 2, 7, 4, 2, 6, 3, 8, 5, 3],
    "Consumer Price Index": [13, 11, 10, 13, 12, 10, 14, 11, 14, 14, 10, 10],
    "Producer Price Index": [14, 12, 12, 14, 13, 11, 15, 10, 10, 15, 12, 15],
}
BLS_SEED_RELEASES = (
    [{"date": "2026-12-15", "label": "Producer Price Index", "timeEt": "08:30"}]
    + [{"date": "2027-%02d-%02d" % (mo + 1, day), "label": label,
        "timeEt": "08:30"}
       for label, days in _BLS_2027.items() for mo, day in enumerate(days)]
)
CAPE_SEED = {
    "value": 38.33, "month": "2026-12", "percentile": 97.8,
    "median": 16.6, "record": 44.2, "recordMonth": "1999-12",
    "provisional": True, "monthsCount": 1752,
}
XCCY_SEED = {
    "dtwexbgs": 124.59, "dtwexbgsDate": "2026-12-04",
    "signal": "Proxy định tính: basis EUR/USD 3 tháng từng widening đầu "
              "12/2026 (đô la offshore đắt lên) + rủi ro year-end turn qua "
              "mốc 31/12. Không phải số basis chính xác.",
}

OUT_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "collector.json")
UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0 Safari/537.36 macro-collector/1.0")
MONTHS = {m: i + 1 for i, m in enumerate(
    ["January", "February", "March", "April", "May", "June", "July",
     "August", "September", "October", "November", "December"])}
MONTHS_SHORT = {m[:3]: i for m, i in MONTHS.items()}


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def fetch(url, timeout=20, accept="*/*", retries=1):
    last_err = None
    for _ in range(retries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": accept})
            with urllib.request.urlopen(req, timeout=timeout) as res:
                return res.read()
        except Exception as e:
            last_err = e
    raise last_err


def fetch_text(url, timeout=20, retries=1):
    return fetch(url, timeout=timeout, retries=retries, accept="text/html,application/json,*/*").decode(
        "utf-8", "replace")


def data_date_of(data):
    """Ngày của số đang giữ (không phải ngày tải) để app tính tuổi số."""
    if not isinstance(data, dict):
        return None
    for key in ("date", "dtwexbgsDate"):
        if data.get(key):
            return str(data[key])[:10]
    if data.get("month"):
        return str(data["month"])[:7] + "-01"
    releases = data.get("releases") or []
    if releases and releases[0].get("date"):
        return str(releases[0]["date"])[:10]
    auctions = data.get("auctions") or []
    if auctions and auctions[0].get("date"):
        return str(auctions[0]["date"])[:10]
    return None


def item(item_id, label, status, source, source_url, note, data):
    return {
        "id": item_id, "label": label, "status": status,
        "source": source, "source_url": source_url,
        "fetched_at": now_iso(), "note": note, "data": data,
        "data_date": data_date_of(data),
    }


def pdf_text(raw):
    """Trích chữ từ PDF bằng zlib của thư viện chuẩn (không cần thư viện ngoài)."""
    chunks = []
    for m in re.finditer(rb"stream\r?\n(.*?)endstream", raw, re.S):
        try:
            dec = zlib.decompress(m.group(1))
        except Exception:
            continue
        for s in re.findall(rb"\((?:[^()\\]|\\.)*\)", dec):
            chunks.append(s[1:-1].decode("latin1", "replace")
                          .replace("\\(", "(").replace("\\)", ")"))
    return "".join(chunks)


def strip_tags(html):
    html = re.sub(r"(?is)<(script|style).*?</\1>", " ", html)
    text = re.sub(r"(?s)<[^>]+>", " ", html)
    return re.sub(r"\s+", " ", text).strip()


# --------------------------------------------------------------------------
# 1) Musalem / Schmid — thử trang gốc trước, dự phòng BIS, cuối cùng giữ
#    dữ liệu thứ cấp đã kiểm chứng tay. Không chấm điểm bài dự phòng.
# --------------------------------------------------------------------------
def speaker_direct(listing_url, host):
    html = fetch_text(listing_url, timeout=12)
    best = None
    for m in re.finditer(r'href="([^"]+)"[^>]*>(.*?)</a>', html, re.S | re.I):
        href, title = m.group(1), strip_tags(m.group(2))
        if len(title) < 18:
            continue
        if not re.search(r"/(remarks|speeches|speech)/", href):
            continue
        if href.startswith("/"):
            href = "https://" + host + href
        window = strip_tags(html[max(0, m.start() - 400):m.end() + 400])
        dm = re.search(r"(January|February|March|April|May|June|July|August|"
                       r"September|October|November|December)\s+(\d{1,2}),?\s+(\d{4})", window)
        if not dm:
            dm2 = re.search(r"(20\d{2})-(\d{2})-(\d{2})", window)
            if not dm2:
                continue
            d = "%s-%s-%s" % dm2.groups()
        else:
            d = "%04d-%02d-%02d" % (int(dm.group(3)), MONTHS[dm.group(1)], int(dm.group(2)))
        if best is None or d > best[0]:
            best = (d, title, href)
    if not best:
        raise ValueError("Trang gốc tải được nhưng không tìm thấy bài phát biểu có ngày")
    return {"date": best[0], "title": best[1], "url": best[2], "direct": True}


def speaker_bis(surname):
    xml = fetch_text(URLS["bis_rss"], timeout=25)
    best = None
    # BIS RSS là RDF: thẻ mở là <item rdf:about="...">, không phải
    # <item> trơn — regex cũ khớp 0 bài nên dự phòng BIS không bao giờ
    # chạy được. Họ người nói nằm ở <cb:surname>.
    for block in re.findall(r"<item[^>]*>(.*?)</item>", xml, re.S):
        sm = re.search(r"<cb:surname>(.*?)</cb:surname>", block, re.S)
        if sm:
            if strip_tags(sm.group(1)).lower() != surname.lower():
                continue
        elif surname.lower() not in block.lower():
            continue
        title = re.search(r"<title>(.*?)</title>", block, re.S)
        link = re.search(r"<link>(.*?)</link>", block, re.S)
        dcm = re.search(r"<dc:date>(.*?)</dc:date>", block, re.S) or \
            re.search(r"<pubDate>(.*?)</pubDate>", block, re.S)
        if not (title and link):
            continue
        d = None
        if dcm:
            dm = re.search(r"(20\d{2})-(\d{2})-(\d{2})", dcm.group(1))
            if dm:
                d = "-".join(dm.groups())
        if d and (best is None or d > best["date"]):
            best = {"date": d, "title": strip_tags(title.group(1)),
                    "url": link.group(1).strip(), "direct": False}
    if not best:
        raise ValueError("BIS RSS hiện không có bài của " + surname)
    return best


def collect_speaker(surname, listing_url, host, prev):
    label = "Bài phát biểu " + surname
    direct_err = None
    try:
        data = speaker_direct(listing_url, host)
        data["surname"] = surname
        return item(surname.lower(), label, "ok",
                    "Trang gốc " + host + " (tải trực tiếp)", data["url"],
                    "Tải trực tiếp từ trang gốc. Máy không chấm điểm hawkish/dovish; "
                    "đọc nguyên văn ở link gốc.", data)
    except Exception as e:  # timeout/chặn — đúng tình trạng đã biết
        direct_err = "%s: %s" % (type(e).__name__, e)
    try:
        data = speaker_bis(surname)
        prev_date = ((prev or {}).get("data") or {}).get("date")
        if prev_date and data["date"] <= prev_date:
            raise ValueError("BIS chưa có bài mới hơn dữ liệu đã kiểm chứng tay")
        data["surname"] = surname
        return item(surname.lower(), label, "fallback",
                    "Nguồn thứ cấp BIS Central Bankers' Speeches (trang gốc "
                    + host + " không tải được: " + direct_err + ")",
                    data["url"],
                    "Chưa kiểm chứng tay. Không chấm điểm từ điển tự động cho bài "
                    "dự phòng.", data)
    except Exception as bis_err:
        if prev and prev.get("data"):
            return item(surname.lower(), label, "fallback",
                        prev.get("source", "Nguồn thứ cấp đã kiểm chứng tay"),
                        prev.get("source_url", listing_url),
                        "Trang gốc " + host + " vẫn không tải được (" + direct_err
                        + "); BIS chưa có bài mới (" + str(bis_err)
                        + "). Giữ bài thứ cấp đã kiểm chứng tay, chưa kiểm chứng "
                        "lại bài mới. Không chấm điểm từ điển.",
                        prev["data"])
        seed = SPEAKER_SEED.get(surname)
        if seed:
            return item(surname.lower(), label, "fallback",
                        "Nguồn thứ cấp đã kiểm chứng tay (seed trong máy tự lấy)",
                        seed["url"],
                        "Trang gốc " + host + " không tải được (" + direct_err
                        + "); BIS chưa có bài mới (" + str(bis_err)
                        + "); chưa có dữ liệu lần trước nên giữ bài seed kiểm "
                        "chứng tay ngày " + seed["date"] + ". Không chấm điểm "
                        "từ điển.", dict(seed))
        raise RuntimeError("Trang gốc lỗi (%s), BIS lỗi (%s), chưa có dữ liệu cũ"
                           % (direct_err, bis_err))


# --------------------------------------------------------------------------
# 2) CAPE Shiller — ie_data.xls từ shillerdata.com, số tháng mới nhất
#    + toàn bộ lịch sử CAPE theo tháng (từ 1881) cho backtest định giá,
#    ghi provisional nếu là tháng hiện tại.
# --------------------------------------------------------------------------
def collect_cape(prev):
    home = fetch_text(URLS["shiller_home"], timeout=25)
    m = re.search(r'href="((?:https?:)?//[^"]*ie_data\.xls[^"]*)"', home)
    if not m:
        raise ValueError("Không tìm thấy link ie_data.xls trên shillerdata.com")
    xls_url = m.group(1)
    if xls_url.startswith("//"):
        xls_url = "https:" + xls_url
    raw = fetch(xls_url, timeout=40)
    tmp = os.path.join(os.path.dirname(OUT_PATH), "_ie_data.xls")
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    with open(tmp, "wb") as f:
        f.write(raw)
    try:
        import xlrd  # cài trong workflow: pip install xlrd==2.0.1
    except ImportError:
        raise RuntimeError("Thiếu xlrd để đọc ie_data.xls (workflow phải cài xlrd==2.0.1)")
    try:
        wb = xlrd.open_workbook(tmp)
        sh = wb.sheet_by_name("Data") if "Data" in wb.sheet_names() else wb.sheet_by_index(0)
        cape_col = None
        for r in range(min(15, sh.nrows)):
            for c in range(sh.ncols):
                if str(sh.cell_value(r, c)).strip().upper() == "CAPE":
                    cape_col = c
        if cape_col is None:
            raise ValueError("Không tìm thấy cột CAPE trong ie_data.xls")
        # Cột kiểm tra chéo: Real Price + Real Earnings (hàng tiêu đề).
        real_price_col = real_earn_col = None
        for r in range(min(15, sh.nrows)):
            for c in range(sh.ncols):
                head = str(sh.cell_value(r, c)).strip().lower()
                above = str(sh.cell_value(r - 1, c)).strip().lower() if r else ""
                if head == "price" and above == "real":
                    real_price_col = c
                if head == "earnings" and above == "real":
                    real_earn_col = c
        rows = []
        real_rows = []
        for r in range(sh.nrows):
            dval, cval = sh.cell_value(r, 0), sh.cell_value(r, cape_col)
            if isinstance(dval, (int, float)) and isinstance(cval, (int, float)) and cval > 0:
                year = int(dval)
                month = int(round((dval - year) * 100))
                if 1871 <= year <= 2100 and 1 <= month <= 12:
                    rows.append(("%04d-%02d" % (year, month), float(cval)))
                    if real_price_col is not None and real_earn_col is not None:
                        rp = sh.cell_value(r, real_price_col)
                        re_ = sh.cell_value(r, real_earn_col)
                        real_rows.append((
                            "%04d-%02d" % (year, month),
                            float(rp) if isinstance(rp, (int, float)) else None,
                            float(re_) if isinstance(re_, (int, float)) else None,
                        ))
        if not rows:
            raise ValueError("ie_data.xls không có dòng CAPE hợp lệ")
        rows.sort()
        month, value = rows[-1]
        values = sorted(v for _, v in rows)
        below = sum(1 for v in values if v < value)
        percentile = round(100.0 * below / len(values), 1)
        median = values[len(values) // 2]
        record_month, record = max(rows, key=lambda x: x[1])
        today = date.today()
        provisional = month == "%04d-%02d" % (today.year, today.month)
        # Kiểm tra chéo: CAPE tính lại = Real Price tháng mới nhất /
        # trung bình Real Earnings 120 tháng gần nhất có số (tháng mới
        # nhất thường chưa có earnings nên cửa sổ có thể <120, ghi rõ n).
        cross_value = cross_diff = None
        cross_n = 0
        if real_rows:
            last_rp = real_rows[-1][1]
            window = [e for _, _, e in real_rows[-120:] if e]
            cross_n = len(window)
            if last_rp and cross_n >= 100:
                cross_value = round(last_rp / (sum(window) / cross_n), 2)
                cross_diff = round((cross_value / value - 1) * 100, 2)
        data = {
            "value": round(value, 2), "month": month, "percentile": percentile,
            "median": round(median, 1), "record": round(record, 1),
            "recordMonth": record_month, "provisional": provisional,
            "monthsCount": len(rows),
            # Lịch sử đầy đủ để app backtest CAPE/ECY và tính phân vị
            # chỉ bằng dữ liệu đã biết tại từng thời điểm (không nhìn
            # trước). Tháng hiện tại provisional nằm ở cuối chuỗi.
            "history": [{"date": m, "value": round(v, 4)} for m, v in rows],
            "crossCheckValue": cross_value,
            "crossCheckDiffPct": cross_diff,
            "crossCheckMonths": cross_n or None,
        }
        cross_note = ""
        if cross_value is not None:
            cross_note = (" Kiểm tra chéo tính lại từ Real Price / trung "
                          "bình Real Earnings %d tháng: %.2f×, chênh %+.2f%% "
                          "so với cột CAPE." % (cross_n, cross_value, cross_diff))
            if abs(cross_diff) > 2:
                cross_note += (" Lệch kiểm tra chéo >2% — số CAPE cần "
                               "kiểm chứng tay trước khi tin.")
        return item("cape", "Shiller CAPE", "ok",
                    "Robert J. Shiller, ie_data.xls qua shillerdata.com",
                    "https://shillerdata.com/",
                    ("Tháng hiện tại là provisional (tháng chưa kết thúc, giá/CPI "
                     "ước tính; tín hiệu định giá dùng CAPE trễ 2 tháng nên "
                     "không dùng số provisional này)." if provisional
                     else "Số tháng đã chốt.") + cross_note,
                    data)
    finally:
        try:
            os.remove(tmp)
        except OSError:
            pass


# --------------------------------------------------------------------------
# 3) GDPNow Atlanta Fed — parse PDF RealGDPTrackingSlides, model nowcast.
# --------------------------------------------------------------------------
def collect_gdpnow(prev):
    raw = fetch(URLS["gdpnow_pdf"], timeout=40)
    text = pdf_text(raw)
    qm = re.search(r"Estimate\s+for\s+(\d{4})\s*:\s*Q([1-4])", text)
    dm = re.search(r"(January|February|March|April|May|June|July|August|"
                   r"September|October|November|December)\s+(\d{1,2}),\s+(\d{4})", text)
    if not (qm and dm):
        raise ValueError("PDF GDPNow đổi mẫu: không tìm thấy quý/ngày bìa")
    quarter = "%s:Q%s" % (qm.group(1), qm.group(2))
    cover = date(int(dm.group(3)), MONTHS[dm.group(1)], int(dm.group(2)))
    # Bảng Evolution: mỗi dòng "9-Dec <phát hành> 1.5". Lấy số thập phân
    # cuối dòng; ngày không được sau ngày bìa.
    # Bảng Evolution: số GDPNow dính liền ngày dòng sau khi ngày chỉ có
    # 1 chữ số, ví dụ "sales1.510-Nov" (1.5 rồi 10-Nov) và
    # "Indicators1.92-Nov" (1.9 rồi 2-Nov). Tách theo mốc ngày rồi ghép lại
    # chữ số thập phân bị dính vào ngày kế tiếp. Chỉ đọc vùng bảng đầu tiên,
    # trước các bảng đóng góp phía sau (cùng ngày nhưng nhiều cột số khác).
    region = text.split("Latest BEA estimate")[0]
    parts = re.split(r"(\d{1,2})-(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)", region)
    raw_segments = []
    for i in range(1, len(parts) - 2, 3):
        raw_segments.append([parts[i], MONTHS_SHORT[parts[i + 1]], parts[i + 2]])
    rows = {}
    adjusted_day = {}
    for idx, (day_str, mon, segment) in enumerate(raw_segments):
        day = adjusted_day.get(idx, int(day_str))
        seg = segment.strip()
        if len(seg) > 180 or not re.search(r"[A-Za-z]{3}", seg):
            continue
        incomplete = re.search(r"(\d+)\.$", seg)
        if incomplete and idx + 1 < len(raw_segments) and len(raw_segments[idx + 1][0]) == 2:
            next_day_str = raw_segments[idx + 1][0]
            val = float(incomplete.group(1) + "." + next_day_str[0])
            adjusted_day[idx + 1] = int(next_day_str[1])
        else:
            vm = re.search(r"(-?\d+\.\d)$", seg)
            if not vm:
                continue
            val = float(vm.group(1))
        year = cover.year if mon <= cover.month else cover.year - 1
        try:
            d = date(year, mon, day)
        except ValueError:
            continue
        if d > cover or not (-15 <= val <= 20):
            continue
        rows[d.isoformat()] = val
    if not rows:
        raise ValueError("PDF GDPNow đổi mẫu: không parse được bảng Evolution")
    latest_date = max(rows)
    if latest_date != cover.isoformat():
        # Không khớp ngày bìa thì không khẳng định số mới nhất.
        raise ValueError("Ngày dòng mới nhất %s không khớp ngày bìa %s — chờ kiểm chứng tay"
                         % (latest_date, cover.isoformat()))
    history = [{"date": d, "value": rows[d]} for d in sorted(rows)[-6:]]
    data = {"value": rows[latest_date], "quarter": quarter,
            "date": latest_date, "history": history}
    return item("gdpnow", "GDPNow Atlanta Fed", "ok",
                "Atlanta Fed GDPNow, RealGDPTrackingSlides.pdf",
                URLS["gdpnow_pdf"],
                "Model nowcast (ước tính cơ học từ dữ liệu đã công bố), không phải "
                "forecast chính thức của Atlanta Fed hay FOMC.", data)


# --------------------------------------------------------------------------
# 4) Trần nợ — Daily Treasury Statement Table III-C qua FiscalData API.
# --------------------------------------------------------------------------
def collect_debt(prev):
    payload = json.loads(fetch_text(URLS["fiscal_debt"], timeout=30))
    rows = payload.get("data") or []
    if not rows:
        raise ValueError("FiscalData debt_subject_to_limit trả rỗng")
    latest = max(r["record_date"] for r in rows)
    day = [r for r in rows if r["record_date"] == latest]

    def bal(pred):
        total = 0.0
        found = False
        for r in day:
            if pred(r):
                v = r.get("close_today_bal")
                if v not in (None, "null", ""):
                    total += float(v)
                    found = True
        return total if found else None

    public = bal(lambda r: r.get("debt_catg") == "Debt Held by the Public")
    intra = bal(lambda r: r.get("debt_catg") == "Intragovernmental Holdings")
    not_subject = bal(lambda r: r.get("debt_catg") == "Debt Not Subject to Limit") or 0.0
    other_subject = bal(lambda r: r.get("debt_catg") == "Other Debt Subject to Limit") or 0.0
    limit = bal(lambda r: r.get("debt_catg") == "Statutory Debt Limit")
    if None in (public, intra, limit):
        raise ValueError("DTS Table III-C thiếu dòng cần thiết ngày " + latest)
    # Đơn vị FiscalData DTS: triệu USD.
    subject_m = public + intra - not_subject + other_subject
    room_m = limit - subject_m
    data = {
        "date": latest,
        "limitT": round(limit / 1e6, 3),
        "subjectT": round(subject_m / 1e6, 3),
        "roomB": round(room_m / 1000, 1),
        "usedPct": round(100.0 * subject_m / limit, 1),
    }
    return item("debt_limit", "Trần nợ (DTS Table III-C)", "ok",
                "Daily Treasury Statement Table III-C qua FiscalData API",
                "https://fiscaldata.treasury.gov/datasets/daily-treasury-statement/debt-subject-to-limit",
                "Khoảng trống = trần luật định − nợ tính vào trần. Ngày chạm trần "
                "phụ thuộc tốc độ vay, không phải X-date chính thức.", data)


# --------------------------------------------------------------------------
# 5) Đấu giá + buyback — TreasuryDirect + lịch tentative của Kho bạc.
#    Tail cần when-issued: TreasuryDirect không công bố nên tail = null.
# --------------------------------------------------------------------------
def _num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def collect_auctions(prev):
    payload = json.loads(fetch_text(URLS["treasury_auctioned"], timeout=30))
    notes = [a for a in payload if a.get("type") in ("Note", "Bond")]
    notes.sort(key=lambda a: a.get("competitiveAuctionCloseDate") or "", reverse=True)
    auctions = []
    for a in notes[:6]:
        total = _num(a.get("subtotalCompetitiveParAwardedInsideOfOfferingAmount"))
        def share(key):
            v = _num(a.get(key))
            return round(100.0 * v / total, 1) if v is not None and total else None
        auctions.append({
            "date": (a.get("competitiveAuctionCloseDate") or "")[:10],
            "term": a.get("securityTerm"), "type": a.get("type"),
            "offeringB": round((_num(a.get("offeringAmount")) or 0) / 1e9, 1),
            "highYield": _num(a.get("highYield")),
            "medianYield": _num(a.get("medianYield")),
            # Phân tán giá thầu high−median (điểm cơ bản): proxy độ yếu
            # của phiên, KHÔNG phải auction tail (tail cần when-issued).
            "highMedianBp": (round((_num(a.get("highYield"))
                                    - _num(a.get("medianYield"))) * 100, 1)
                             if _num(a.get("highYield")) is not None
                             and _num(a.get("medianYield")) is not None
                             else None),
            "btc": _num(a.get("bidToCoverRatio")),
            "indirectPct": share("indirectBiddersCompetitiveParAwarded"),
            "directPct": share("directBiddersCompetitiveParAwarded"),
            "dealerPct": share("primaryDealersCompetitiveParAwarded"),
            "tailBp": None,
        })
    if not auctions:
        raise ValueError("TreasuryDirect không trả phiên Note/Bond nào")

    buyback_next, buyback_note = [], ""
    try:
        text = pdf_text(fetch(URLS["buyback_pdf"], timeout=40))
        flat = re.sub(r"\s+", "", text).replace("en-US", "")
        today = date.today()
        row_re = re.compile(
            r"(\d{1,2}/\d{1,2}/\d{4})(\d{1,2}/\d{1,2}/\d{4})\*?"
            r".{0,80}?(LiquiditySupport|CashManagement)"
            r"(?:NominalCoupons|TIPS)([0-9A-Za-z]+to[0-9A-Za-z]+)"
            r".{0,60}?\$0\$([\d.]+)(billion|million)")
        for m in row_re.finditer(flat):
            op = datetime.strptime(m.group(2), "%m/%d/%Y").date()
            if op <= today:
                continue
            max_b = float(m.group(5)) * (1 if m.group(6) == "billion" else 0.001)
            bucket = m.group(4).replace("to", "–")
            buyback_next.append({
                "date": op.isoformat(), "bucket": bucket,
                "type": "Liquidity Support" if m.group(3) == "LiquiditySupport"
                        else "Cash Management",
                "maxB": round(max_b, 3),
            })
        buyback_next.sort(key=lambda x: x["date"])
        if not buyback_next:
            buyback_note = " Lịch tentative hiện không còn phiên tương lai (chờ lịch quý mới)."
    except Exception as e:
        buyback_note = " Không parse được lịch buyback tentative (%s: %s)." % (type(e).__name__, e)
        if prev and (prev.get("data") or {}).get("buybackNext"):
            buyback_next = [b for b in prev["data"]["buybackNext"]
                            if b.get("date", "") > date.today().isoformat()]

    data = {"auctions": auctions, "buybackNext": buyback_next}
    status = "ok" if buyback_next else "fallback"
    return item("auction_buyback", "Đấu giá Kho bạc + buyback", status,
                "TreasuryDirect auction results + Treasury tentative buyback schedule",
                "https://www.treasurydirect.gov/auctions/auction-query/",
                "Bid-to-cover/indirects/directs/dealer lấy trực tiếp TreasuryDirect. "
                "Auction tail cần lợi suất when-issued lúc đóng thầu — TreasuryDirect "
                "không công bố nên máy ghi tail trống, không bịa; thay vào đó máy ghi "
                "phân tán high−median yield (điểm cơ bản) làm proxy độ yếu phiên, "
                "ghi rõ không phải tail. Buyback là lịch tentative, Kho bạc xác "
                "nhận từng phiên trước 1 ngày làm việc." + buyback_note, data)


# --------------------------------------------------------------------------
# 6) Lịch BLS — kiểm tra lại mỗi lần chạy; BLS chặn bot (403) thì fallback
#    giữ lịch đã công bố, không ghi ngày đoán.
# --------------------------------------------------------------------------
def collect_bls(prev):
    today = date.today()
    releases, errors = [], []
    wanted = ("Employment Situation", "Consumer Price Index", "Producer Price Index")
    for offset in range(0, 4):
        y = today.year + (today.month - 1 + offset) // 12
        mo = (today.month - 1 + offset) % 12 + 1
        url = URLS["bls_schedule"].format(year=y, month=mo)
        try:
            text = strip_tags(fetch_text(url, timeout=20))
        except Exception as e:
            errors.append("%04d-%02d: %s" % (y, mo, e))
            continue
        for label in wanted:
            for m in re.finditer(re.escape(label), text):
                window = text[max(0, m.start() - 120):m.start() + 220]
                dm = re.search(r"(January|February|March|April|May|June|July|August|"
                               r"September|October|November|December)\s+(\d{1,2}),\s+(\d{4})",
                               window)
                if not dm:
                    continue
                d = date(int(dm.group(3)), MONTHS[dm.group(1)], int(dm.group(2)))
                if d >= today:
                    releases.append({"date": d.isoformat(), "label": label,
                                     "timeEt": "08:30"})
                break
    seen, uniq = set(), []
    for r in sorted(releases, key=lambda x: x["date"]):
        key = (r["date"], r["label"])
        if key not in seen:
            seen.add(key)
            uniq.append(r)
    if uniq:
        return item("bls_calendar", "Lịch công bố BLS", "ok",
                    "BLS lịch công bố chính thức",
                    "https://www.bls.gov/schedule/",
                    "Giờ Eastern; máy kiểm tra lại mỗi lần chạy xem BLS có đổi lịch không.",
                    {"releases": uniq[:9]})
    # BLS chặn bot (403): dùng lịch đã công bố kiểm chứng tay (seed tới
    # hết 2027), gộp với lịch lần trước nếu lần trước có ngày xa hơn.
    merged = {}
    for r in BLS_SEED_RELEASES:
        merged[(r["date"], r["label"])] = r
    for r in (prev or {}).get("data", {}).get("releases") or []:
        if r.get("date") and r.get("label"):
            merged[(r["date"], r["label"])] = r
    future = [merged[k] for k in sorted(merged)
              if k[0] >= today.isoformat()][:12]
    if future:
        horizon = max(k[0] for k in merged)
        return item("bls_calendar", "Lịch công bố BLS", "fallback",
                    "BLS lịch đã công bố (kiểm chứng tay 12/12/2026, đối "
                    "chiếu lịch OMB Principal Federal Economic Indicators 2027)",
                    "https://www.bls.gov/schedule/",
                    "Trang lịch BLS chặn tải tự động (" + "; ".join(errors[:2])
                    + "). Dùng lịch đã công bố kiểm chứng tay tới " + horizon
                    + "; BLS có thể đổi lịch, máy vẫn thử tải lại mỗi lần "
                    "chạy và app không ghi ngày đoán ngoài lịch này.",
                    {"releases": future})
    raise RuntimeError("BLS chặn tải và lịch kiểm chứng tay đã hết: "
                       + "; ".join(errors[:2]))


# --------------------------------------------------------------------------
# 7) Cross-currency basis — chỉ proxy DTWEXBGS + tín hiệu định tính.
# --------------------------------------------------------------------------
def _xccy_fred_csv():
    start = (date.today() - timedelta(days=30)).isoformat()
    url = URLS["fred_csv"].format(series="DTWEXBGS", start=start)
    text = fetch_text(url, timeout=15, retries=2)
    value = day = None
    for line in text.strip().splitlines()[1:]:
        parts = line.split(",")
        if len(parts) == 2 and parts[1].strip() not in ("", "."):
            day, value = parts[0].strip(), float(parts[1])
    if value is None:
        raise ValueError("FRED DTWEXBGS không có quan sát hợp lệ")
    return value, day, "FRED DTWEXBGS (proxy)"


def _xccy_h10():
    """Broad Dollar Index ngày từ H.10 Fed Board — nguồn gốc DTWEXBGS.

    Trang công bố tuần nên số mới nhất thường cũ vài ngày; ngày số ghi
    rõ trong bảng dạng 4-DEC-26, dòng ND (không có số) bị bỏ qua.
    """
    html = fetch_text(URLS["h10_broad"], timeout=25)
    text = strip_tags(html)
    months = {m.upper(): i for m, i in MONTHS_SHORT.items()}
    best = None
    for m in re.finditer(r"(\d{1,2})-([A-Z]{3})-(\d{2})\s+(\d{2,3}\.\d{2,4})",
                         text):
        mon = months.get(m.group(2))
        if not mon:
            continue
        try:
            d = date(2000 + int(m.group(3)), mon, int(m.group(1)))
        except ValueError:
            continue
        if best is None or d > best[0]:
            best = (d, float(m.group(4)))
    if best is None:
        raise ValueError("H.10 Broad Dollar Index không parse được dòng số")
    return best[1], best[0].isoformat(), \
        "Fed Board H.10 Broad Dollar Index (nguồn gốc DTWEXBGS, proxy)"


def collect_xccy(prev):
    errors = []
    value = day = source = None
    for name, fn in (("FRED CSV", _xccy_fred_csv), ("H.10", _xccy_h10)):
        try:
            value, day, source = fn()
            break
        except Exception as e:
            errors.append("%s lỗi (%s: %s)" % (name, type(e).__name__, e))
    if value is None:
        key = os.environ.get("FRED_API_KEY", "").strip()
        if key:
            try:
                api = ("https://api.stlouisfed.org/fred/series/observations"
                       "?series_id=DTWEXBGS&api_key=%s&file_type=json"
                       "&sort_order=desc&limit=5" % key)
                payload = json.loads(fetch_text(api, timeout=25))
                for obs in payload.get("observations", []):
                    if obs.get("value") not in (None, "", "."):
                        day, value = obs["date"], float(obs["value"])
                        source = "FRED API DTWEXBGS (proxy)"
                        break
            except Exception as e:
                errors.append("FRED API lỗi (%s: %s)" % (type(e).__name__, e))
    if value is None:
        prev_data = (prev or {}).get("data") or {}
        if prev_data.get("dtwexbgs") is not None:
            return item("xccy_proxy", "Cross-currency basis (proxy)", "fallback",
                        (prev or {}).get("source", "FRED DTWEXBGS (proxy)"),
                        (prev or {}).get("source_url",
                                         "https://fred.stlouisfed.org/series/DTWEXBGS"),
                        "Không tải được số mới (" + "; ".join(errors)
                        + "). Giữ proxy cũ ngày "
                        + str(prev_data.get("dtwexbgsDate")) + ", không bịa số "
                        "basis tuyệt đối.", prev_data)
        seed = dict(XCCY_SEED)
        return item("xccy_proxy", "Cross-currency basis (proxy)", "fallback",
                    "Fed Board H.10 Broad Dollar Index (seed kiểm chứng tay "
                    "12/12/2026, proxy)",
                    URLS["h10_broad"],
                    "Không tải được số mới (" + "; ".join(errors)
                    + ") và chưa có số lần trước nên giữ seed kiểm chứng tay "
                    "ngày " + seed["dtwexbgsDate"] + ". Không bịa số basis "
                    "tuyệt đối.", seed)
    data = {
        "dtwexbgs": round(value, 2), "dtwexbgsDate": day,
        "signal": ("Proxy định tính: basis EUR/USD 3 tháng từng widening đầu "
                   "12/2026 (đô la offshore đắt lên) + rủi ro year-end turn qua "
                   "mốc 31/12. Không phải số basis chính xác."),
    }
    note = ("Không có series basis miễn phí trực tiếp đáng tin cậy nên máy chỉ "
            "lấy proxy Broad Dollar Index + tín hiệu widening, không bịa số "
            "tuyệt đối. Số proxy ngày " + str(day) + " từ " + source + ".")
    if errors:
        note += " Đường chính lỗi nên dùng dự phòng: " + "; ".join(errors) + "."
    return item("xccy_proxy", "Cross-currency basis (proxy)", "fallback",
                source + " — basis trực tiếp là dữ liệu OTC trả phí",
                "https://fred.stlouisfed.org/series/DTWEXBGS"
                if source.startswith("FRED") else URLS["h10_broad"],
                note, data)


# --------------------------------------------------------------------------
def load_prev():
    try:
        with open(OUT_PATH, encoding="utf-8") as f:
            payload = json.load(f)
        return payload, {i["id"]: i for i in payload.get("items", [])}
    except Exception:
        return {}, {}


def main():
    prev_payload, prev_items = load_prev()
    jobs = [
        ("musalem", lambda: collect_speaker(
            "Musalem", URLS["musalem_listing"], "www.stlouisfed.org",
            prev_items.get("musalem"))),
        ("schmid", lambda: collect_speaker(
            "Schmid", URLS["schmid_listing"], "www.kansascityfed.org",
            prev_items.get("schmid"))),
        ("cape", lambda: collect_cape(prev_items.get("cape"))),
        ("gdpnow", lambda: collect_gdpnow(prev_items.get("gdpnow"))),
        ("debt_limit", lambda: collect_debt(prev_items.get("debt_limit"))),
        ("auction_buyback", lambda: collect_auctions(prev_items.get("auction_buyback"))),
        ("bls_calendar", lambda: collect_bls(prev_items.get("bls_calendar"))),
        ("xccy_proxy", lambda: collect_xccy(prev_items.get("xccy_proxy"))),
    ]
    # Seed dùng khi job lỗi và không còn dữ liệu lần trước dùng được.
    seed_data = {"cape": dict(CAPE_SEED)}
    items = []
    for item_id, job in jobs:
        try:
            result = job()
        except Exception as e:
            prev = prev_items.get(item_id)
            prev_data = (prev or {}).get("data") or {}
            usable = bool(prev_data) and data_date_of(prev_data) is not None
            if usable:
                # Còn số cũ dùng được: fallback, giữ số cũ kèm ngày số.
                # Chỉ error khi không còn số nào để hiển thị.
                result = item(
                    item_id,
                    (prev or {}).get("label", item_id),
                    "fallback",
                    (prev or {}).get("source", "Số lần trước"),
                    (prev or {}).get("source_url", ""),
                    "Lần chạy này không tải được số mới (%s: %s). Giữ số cũ "
                    "ngày %s, không bịa số mới; độ tin cậy bị hạ theo tuổi số."
                    % (type(e).__name__, e, data_date_of(prev_data)),
                    prev_data,
                )
            elif item_id in seed_data:
                result = item(
                    item_id,
                    (prev or {}).get("label", item_id),
                    "fallback",
                    "Seed kiểm chứng tay trong máy tự lấy",
                    (prev or {}).get("source_url", ""),
                    "Lần chạy này không tải được số mới (%s: %s) và chưa có "
                    "số lần trước nên giữ seed kiểm chứng tay ngày %s."
                    % (type(e).__name__, e,
                       data_date_of(seed_data[item_id])),
                    seed_data[item_id],
                )
            else:
                result = item(
                    item_id,
                    (prev or {}).get("label", item_id),
                    "error",
                    (prev or {}).get("source", "Chưa lấy được"),
                    (prev or {}).get("source_url", ""),
                    "Lần chạy này lỗi (%s: %s) và không còn số cũ dùng được. "
                    "Không bịa số mới." % (type(e).__name__, e),
                    prev_data,
                )
        items.append(result)
        print("%-16s %-8s %s" % (result["id"], result["status"], result["note"][:110]))

    # Log ngắn 1 dòng/mục: rõ tên mục lỗi/dự phòng + ngày số đang giữ.
    log = []
    for i in items:
        if i["status"] == "ok":
            log.append("%s: ok (số ngày %s)" % (i["id"], i.get("data_date") or "—"))
        elif i["status"] == "fallback":
            log.append("%s: dự phòng, giữ số ngày %s"
                       % (i["id"], i.get("data_date") or "—"))
        else:
            log.append("%s: LỖI, không có số dùng được" % i["id"])

    ok_count = sum(1 for i in items if i["status"] == "ok")
    prev_failures = int(prev_payload.get("consecutive_failures") or 0)
    consecutive = prev_failures + 1 if ok_count == 0 else 0

    run_url = ""
    server = os.environ.get("GITHUB_SERVER_URL", "")
    repo = os.environ.get("GITHUB_REPOSITORY", "")
    run_id = os.environ.get("GITHUB_RUN_ID", "")
    if server and repo and run_id:
        run_url = "%s/%s/actions/runs/%s" % (server, repo, run_id)

    payload = {
        "schema_version": 1,
        "generated_at": now_iso(),
        "run_url": run_url,
        "consecutive_failures": consecutive,
        "log": log,
        "items": items,
    }
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    with open(OUT_PATH, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
        f.write("\n")
    print("Đã ghi %s — ok %d, fallback %d, error %d"
          % (OUT_PATH, ok_count,
             sum(1 for i in items if i["status"] == "fallback"),
             sum(1 for i in items if i["status"] == "error")))
    # Luôn thoát 0 để workflow commit được cả trạng thái lỗi cho app hiển thị;
    # lỗi từng mục nằm trong JSON, không giấu.
    return 0


if __name__ == "__main__":
    sys.exit(main())
