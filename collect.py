#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Máy tự lấy dữ liệu vĩ mô — chạy trên GitHub Actions, $0/tháng.

Nguyên tắc:
- Chỉ dùng thư viện chuẩn của Python, trừ xlrd (đọc file ie_data.xls của
  Shiller — định dạng Excel cũ). Không cần key trả phí nào.
- Chỉ thu 4 mục tải trực tiếp được từ nguồn gốc: CAPE, GDPNow, trần nợ,
  đấu giá + buyback. Bốn mục không tải trực tiếp được (bài Musalem,
  bài Schmid, lịch BLS, cross-currency basis proxy) đã cắt khỏi hệ đếm
  từ bản 4.2.0 — không còn mục dự phòng giả danh dữ liệu sống. Lịch BLS
  giữ nội bộ trong app để biết ngày công bố; basis ghi rõ chưa có dữ
  liệu trực tiếp miễn phí thay vì proxy; Musalem/Schmid chỉ còn ghi chú
  lịch sử kiểm chứng tay trong tab Hàm ý Fed.
- Mỗi mục ghi rõ: trạng thái ok / fallback / error, nguồn, link gốc,
  thời điểm lấy. Mục nào tải mới lỗi nhưng còn số cũ dùng được thì
  trạng thái là fallback (giữ số cũ kèm ngày số), chỉ error khi không
  còn số nào. Không bịa số mới.
- Seed CAPE kiểm chứng tay nhúng trong file để repo trống/thiếu file cũ
  cũng không trắng mục; seed luôn ghi rõ ngày và là dự phòng.
- CAPE có kiểm tra chéo: tính lại từ Real Price / trung bình Real
  Earnings 120 tháng trong cùng ie_data.xls, ghi chênh lệch %.
- Log ngắn 1 dòng/mục trong trường "log" của collector.json, rõ tên mục
  lỗi/dự phòng và ngày số đang giữ.
- Auction tail cần giá when-issued (TreasuryDirect không công bố): máy ghi
  tail = null kèm lý do, còn bid-to-cover / indirects / directs / dealer
  lấy trực tiếp từ TreasuryDirect.
- TreasuryDirect chập mạng (ảnh máy thật 19:19 14/12/2026: một nguồn
  hỏng bị đếm 2 lỗi + 1 dự phòng): tải đấu giá thử lại 3 lần giãn nhịp
  2s/5s, timeout 20 giây/lần; vẫn lỗi thì giữ số cũ kèm ngày (fallback).
  Hệ đếm app gộp 3 phần cùng nguồn TreasuryDirect thành 1 mục (115 mục
  từ bản 4.3.0). Endpoint dự phòng FiscalData auctions_query đã kiểm
  chứng 14/12/2026: trễ tới 30/10/2026, trường kết quả trống — không
  dùng, tránh số cũ giả danh số mới.

Kết quả ghi vào data/collector.json. App chỉ đọc file JSON này.
Đổi nguồn khi link gốc thay đổi: sửa các hằng số URL ở đầu file này.
"""

import json
import os
import re
import sys
import time
import urllib.request
import urllib.error
import zlib
from datetime import date, datetime, timezone

# --------------------------------------------------------------------------
# Nguồn gốc — sửa tại đây nếu cơ quan gốc đổi link
# --------------------------------------------------------------------------
URLS = {
    "shiller_home": "https://shillerdata.com/",
    "gdpnow_pdf": "https://www.atlantafed.org/-/media/Project/Atlanta/FRBA/Documents/research-and-data/data/gdpnow/RealGDPTrackingSlides.pdf",
    "fiscal_debt": "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/dts/debt_subject_to_limit?sort=-record_date&page%5Bsize%5D=60",
    "treasury_auctioned": "https://www.treasurydirect.gov/TA_WS/securities/auctioned?format=json&pagesize=60",
    "buyback_pdf": "https://home.treasury.gov/system/files/221/Tentative-Buyback-Schedule.pdf",
}

# --------------------------------------------------------------------------
# Seed CAPE kiểm chứng tay — chỉ dùng khi nguồn gốc lỗi VÀ không còn dữ
# liệu lần trước (repo mới/trống). Luôn kèm ngày số; app hạ độ tin cậy
# theo tuổi số.
# --------------------------------------------------------------------------
CAPE_SEED = {
    "value": 38.33, "month": "2026-12", "percentile": 97.8,
    "median": 16.6, "record": 44.2, "recordMonth": "1999-12",
    "provisional": True, "monthsCount": 1752,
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
    """Tải có thử lại giãn nhịp (2s, 5s, 10s): nguồn chập một lần không
    làm hỏng cả mục; timeout rõ theo từng lần thử."""
    last_err = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": accept})
            with urllib.request.urlopen(req, timeout=timeout) as res:
                return res.read()
        except Exception as e:
            last_err = e
            if attempt + 1 < retries:
                time.sleep((2, 5, 10)[min(attempt, 2)])
    raise last_err


def fetch_text(url, timeout=20, retries=1):
    return fetch(url, timeout=timeout, retries=retries, accept="text/html,application/json,*/*").decode(
        "utf-8", "replace")


def data_date_of(data):
    """Ngày của số đang giữ (không phải ngày tải) để app tính tuổi số."""
    if not isinstance(data, dict):
        return None
    if data.get("month"):
        return str(data["month"])[:7] + "-01"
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


# --------------------------------------------------------------------------
# 1) CAPE Shiller — ie_data.xls từ shillerdata.com, số tháng mới nhất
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
# 2) GDPNow Atlanta Fed — parse PDF RealGDPTrackingSlides, model nowcast.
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
# 3) Trần nợ — Daily Treasury Statement Table III-C qua FiscalData API.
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
# 4) Đấu giá + buyback — TreasuryDirect + lịch tentative của Kho bạc.
#    Tail cần when-issued: TreasuryDirect không công bố nên tail = null.
# --------------------------------------------------------------------------
def _num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def collect_auctions(prev):
    # Cùng endpoint auctioned với engine app: thử lại giãn nhịp để một
    # lần TreasuryDirect chập không đẩy mục xuống dự phòng oan.
    payload = json.loads(fetch_text(URLS["treasury_auctioned"], timeout=20, retries=3))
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
        text = pdf_text(fetch(URLS["buyback_pdf"], timeout=30, retries=2))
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
        ("cape", lambda: collect_cape(prev_items.get("cape"))),
        ("gdpnow", lambda: collect_gdpnow(prev_items.get("gdpnow"))),
        ("debt_limit", lambda: collect_debt(prev_items.get("debt_limit"))),
        ("auction_buyback", lambda: collect_auctions(prev_items.get("auction_buyback"))),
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
        name = i.get("label") or i["id"]
        if i["status"] == "ok":
            log.append("%s: ok (số ngày %s)" % (name, i.get("data_date") or "—"))
        elif i["status"] == "fallback":
            log.append("%s: dự phòng, giữ số ngày %s"
                       % (name, i.get("data_date") or "—"))
        else:
            log.append("%s: LỖI, không có số dùng được" % name)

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
