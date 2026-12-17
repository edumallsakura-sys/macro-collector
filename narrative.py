#!/usr/bin/env python3
"""Kho lịch sử narrative trên GitHub (5.3.0).

Đọc data/narrative/events.json (metadata sự kiện do app/người dùng
khai: mốc, tác giả/cơ quan, link gốc, cụm từ đặc trưng), tải từng
link theo dõi, băm SHA-256 nội dung chuẩn hóa và chỉ ghi thêm một
dòng data/narrative/history.jsonl khi hash hoặc tiêu đề đổi.
KHÔNG lưu toàn văn bài báo: chỉ metadata + hash + trích đoạn ngắn
(<=280 ký tự) để tôn trọng bản quyền và giữ repo nhẹ nhiều năm.
Git tự giữ mọi phiên bản events.json/history.jsonl để so sánh hai
mốc và chấm đúng/sai. Lỗi tải một link chỉ ghi trạng thái lỗi,
không xóa lịch sử cũ, không làm hỏng snapshot 115 mục.
"""
import hashlib
import html
import json
import os
import re
import sys
import urllib.request
from datetime import datetime, timezone

ROOT = os.path.dirname(os.path.abspath(__file__))
EVENTS = os.path.join(ROOT, "data", "narrative", "events.json")
HISTORY = os.path.join(ROOT, "data", "narrative", "history.jsonl")
UA = {"User-Agent": "Mozilla/5.0 (narrative-history; metadata only)"}


def normalize(raw: str) -> str:
    text = re.sub(r"(?is)<(script|style).*?</\1>", " ", raw)
    text = re.sub(r"(?s)<[^>]+>", " ", text)
    return re.sub(r"\s+", " ", html.unescape(text)).strip()


def title_of(raw: str) -> str:
    m = re.search(r"(?is)<title[^>]*>(.*?)</title>", raw)
    return normalize(m.group(1))[:300] if m else ""


def main() -> int:
    with open(EVENTS, encoding="utf-8") as f:
        data = json.load(f)
    now = datetime.now(timezone.utc).isoformat()
    changed = 0
    lines = []
    for event in data.get("events", []):
        for node in event.get("provenance", []):
            url = node.get("url")
            if not url:
                continue
            try:
                req = urllib.request.Request(url, headers=UA)
                with urllib.request.urlopen(req, timeout=30) as res:
                    raw = res.read(2_000_000).decode("utf-8", "ignore")
                text = normalize(raw)
                digest = hashlib.sha256(text.encode()).hexdigest()
                title = title_of(raw)
                status = "ok"
            except Exception as exc:  # ghi lỗi, giữ lịch sử cũ
                digest, title, text, status = "", "", "", f"error: {exc}"
            if status == "ok" and node.get("sha256") == digest \
                    and node.get("seen_title") == title:
                node["last_checked_at"] = now
                continue
            if status == "ok":
                node["sha256"] = digest
                node["seen_title"] = title
                node["excerpt"] = text[:280]
            node["last_checked_at"] = now
            node["last_status"] = status
            lines.append(json.dumps({
                "checked_at": now, "event_id": event.get("id"),
                "stage": node.get("stage"), "url": url,
                "title": title, "sha256": digest, "status": status,
                "excerpt": text[:280],
            }, ensure_ascii=False))
            changed += 1
    data["generated_at"] = now
    with open(EVENTS, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=1)
        f.write("\n")
    if lines:
        with open(HISTORY, "a", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")
    print(f"narrative-history: {changed} nút đổi/lỗi, ghi {len(lines)} dòng")
    return 0


if __name__ == "__main__":
    sys.exit(main())
