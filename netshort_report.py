#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
A50 + 主要玩家净空单：盘前/盘后合并报告。

复用 a50_monitor.py 的推送通道（企业微信群机器人 / 微信 ClawBot / Server酱）和配置，
所以不需要 DSH 的企业微信连接器，也不会依赖 @wecom/cli 的鸿蒙二进制。

用法：
    python3 netshort_report.py --mode morning --dry-run
    python3 netshort_report.py --mode evening --date 2026-12-23 --dry-run
    python3 netshort_report.py --mode test
"""
from __future__ import annotations

import argparse
import csv
import io
import re
import time
import urllib.request
from datetime import date, datetime, timedelta
from pathlib import Path

from a50_monitor import (
    TZ,
    active_channels,
    fetch_quote,
    load_config,
    log,
    parse_quote,
    plain_text,
    push_serverchan,
    push_wechat,
    push_wecom,
)

BASE = Path(__file__).resolve().parent
HIST = BASE / "data" / "netshort.csv"
HEADER = ["date", "total_netshort", "IF_net", "IH_net", "IC_net", "IM_net"]
PRODUCTS = ("IF", "IH", "IC", "IM")
HEADERS = {
    "User-Agent": "Mozilla/5.0 (a50-monitor netshort)",
    "Referer": "http://www.cffex.com.cn/cn/index.html",
}


def zone(total: int) -> str:
    if total < 80000:
        return "低于8万·最好区"
    if total < 90000:
        return "低于9万·考虑区"
    if total > 130000:
        return "高于13万·见顶区"
    return "9-13万·中间区"


def num(s: str) -> int:
    s = (s or "").replace(",", "").strip()
    return int(s) if re.fullmatch(r"[+-]?\d+", s) else 0


def fetch_product(day: date, product: str) -> int:
    url = "http://www.cffex.com.cn/sj/ccpm/%04d%02d/%02d/%s_1.csv" % (
        day.year, day.month, day.day, product
    )
    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=20) as r:
        raw = r.read()
    text = raw.decode("gb18030")
    total_long = total_short = 0
    valid = 0
    for row in csv.reader(io.StringIO(text)):
        row = [x.strip().lstrip("\ufeff") for x in row]
        if len(row) < 12:
            continue
        if row[0].replace("-", "") != day.strftime("%Y%m%d"):
            continue
        if not re.fullmatch(product + r"\d{4}", row[1], re.I):
            continue
        if not row[2].isdigit() or not (1 <= int(row[2]) <= 20):
            continue
        valid += 1
        total_long += num(row[7])
        total_short += num(row[10])
    if valid == 0:
        raise ValueError("no valid rows for %s %s" % (product, day))
    return total_short - total_long


def fetch_netshort(day: date) -> dict:
    vals = {}
    for p in PRODUCTS:
        vals[p] = fetch_product(day, p)
        time.sleep(0.1)
    total = sum(vals.values())
    return {"date": day.isoformat(), "total_netshort": total,
            **{"%s_net" % p: vals[p] for p in PRODUCTS}}


def read_hist() -> list[dict]:
    if not HIST.exists():
        return []
    with open(HIST, encoding="utf-8-sig") as f:
        return [r for r in csv.DictReader(f) if r.get("date")]


def write_hist(rows: list[dict]) -> None:
    HIST.parent.mkdir(parents=True, exist_ok=True)
    by_date = {r["date"]: r for r in rows}
    with open(HIST, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=HEADER)
        w.writeheader()
        for d in sorted(by_date):
            w.writerow({k: by_date[d].get(k, "") for k in HEADER})


def latest_row() -> dict | None:
    rows = read_hist()
    return rows[-1] if rows else None


def fetch_latest(day: date, max_back: int = 7) -> dict | None:
    """从 day 往前找最近一个能取到数据的交易日。"""
    d = day
    for _ in range(max_back + 1):
        if d.weekday() < 5:
            try:
                return fetch_netshort(d)
            except Exception as exc:  # noqa: BLE001
                log("netshort fetch %s failed: %s" % (d, exc))
        d -= timedelta(days=1)
    return None


def a50_text(cfg: dict) -> tuple[str, str]:
    try:
        q = parse_quote(fetch_quote(cfg["symbol"]))
        return ("A50 %.2f（%+.2f%%）" % (q["last"], q["pct"]),
                "%s %s" % (q["quote_date"], q["quote_time"]))
    except Exception as exc:  # noqa: BLE001
        log("A50 quote failed: %s" % exc)
        return "A50 行情暂不可用", ""


def build_message(cfg: dict, row: dict, mode: str) -> tuple[str, str, str]:
    total = int(float(row.get("total_netshort") or 0))
    a50, a50_time = a50_text(cfg)
    title = "A50 + 净空单 %s" % ("盘前" if mode == "morning" else "盘后")
    d8 = (total - 80000) / 10000
    d9 = (total - 90000) / 10000
    d13 = (total - 130000) / 10000
    parts = []
    for p in PRODUCTS:
        parts.append("%s %.2f万" % (p, int(float(row.get("%s_net" % p) or 0)) / 10000))
    lines = [
        "## %s" % title,
        "",
        "> %s" % a50,
        ("> 行情时间 %s" % a50_time) if a50_time else "",
        "",
        "**主要玩家净空单（%s）**：%.2f 万手" % (row.get("date", "—"), total / 10000),
        "**区间**：%s" % zone(total),
        "**分项**：%s" % " · ".join(parts),
        "**距离**：8万 %+.2f万｜9万 %+.2f万｜13万 %+.2f万" % (d8, d9, d13),
        "",
        "规则：<9万考虑建仓，<8万最好，>13万见顶清仓。",
        "仅为数据参考，不构成投资建议。",
    ]
    w_body = "\n".join(x for x in lines if x != "")
    sc_body = "\n".join(x for x in lines if x != "" and not x.startswith("## "))
    return title, sc_body, w_body


def push(cfg: dict, title: str, w_body: str, sc_body: str, dry_run: bool) -> tuple[bool, dict]:
    channels = active_channels(cfg)
    results = {}
    if not channels:
        log("没有可用推送通道（检查 channels / WECOM_KEY / SCKEY / WECHAT_BOT_TOKEN）")
    for ch in channels:
        if ch == "wecom":
            results[ch] = push_wecom(cfg, title, w_body, dry_run)
        elif ch == "wechat":
            results[ch] = push_wechat(cfg, title, sc_body, dry_run)
        elif ch == "serverchan":
            results[ch] = push_serverchan(cfg, title, sc_body, dry_run)
    ok = any(results.values())
    if dry_run:
        log("[dry-run] %s\n%s" % (title, w_body))
    return ok, results


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["morning", "evening", "test"], default="evening")
    ap.add_argument("--date", help="YYYY-MM-DD；默认今天")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--config", default=str(BASE / "config.json"))
    args = ap.parse_args()
    cfg = load_config(args.config)
    now = datetime.now(TZ)
    target = date.fromisoformat(args.date) if args.date else now.date()

    if args.mode == "test":
        title = "A50 + 净空单 通道测试"
        body = "看到这条说明 A50 通道和净空单合并报告已打通。\n仅为数据参考，不构成投资建议。"
        ok, results = push(cfg, title, body, body, args.dry_run)
        log("test channels: %s" % results)
        return 0 if ok else 1

    if args.mode == "morning":
        row = latest_row()
        if row is None:
            row = fetch_latest(target)
        if row is None:
            log("没有净空单历史；先跑一次 --mode evening")
            return 1
    else:
        row = None
        # 先试目标日；取不到再往前找最近可用交易日
        row = fetch_latest(target)
        if row is None:
            row = latest_row()
            if row is None:
                log("净空单数据取不到，且没有历史")
                return 1
            log("今日数据未更新，使用历史 %s" % row.get("date"))
            row = dict(row, date=row.get("date"))
            if not args.dry_run:
                # 不把旧数据当作今天写入；只在消息里标注
                pass
        if row and row.get("date") == target.isoformat() and not args.dry_run:
            rows = read_hist()
            rows = [r for r in rows if r.get("date") != row["date"]] + [row]
            write_hist(rows)

    title, sc_body, w_body = build_message(cfg, row, args.mode)
    ok, results = push(cfg, title, w_body, sc_body, args.dry_run)
    log("push results: %s" % results)
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
