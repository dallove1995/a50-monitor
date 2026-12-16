#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""富时中国A50期货（新浪外盘 hf_CHA50CFD）5 分钟采样 + 翻红/翻绿、5 分钟急涨急跌推送。

纯标准库，无第三方依赖。

提醒规则（可分别开关）：
  1) 翻红：涨跌幅由 ≤0 变成 >0（相对昨结算）
  2) 翻绿：涨跌幅由 ≥0 变成 <0
  3) 5 分钟急涨/急跌：当前价相对约 5 分钟前的采样点变动 ≥ m5_pct
  4) 价位/涨跌幅阈值：可选，默认关闭

推送通道（channels 指定，可同时开）：
  - wecom      企业微信群机器人，条数不限（每分钟 20 条上限，远够用）
  - serverchan Server酱，免费版每天 5 条，受 max_push_per_day 约束
  - wechat     微信 ClawBot（DSH 桥接的 iLink bot），需要 WECHAT_BOT_TOKEN / WECHAT_TO_USER

用法：
  python3 a50_monitor.py --once            # 采一次样（云端 cron 用这个）
  python3 a50_monitor.py --loop            # 本机常驻，按 interval 秒循环
  python3 a50_monitor.py --summary         # 打印最近 24h 统计
  可选：--dry-run 只打印将要推送的内容，不真的发
       --config PATH 指定配置文件

密钥读取顺序：环境变量 WECOM_KEY / SCKEY > config.json。
"""

from __future__ import annotations

import argparse
import base64
import csv
import json
import os
import re
import secrets
import sys
import time
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone

TZ = timezone(timedelta(hours=8))  # 北京时间
SINA_URL = "https://hq.sinajs.cn/list={symbol}"
MINLINE_URL = ("https://stock.finance.sina.com.cn/futures/api/jsonp.php/var%20t=/"
                "GlobalFuturesService.getGlobalFuturesMinLine?symbol={sym}")
FX_MINLINE_URL = ("https://vip.stock.finance.sina.com.cn/forex/api/jsonp.php/var%20t=/"
                  "NewForexService.getMinKline?symbol={sym}&scale=5&datalen=60")
SERVERCHAN_URL = "https://sctapi.ftqq.com/{key}.send"
WECOM_URL = "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key={key}"
WECOM_LIMIT_BYTES = 4000  # 企业微信 markdown 上限 4096 字节，留余量
WECHAT_DEFAULT_BASE = "https://ilinkai.weixin.qq.com"
WECHAT_APP_ID = "bot"
WECHAT_CLIENT_VERSION = 1293  # 0.5.13 -> 0x00050d
WECHAT_LIMIT_CHARS = 1500

FIELDS = [
    "ts_iso", "quote_date", "quote_time", "last", "high", "low", "open",
    "prev_settle", "position", "volume", "pct", "status",
]

DEFAULTS = {
    "symbol": "hf_CHA50CFD",
    # 通道
    "channels": ["wecom"],
    "wecom_key": "",
    "wecom_webhook": "",
    "sc_key": "",
    "serverchan_max_per_day": 5,
    # 微信 ClawBot（iLink bot）：token 放 GitHub Secret，不要写进仓库
    "wechat_bot_token": "",
    "wechat_to_user": "",
    "wechat_base_url": WECHAT_DEFAULT_BASE,
    # 翻红 / 翻绿
    "flip_alert": True,
    "flip_cooldown_min": 5,
    # 用分钟线补抓两次采样之间的短暂翻红/翻绿（失败时自动退回采样点比较）
    "flip_minute_bars": True,
    # 外盘先行：纳指期货 / 离岸人民币急动而 A50 未跟上
    "ext_lead": True,
    "ext_assets": [
        {"symbol": "hf_NQ", "name": "纳指期货", "m5_pct": 0.3, "invert": False},
        {"symbol": "fx_susdcnh", "name": "离岸人民币", "m5_pct": 0.06, "invert": True},
    ],
    "ext_follow_pct": 0.05,
    "ext_cooldown_min": 30,
    # 量仓异动：单分钟放量 / 持仓量跳变
    "flow_alert": True,
    "flow_vol_ratio": 3.0,
    "flow_vol_avg_min": 20,
    "flow_position_pct": 0.3,
    "flow_cooldown_min": 20,
    # VWAP 与开盘区间
    "vwap_alert": True,
    "vwap_dev_pct": 0.2,
    "vwap_ext_pct": 0.5,
    "vwap_cooldown_min": 30,
    "vwap_ext_cooldown_min": 60,
    "open_range_min": 15,
    # 5 分钟斜率
    "m5_pct": 0.2,
    "m5_window_sec": 300,
    "m5_tolerance_sec": 180,
    "m5_cooldown_min": 15,
    # 当日累计涨跌幅档位：每档每天只提醒一次（抓缓慢单边）
    "day_tiers": [0.5, 0.75, 1.0, 1.5, 2.0],
    # 中长窗口累计变动（秒, 百分比），采样间隔被拉长时也能用
    "windows": [
        {"seconds": 3600, "pct": 0.3},
        {"seconds": 7200, "pct": 0.5},
    ],
    "window_cooldown_min": 45,
    # 旧的价位 / 涨跌幅阈值，默认关闭
    "upper": None,
    "lower": None,
    "pct_alert": 0,
    "price_cooldown_min": 30,
    # 通用
    "stale_after_min": 20,
    "csv_path": "data/a50.csv",
    "state_path": "data/state.json",
    "interval_sec": 300,
}


def log(msg: str) -> None:
    print("[%s] %s" % (datetime.now(TZ).strftime("%H:%M:%S"), msg), flush=True)


def load_config(path: str) -> dict:
    cfg = dict(DEFAULTS)
    if path and os.path.exists(path):
        with open(path, "r", encoding="utf-8") as f:
            cfg.update(json.load(f))
    # 旧配置里的 max_push_per_day 兼容
    if "max_push_per_day" in cfg and "serverchan_max_per_day" not in cfg:
        cfg["serverchan_max_per_day"] = cfg["max_push_per_day"]
    cfg["wecom_key"] = os.environ.get("WECOM_KEY") or cfg.get("wecom_key", "")
    cfg["sc_key"] = os.environ.get("SCKEY") or cfg.get("sc_key", "")
    cfg["wechat_bot_token"] = (os.environ.get("WECHAT_BOT_TOKEN") or cfg.get("wechat_bot_token", "")).strip()
    cfg["wechat_to_user"] = (os.environ.get("WECHAT_TO_USER") or cfg.get("wechat_to_user", "")).strip()
    cfg["wechat_base_url"] = (os.environ.get("WECHAT_BASE_URL") or cfg.get("wechat_base_url") or WECHAT_DEFAULT_BASE).rstrip("/")
    return cfg


# ---------------------------------------------------------------- 行情


def fetch_quote(symbol: str, retries: int = 3) -> str:
    url = SINA_URL.format(symbol=symbol)
    req = urllib.request.Request(
        url,
        headers={
            "Referer": "https://finance.sina.com.cn/",
            "User-Agent": "Mozilla/5.0 (a50-monitor)",
        },
    )
    last_err = None
    for i in range(retries):
        try:
            with urllib.request.urlopen(req, timeout=10) as r:
                raw = r.read()
            text = raw.decode("gbk", "replace").strip()
            if '="' in text:
                return text.split('="', 1)[1].rstrip('";')
            last_err = ValueError("unexpected payload: %r" % text[:120])
        except Exception as e:  # noqa: BLE001
            last_err = e
        if i < retries - 1:
            time.sleep(2 * (i + 1))
    raise RuntimeError("fetch failed: %s" % last_err)


def fetch_minute_bars(symbol: str, timeout: int = 10) -> list[tuple[datetime, float]]:
    """取新浪分钟线，返回 [(北京时间, 价格)]。失败抛异常，由调用方降级。"""
    sym = symbol.split("_")[-1]
    req = urllib.request.Request(
        MINLINE_URL.format(sym=sym),
        headers={
            "Referer": "https://finance.sina.com.cn/",
            "User-Agent": "Mozilla/5.0 (a50-monitor)",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as r:
        raw = r.read().decode("gbk", "replace")
    m = re.search(r"var t=\((.*)\);?\s*$", raw, re.S)
    if not m:
        raise ValueError("unexpected minline payload: %r" % raw[:120])
    data = json.loads(m.group(1))
    out: list[tuple[datetime, float, float, float, float]] = []
    for row in data.get("minLine_1d") or []:
        try:
            if len(row) >= 10:
                price, vol, pos, avg = float(row[5]), float(row[6]), float(row[7]), float(row[8])
            else:
                price, vol, pos, avg = float(row[1]), float(row[2]), float(row[3]), float(row[4])
            ts = datetime.strptime(row[-1], "%Y-%m-%d %H:%M:%S").replace(tzinfo=TZ)
        except (TypeError, ValueError, IndexError):
            continue
        out.append((ts, price, vol, pos, avg))
    return out


def fetch_fx_minute(symbol: str, timeout: int = 10) -> list[tuple[datetime, float]]:
    """取新浪外汇 5 分钟线，返回 [(北京时间, 收盘价)]。"""
    req = urllib.request.Request(
        FX_MINLINE_URL.format(sym=symbol),
        headers={
            "Referer": "https://finance.sina.com.cn/",
            "User-Agent": "Mozilla/5.0 (a50-monitor)",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as r:
        raw = r.read().decode("gbk", "replace")
    m = re.search(r"var t=\((.*)\);?\s*$", raw, re.S)
    if not m:
        raise ValueError("unexpected fx payload: %r" % raw[:120])
    out: list[tuple[datetime, float]] = []
    for row in json.loads(m.group(1)):
        try:
            ts = datetime.strptime(row["d"], "%Y-%m-%d %H:%M:%S").replace(tzinfo=TZ)
            out.append((ts, float(row["c"])))
        except (KeyError, TypeError, ValueError):
            continue
    return out


def ext_m5_change(asset: dict, now: datetime, timeout: int = 10) -> dict | None:
    """外盘/汇率约 5 分钟涨跌幅；invert=True 时取反，使正数代表利好 A50。行情过旧返回 None。"""
    sym = asset["symbol"]
    if sym.startswith("fx_"):
        bars = fetch_fx_minute(sym, timeout)
    else:
        bars = [(t, p) for t, p, *_ in fetch_minute_bars(sym, timeout)]
    bars.sort(key=lambda x: x[0])
    if len(bars) < 2:
        return None
    last_ts, last = bars[-1]
    if (now - last_ts).total_seconds() > 20 * 60:
        return None
    ref = None
    for ts, price in bars:
        if ts <= last_ts - timedelta(minutes=5):
            ref = (ts, price)
    if ref is None or not ref[1]:
        return None
    raw = (last / ref[1] - 1.0) * 100.0
    eff = -raw if asset.get("invert") else raw
    return {"symbol": sym, "name": asset.get("name") or sym, "m5": eff, "raw": raw, "last": last}


def parse_quote(payload: str) -> dict:
    parts = payload.split(",")
    if len(parts) < 14:
        raise ValueError("field count %d < 14: %r" % (len(parts), payload))
    parts += [""] * (15 - len(parts))

    def f(idx: int) -> float:
        try:
            return float(parts[idx])
        except (TypeError, ValueError):
            return 0.0

    last = f(0)
    prev_settle = f(7)
    pct = (last - prev_settle) / prev_settle * 100.0 if prev_settle else 0.0
    return {
        "last": last,
        "high": f(4),
        "low": f(5),
        "quote_time": parts[6],
        "prev_settle": prev_settle,
        "open": f(8),
        "position": f(9),
        "volume": f(14),
        "quote_date": parts[12],
        "name": parts[13],
        "pct": round(pct, 3),
    }


def quote_age_min(q: dict, now: datetime | None = None) -> float:
    now = now or datetime.now(TZ)
    try:
        dt = datetime.strptime("%s %s" % (q["quote_date"], q["quote_time"]), "%Y-%m-%d %H:%M:%S")
        dt = dt.replace(tzinfo=TZ)
        return (now - dt).total_seconds() / 60.0
    except Exception:  # noqa: BLE001
        return 1e9


# ---------------------------------------------------------------- 历史与状态


def read_rows(path: str) -> list[dict]:
    if not os.path.exists(path):
        return []
    rows = []
    with open(path, "r", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            try:
                r["_ts"] = datetime.strptime(r["ts_iso"], "%Y-%m-%d %H:%M:%S").replace(tzinfo=TZ)
                r["_last"] = float(r["last"])
                r["_pct"] = float(r["pct"])
            except Exception:  # noqa: BLE001
                continue
            rows.append(r)
    return rows


def append_csv(path: str, row: dict) -> None:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    new_file = not os.path.exists(path)
    with open(path, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        if new_file:
            w.writeheader()
        w.writerow({k: row.get(k, "") for k in FIELDS})


def load_state(path: str) -> dict:
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return {}


def save_state(path: str, st: dict) -> None:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(st, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)


# ---------------------------------------------------------------- 信号检测


def find_ref(history: list[dict], target: datetime, tol_sec: float) -> dict | None:
    """找时间上最接近 target 的历史采样点，偏差超过 tol_sec 则视为缺失。"""
    best = None
    best_gap = None
    for r in history:
        gap = abs((r["_ts"] - target).total_seconds())
        if best_gap is None or gap < best_gap:
            best, best_gap = r, gap
    if best is None or best_gap > tol_sec:
        return None
    return best


def detect(q: dict, cfg: dict, now: datetime, history: list[dict], age_min: float,
           st: dict | None = None,
           minute_bars: list[tuple] | None = None,
           ext: list[dict] | None = None) -> list[dict]:
    """返回本次触发的信号列表。每个信号：kind / title / detail / cooldown / dir。"""
    if age_min > float(cfg["stale_after_min"]):
        return []

    st = st or {}
    signals: list[dict] = []

    # 分钟线统一成 (时间, 价格, 分钟成交量, 持仓量, 均价)
    bars: list[tuple[datetime, float, float, float, float]] = []
    for b in (minute_bars or []):
        try:
            bts = b[0]
            price = float(b[1])
            vol = float(b[2]) if len(b) > 2 else 0.0
            pos = float(b[3]) if len(b) > 3 else 0.0
            avg = float(b[4]) if len(b) > 4 else 0.0
        except (TypeError, ValueError):
            continue
        bars.append((bts, price, vol, pos, avg))

    # 0) 当日累计涨跌幅档位（缓慢单边也能抓到；每档每天只报一次）
    done = set(st.get("day_tiers_done") or [])
    day = q["quote_date"]
    for tier in sorted(float(x) for x in (cfg.get("day_tiers") or [])):
        for direction, signed in (("down", -1.0), ("up", 1.0)):
            if signed * q["pct"] < tier - 1e-9:
                continue
            # 昨结变了就是换了交易日（17:00 夜盘属于下一交易日），档位要重新计
            key = "%s|%s|%.2f|%.2f" % (day, direction, tier, q["prev_settle"])
            if key in done:
                continue
            signals.append({
                "kind": "tier_%s_%.2f" % (direction, tier), "dir": direction, "cooldown": 0,
                "day_key": key,
                "title": "当日%s至 %.2f%%" % ("跌" if direction == "down" else "涨", tier),
                "detail": "当日涨跌幅已达 %+.2f%%，跨过 %.2f%% 档（昨结 %.2f，现价 %.2f）"
                          % (q["pct"], tier, q["prev_settle"], q["last"]),
            })

    # 1) 翻红 / 翻绿：与上一个采样点的涨跌幅符号比较
    prev = history[-1] if history else None
    if cfg.get("flip_alert") and prev is not None:
        prev_age = (now - prev["_ts"]).total_seconds() / 60.0
        if prev_age <= float(cfg["stale_after_min"]):
            try:
                prev_ps = float(prev.get("prev_settle") or 0.0)
            except (TypeError, ValueError):
                prev_ps = 0.0
            same_settle = (not prev_ps) or abs(prev_ps - float(q["prev_settle"])) <= 1e-6
            if not same_settle:
                log("昨结已变化（换交易日），跳过翻红/翻绿比较")
            else:
                # 把上一个采样点到现在之间的分钟线接进来，捕捉两次采样之间的短暂翻色
                series: list[tuple[datetime, float]] = [(prev["_ts"], prev["_pct"])]
                used_bars = False
                if minute_bars:
                    for b in minute_bars:
                        bts, price = b[0], float(b[1])
                        if bts <= prev["_ts"] or bts > now:
                            continue
                        used_bars = True
                        series.append((bts, (price / q["prev_settle"] - 1.0) * 100.0 if q["prev_settle"] else 0.0))
                if not used_bars:
                    series.append((now, q["pct"]))
                last_ev: dict[str, tuple[datetime, float, float]] = {}
                for (_, p0), (t1, p1) in zip(series, series[1:]):
                    if p0 <= 0 < p1:
                        last_ev["up"] = (t1, p0, p1)
                    elif p0 >= 0 > p1:
                        last_ev["down"] = (t1, p0, p1)
                src = "分钟线" if used_bars else "采样点"
                if "up" in last_ev:
                    t1, p0, p1 = last_ev["up"]
                    signals.append({
                        "kind": "flip_up", "dir": "up", "cooldown": cfg["flip_cooldown_min"],
                        "title": "翻红",
                        "detail": "涨跌幅由 %+.3f%% 转为 %+.3f%%，由绿转红（%s %s，现价 %.2f）"
                                  % (p0, p1, src, t1.strftime("%H:%M"), q["last"]),
                    })
                if "down" in last_ev:
                    t1, p0, p1 = last_ev["down"]
                    signals.append({
                        "kind": "flip_down", "dir": "down", "cooldown": cfg["flip_cooldown_min"],
                        "title": "翻绿",
                        "detail": "涨跌幅由 %+.3f%% 转为 %+.3f%%，由红转绿（%s %s，现价 %.2f）"
                                  % (p0, p1, src, t1.strftime("%H:%M"), q["last"]),
                    })

    # 1.5) 量仓异动：单分钟放量 / 持仓量跳变
    if cfg.get("flow_alert") and bars:
        n_avg = int(cfg.get("flow_vol_avg_min") or 20)
        ratio = float(cfg.get("flow_vol_ratio") or 3.0)
        win_from = prev["_ts"] if prev is not None else now - timedelta(minutes=5)
        best = None
        for idx in range(1, len(bars)):
            b = bars[idx]
            if b[0] <= win_from or b[0] > now or b[2] <= 0:
                continue
            hist = [x[2] for x in bars[max(0, idx - n_avg):idx] if x[2] > 0]
            if len(hist) < 5:
                continue
            avgv = sum(hist) / len(hist)
            if avgv <= 0:
                continue
            r = b[2] / avgv
            if r >= ratio and (best is None or r > best[0]):
                best = (r, b, avgv, bars[idx - 1][1])
        if best is not None:
            r, b, avgv, prev_price = best
            signals.append({
                "kind": "flow_vol", "dir": "up" if b[1] >= prev_price else "down",
                "cooldown": cfg["flow_cooldown_min"],
                "title": "放量异动 %.1f 倍" % r,
                "detail": "%s 分钟成交 %.0f 手，是前 %d 分钟均量 %.0f 的 %.1f 倍（价格 %.2f）"
                          % (b[0].strftime("%H:%M"), b[2], n_avg, avgv, r, b[1]),
            })
        pos_last = bars[-1][3]
        pos_ref = None
        for b in bars:
            if b[0] <= now - timedelta(minutes=5):
                pos_ref = b
        if pos_last > 0 and pos_ref is not None and pos_ref[3] > 0:
            chg = (pos_last / pos_ref[3] - 1.0) * 100.0
            thr_pos = float(cfg.get("flow_position_pct") or 0.3)
            if abs(chg) >= thr_pos:
                signals.append({
                    "kind": "flow_pos", "dir": "up" if chg > 0 else "down",
                    "cooldown": cfg["flow_cooldown_min"],
                    "title": "持仓量异动 %+.2f%%" % chg,
                    "detail": "5 分钟持仓量由 %.0f 变为 %.0f（%+.2f%%）" % (pos_ref[3], pos_last, chg),
                })

    # 1.6) VWAP 与开盘区间
    if cfg.get("vwap_alert") and bars:
        session_start = bars[0][0]
        for a, b in zip(bars, bars[1:]):
            if (b[0] - a[0]).total_seconds() > 20 * 60:
                session_start = b[0]
        sess = [b for b in bars if b[0] >= session_start]
        vwap = sess[-1][4] if sess else 0.0
        if vwap <= 0 and sess:
            tv = sum(b[2] for b in sess)
            vwap = sum(b[1] * b[2] for b in sess) / tv if tv > 0 else 0.0
        if sess and vwap > 0:
            dev = (q["last"] / vwap - 1.0) * 100.0
            orng = [b for b in sess
                    if b[0] < session_start + timedelta(minutes=int(cfg.get("open_range_min") or 15))]
            or_hi = max(b[1] for b in orng) if orng else None
            or_lo = min(b[1] for b in orng) if orng else None
            thr = float(cfg.get("vwap_dev_pct") or 0.2)
            if or_hi is not None:
                if dev >= thr and q["last"] > or_hi:
                    signals.append({
                        "kind": "vwap_break_up", "dir": "up", "cooldown": cfg["vwap_cooldown_min"],
                        "title": "站上 VWAP 并突破开盘区间",
                        "detail": "现价 %.2f，VWAP %.2f（%+.2f%%），开盘 %d 分钟上沿 %.2f"
                                  % (q["last"], vwap, dev, int(cfg.get("open_range_min") or 15), or_hi),
                    })
                elif dev <= -thr and q["last"] < or_lo:
                    signals.append({
                        "kind": "vwap_break_down", "dir": "down", "cooldown": cfg["vwap_cooldown_min"],
                        "title": "跌破 VWAP 并跌破开盘区间",
                        "detail": "现价 %.2f，VWAP %.2f（%+.2f%%），开盘 %d 分钟下沿 %.2f"
                                  % (q["last"], vwap, dev, int(cfg.get("open_range_min") or 15), or_lo),
                    })
            ext_thr = float(cfg.get("vwap_ext_pct") or 0.5)
            if dev >= ext_thr:
                signals.append({
                    "kind": "vwap_ext_up", "dir": "up", "cooldown": cfg["vwap_ext_cooldown_min"],
                    "title": "偏离 VWAP +%.2f%%" % dev,
                    "detail": "现价 %.2f 高于 VWAP %.2f 达 %+.2f%%，短线偏热，可能回归"
                              % (q["last"], vwap, dev),
                })
            elif dev <= -ext_thr:
                signals.append({
                    "kind": "vwap_ext_down", "dir": "down", "cooldown": cfg["vwap_ext_cooldown_min"],
                    "title": "偏离 VWAP %.2f%%" % dev,
                    "detail": "现价 %.2f 低于 VWAP %.2f 达 %+.2f%%，短线偏冷，可能回归"
                              % (q["last"], vwap, dev),
                })

    # 1.7) 外盘先行：纳指期货 / 离岸人民币急动而 A50 未跟上
    if cfg.get("ext_lead") and ext:
        ref5 = find_ref(history, now - timedelta(minutes=5), 180.0)
        if ref5 is not None and ref5["_last"]:
            a50_m5 = (q["last"] / ref5["_last"] - 1.0) * 100.0
            follow = float(cfg.get("ext_follow_pct") or 0.05)
            ups, downs = [], []
            for asset in ext:
                if not asset:
                    continue
                mv = float(asset.get("m5") or 0.0)
                thr = float(asset.get("m5_pct") or 0.0)
                if thr <= 0:
                    continue
                if mv >= thr and a50_m5 < follow:
                    ups.append((asset, mv))
                elif mv <= -thr and a50_m5 > -follow:
                    downs.append((asset, mv))
            for label, items, kind, title in (
                    ("up", ups, "ext_lead_up", "外盘先行：可能补涨"),
                    ("down", downs, "ext_lead_down", "外盘先行：可能补跌")):
                if not items:
                    continue
                detail = "；".join("%s 5 分钟 %+.2f%%" % (a.get("name") or a.get("symbol"), mv)
                                   for a, mv in items)
                detail += "；A50 同期 %+.2f%%，可能%s" % (a50_m5, "补涨" if label == "up" else "补跌")
                signals.append({
                    "kind": kind, "dir": label, "cooldown": cfg["ext_cooldown_min"],
                    "title": title, "detail": detail,
                })

    # 2) 5 分钟斜率
    if cfg.get("m5_pct"):
        window = float(cfg["m5_window_sec"])
        ref = find_ref(history, now - timedelta(seconds=window), float(cfg["m5_tolerance_sec"]))
        if ref is None:
            log("5 分钟参考点缺失（采样间隔不齐或刚启动），本次跳过斜率判断")
        else:
            move = (q["last"] / ref["_last"] - 1.0) * 100.0 if ref["_last"] else 0.0
            span = (now - ref["_ts"]).total_seconds()
            if move >= float(cfg["m5_pct"]):
                signals.append({
                    "kind": "m5_up", "dir": "up", "cooldown": cfg["m5_cooldown_min"],
                    "title": "5分钟急涨 +%.2f%%" % move,
                    "detail": "%d 秒内从 %.2f 涨到 %.2f（+%.2f%%）" % (span, ref["_last"], q["last"], move),
                })
            elif move <= -float(cfg["m5_pct"]):
                signals.append({
                    "kind": "m5_down", "dir": "down", "cooldown": cfg["m5_cooldown_min"],
                    "title": "5分钟急跌 %.2f%%" % move,
                    "detail": "%d 秒内从 %.2f 跌到 %.2f（%.2f%%）" % (span, ref["_last"], q["last"], move),
                })

    # 2.5) 中长窗口累计变动（采样稀疏时的主要抓手）
    for w in (cfg.get("windows") or []):
        sec = float(w["seconds"])
        pct = float(w["pct"])
        tol = max(600.0, min(2700.0, sec * 0.5))
        ref = find_ref(history, now - timedelta(seconds=sec), tol)
        if ref is None:
            continue
        move = (q["last"] / ref["_last"] - 1.0) * 100.0 if ref["_last"] else 0.0
        mins = int(sec // 60)
        span = int((now - ref["_ts"]).total_seconds() // 60)
        if move >= pct:
            signals.append({
                "kind": "win%d_up" % mins, "dir": "up", "cooldown": cfg["window_cooldown_min"],
                "title": "约%d分钟累计 +%.2f%%" % (span, move),
                "detail": "约 %d 分钟前 %.2f → 现在 %.2f（+%.2f%%）" % (span, ref["_last"], q["last"], move),
            })
        elif move <= -pct:
            signals.append({
                "kind": "win%d_down" % mins, "dir": "down", "cooldown": cfg["window_cooldown_min"],
                "title": "约%d分钟累计 %.2f%%" % (span, move),
                "detail": "约 %d 分钟前 %.2f → 现在 %.2f（%.2f%%）" % (span, ref["_last"], q["last"], move),
            })

    # 3) 可选价位 / 涨跌幅阈值（默认关闭）
    if cfg.get("upper") is not None and q["last"] >= float(cfg["upper"]):
        signals.append({"kind": "upper", "dir": "up", "cooldown": cfg["price_cooldown_min"],
                        "title": "上破 %.2f" % float(cfg["upper"]), "detail": "最新 %.2f" % q["last"]})
    if cfg.get("lower") is not None and q["last"] <= float(cfg["lower"]):
        signals.append({"kind": "lower", "dir": "down", "cooldown": cfg["price_cooldown_min"],
                        "title": "下破 %.2f" % float(cfg["lower"]), "detail": "最新 %.2f" % q["last"]})
    pa = float(cfg.get("pct_alert") or 0)
    if pa and abs(q["pct"]) >= pa:
        signals.append({"kind": "pct_up" if q["pct"] > 0 else "pct_down",
                        "dir": "up" if q["pct"] > 0 else "down",
                        "cooldown": cfg["price_cooldown_min"],
                        "title": "涨跌幅 %+.2f%%" % q["pct"],
                        "detail": "触发 ±%.2f%% 阈值" % pa})

    return signals


def active_channels(cfg: dict) -> list[str]:
    """返回当前真正可用的通道。"""
    out = []
    for ch in cfg.get("channels") or []:
        if ch == "wecom" and (cfg.get("wecom_key") or cfg.get("wecom_webhook")):
            out.append("wecom")
        elif ch == "serverchan" and cfg.get("sc_key"):
            out.append("serverchan")
        elif ch == "wechat" and cfg.get("wechat_bot_token") and cfg.get("wechat_to_user"):
            out.append("wechat")
    return out


def gate(signals: list[dict], st: dict, cfg: dict, now: datetime, channels: list[str]) -> tuple[list[dict], list[str]]:
    """按每类信号的冷却时间过滤；Server酱 额外受每天条数上限约束（企业微信不限）。"""
    today = now.strftime("%Y-%m-%d")
    if st.get("push_day") != today:
        st["push_day"] = today
        st["push_count"] = 0
    kind_ts = st.setdefault("kind_last_ts", {})
    kept, dropped = [], []
    for s in signals:
        last = kind_ts.get(s["kind"])
        if last:
            try:
                last_dt = datetime.strptime(last, "%Y-%m-%d %H:%M:%S").replace(tzinfo=TZ)
                if (now - last_dt).total_seconds() < float(s["cooldown"]) * 60:
                    dropped.append("%s（冷却中）" % s["title"])
                    continue
            except Exception:  # noqa: BLE001
                pass
        kept.append(s)
    quota_bound = "serverchan" in channels and "wecom" not in channels
    if kept and quota_bound and int(st.get("push_count", 0)) >= int(cfg["serverchan_max_per_day"]):
        dropped.extend("%s（Server酱 当日配额已用完）" % s["title"] for s in kept)
        kept = []
    return kept, dropped


# ---------------------------------------------------------------- 消息


def rules_text(cfg: dict) -> str:
    """把当前启用的规则拼成一句话，放进推送正文。"""
    parts = []
    if cfg.get("flip_alert"):
        parts.append("翻红/翻绿变号")
    if cfg.get("m5_pct"):
        parts.append("5分钟≥%.2f%%" % float(cfg["m5_pct"]))
    if cfg.get("ext_lead"):
        parts.append("外盘先行")
    if cfg.get("flow_alert"):
        parts.append("放量/持仓异动")
    if cfg.get("vwap_alert"):
        parts.append("VWAP/开盘区间")
    for w in (cfg.get("windows") or []):
        parts.append("%d分钟≥%.2f%%" % (int(float(w["seconds"]) // 60), float(w["pct"])))
    tiers = cfg.get("day_tiers") or []
    if tiers:
        parts.append("当日" + "/".join("%.2f%%" % float(t) for t in tiers))
    return "规则：" + "、".join(parts) if parts else "规则：未启用"


def format_bodies(signals: list[dict], q: dict, cfg: dict) -> tuple[str, str, str]:
    """返回 (标题, Server酱正文, 企业微信markdown正文)。"""
    head = signals[0]["title"] if len(signals) == 1 else "%s 等 %d 项触发" % (signals[0]["title"], len(signals))
    title = "A50 %s  %.2f (%+.2f%%)" % (head, q["last"], q["pct"])

    def color(sig: dict, text: str) -> str:
        return '<font color="%s">%s</font>' % ("warning" if sig["dir"] == "up" else "info", text)

    lines = [
        "**最新价**：%.2f （%+.2f%%）" % (q["last"], q["pct"]),
        "**行情时间**：%s %s" % (q["quote_date"], q["quote_time"]),
        "**昨结算**：%.2f" % q["prev_settle"],
        "",
        "### 触发",
    ]
    lines += ["- **%s**：%s" % (s["title"], s["detail"]) for s in signals]
    lines += [
        "",
        "- 最高 / 最低：%.2f / %.2f" % (q["high"], q["low"]),
        "- 今开 / 昨结：%.2f / %.2f" % (q["open"], q["prev_settle"]),
        "- 持仓 / 成交：%.0f / %.0f" % (q["position"], q["volume"]),
        "",
        rules_text(cfg),
        "数据源：新浪外盘期货 hf_CHA50CFD",
    ]
    body = "\n".join(lines)

    # 企业微信版：标题栏 + 彩色关键行，并受 4096 字节限制
    w_lines = [
        "## %s" % title,
        "",
        "> 最新价 %s" % color(signals[0], "%.2f（%+.2f%%）" % (q["last"], q["pct"])),
        "> 行情时间 %s %s" % (q["quote_date"], q["quote_time"]),
        "> 昨结算 %.2f" % q["prev_settle"],
        "",
        "**触发**",
    ]
    w_lines += ["- %s：%s" % (color(s, "**%s**" % s["title"]), s["detail"]) for s in signals]
    w_lines += [
        "",
        "最高/最低 %.2f / %.2f　今开/昨结 %.2f / %.2f" % (q["high"], q["low"], q["open"], q["prev_settle"]),
        "持仓 %.0f　成交 %.0f" % (q["position"], q["volume"]),
        "",
        rules_text(cfg),
    ]
    w_body = "\n".join(w_lines)
    if len(w_body.encode("utf-8")) > WECOM_LIMIT_BYTES:
        tail = "\n…（内容过长已截断）"
        budget = WECOM_LIMIT_BYTES - len(tail.encode("utf-8"))
        w_body = w_body.encode("utf-8")[:budget].decode("utf-8", "ignore") + tail
    return title, body, w_body


# ---------------------------------------------------------------- 推送


def push_wecom(cfg: dict, title: str, body: str, dry_run: bool = False) -> bool:
    key = cfg.get("wecom_key", "")
    url = cfg.get("wecom_webhook") or (WECOM_URL.format(key=key) if key else "")
    if not url:
        log("未配置企业微信机器人，跳过")
        return False
    payload = {"msgtype": "markdown", "markdown": {"content": body}}
    if dry_run:
        log("[dry-run][企业微信] %s\n%s" % (title, body))
        return True
    req = urllib.request.Request(
        url,
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            resp = json.loads(r.read().decode("utf-8", "replace"))
        if resp.get("errcode") == 0:
            log("企业微信推送成功：%s" % title)
            return True
        log("企业微信推送被拒：%s" % resp)
        return False
    except Exception as e:  # noqa: BLE001
        log("企业微信推送异常：%s" % e)
        return False


def plain_text(text: str) -> str:
    """把 markdown 正文压成微信里可读的纯文本。"""
    out = []
    for line in text.splitlines():
        line = line.replace("**", "").replace("`", "")
        line = line.lstrip("> ").rstrip()
        if line.startswith("#"):
            line = line.lstrip("# ").strip()
        out.append(line)
    return "\n".join(out)


def push_wechat(cfg: dict, title: str, body: str, dry_run: bool = False) -> bool:
    token = cfg.get("wechat_bot_token", "")
    to_user = cfg.get("wechat_to_user", "")
    base = cfg.get("wechat_base_url") or WECHAT_DEFAULT_BASE
    if not token or not to_user:
        log("未配置微信 ClawBot（WECHAT_BOT_TOKEN / WECHAT_TO_USER），跳过")
        return False
    text = plain_text(title + "\n\n" + body).strip()
    if len(text) > WECHAT_LIMIT_CHARS:
        text = text[: WECHAT_LIMIT_CHARS - 10] + "\n…（已截断）"
    if dry_run:
        log("[dry-run][微信] %s" % text)
        return True
    uin = base64.b64encode(str(secrets.randbelow(2 ** 32)).encode("ascii")).decode("ascii")
    payload = {
        "msg": {
            "from_user_id": "",
            "to_user_id": to_user,
            "client_id": "a50-monitor:%d-%s" % (int(time.time() * 1000), uuid.uuid4().hex[:8]),
            "message_type": 2,
            "message_state": 2,
            "item_list": [{"type": 1, "text_item": {"text": text}}],
            "context_token": "",
            "run_id": "",
        },
        "base_info": {"channel_version": "0.5.13", "bot_agent": "a50-monitor"},
    }
    req = urllib.request.Request(
        base + "/ilink/bot/sendmessage",
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "AuthorizationType": "ilink_bot_token",
            "Authorization": "Bearer %s" % token,
            "X-WECHAT-UIN": uin,
            "iLink-App-Id": WECHAT_APP_ID,
            "iLink-App-ClientVersion": str(WECHAT_CLIENT_VERSION),
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            resp = json.loads(r.read().decode("utf-8", "replace"))
        if int(resp.get("ret", 0) or 0) == 0:
            log("微信推送成功：%s" % title)
            return True
        log("微信推送被拒：%s" % resp)
        return False
    except Exception as e:  # noqa: BLE001
        log("微信推送异常：%s" % e)
        return False


def push_serverchan(cfg: dict, title: str, body: str, dry_run: bool = False) -> bool:
    key = cfg.get("sc_key", "")
    if not key:
        log("未配置 Server酱 SendKey，跳过")
        return False
    if dry_run:
        log("[dry-run][Server酱] %s\n%s" % (title, body))
        return True
    req = urllib.request.Request(
        SERVERCHAN_URL.format(key=key),
        data=urllib.parse.urlencode({"title": title, "desp": body}).encode(),
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            resp = json.loads(r.read().decode("utf-8", "replace"))
        if resp.get("code") == 0:
            log("Server酱推送成功：%s" % title)
            return True
        log("Server酱推送被拒：%s" % resp)
        return False
    except Exception as e:  # noqa: BLE001
        log("Server酱推送异常：%s" % e)
        return False


def deliver(cfg: dict, signals: list[dict], q: dict, channels: list[str], dry_run: bool = False) -> tuple[bool, dict]:
    """向所有可用通道推送同一条消息；任一通道成功即视为已送达。"""
    title, sc_body, wc_body = format_bodies(signals, q, cfg)
    results = {}
    if "wecom" in channels:
        results["wecom"] = push_wecom(cfg, title, wc_body, dry_run)
    if "serverchan" in channels:
        results["serverchan"] = push_serverchan(cfg, title, sc_body, dry_run)
    if "wechat" in channels:
        results["wechat"] = push_wechat(cfg, title, sc_body, dry_run)
    ok = any(results.values())
    if not ok and results:
        log("全部通道推送失败，下个周期会重试")
    return ok, results


# ---------------------------------------------------------------- 主流程


def test_channels(cfg: dict, dry_run: bool = False) -> int:
    """发一条测试消息，用来确认 Webhook / SendKey 配对了。"""
    channels = active_channels(cfg)
    if not channels:
        log("没有可用通道：检查 channels、wecom_key/WECOM_KEY、sc_key/SCKEY、WECHAT_BOT_TOKEN/WECHAT_TO_USER")
        return 1
    try:
        q = parse_quote(fetch_quote(cfg["symbol"]))
    except Exception as e:  # noqa: BLE001
        log("取行情失败（不影响测试）：%s" % e)
        q = {"last": 0.0, "pct": 0.0, "quote_date": "-", "quote_time": "-", "prev_settle": 0.0,
             "high": 0.0, "low": 0.0, "open": 0.0, "position": 0.0, "volume": 0.0,
             "name": "富时中国A50期货"}
    sig = [{"kind": "test", "dir": "up", "cooldown": 0,
            "title": "通道测试", "detail": "看到这条说明推送已打通，正式提醒按阈值触发"}]
    log("向 %s 发送测试消息…" % "、".join(channels))
    ok, results = deliver(cfg, sig, q, channels, dry_run)
    log("结果：%s" % json.dumps(results, ensure_ascii=False))
    return 0 if ok else 1


def sample_once(cfg: dict, dry_run: bool = False) -> dict:
    q = parse_quote(fetch_quote(cfg["symbol"]))
    now = datetime.now(TZ)
    age = quote_age_min(q, now)
    stale = age > float(cfg["stale_after_min"])
    history = read_rows(cfg["csv_path"])
    channels = active_channels(cfg)

    st = load_state(cfg["state_path"])
    bars = None
    need_bars = ((cfg.get("flip_alert") and cfg.get("flip_minute_bars", True))
                 or cfg.get("flow_alert") or cfg.get("vwap_alert"))
    if not stale and need_bars:
        try:
            bars = fetch_minute_bars(cfg["symbol"])
        except Exception as e:  # noqa: BLE001
            log("分钟线获取失败，翻红翻绿/量仓/VWAP 退回：%s" % e)
            bars = None
    ext = None
    if not stale and cfg.get("ext_lead"):
        ext = []
        for asset in (cfg.get("ext_assets") or []):
            try:
                r = ext_m5_change(asset, now)
            except Exception as e:  # noqa: BLE001
                log("外盘 %s 取数失败：%s" % (asset.get("name") or asset.get("symbol"), e))
                r = None
            if r:
                r["m5_pct"] = float(asset.get("m5_pct") or 0.0)
                ext.append(r)
    signals = [] if stale else detect(q, cfg, now, history, age, st, bars, ext)
    kept, dropped = ([], []) if stale else gate(signals, st, cfg, now, channels)

    append_csv(cfg["csv_path"], {
        "ts_iso": now.strftime("%Y-%m-%d %H:%M:%S"),
        "quote_date": q["quote_date"], "quote_time": q["quote_time"],
        "last": "%.2f" % q["last"], "high": "%.2f" % q["high"], "low": "%.2f" % q["low"],
        "open": "%.2f" % q["open"], "prev_settle": "%.2f" % q["prev_settle"],
        "position": "%.0f" % q["position"], "volume": "%.0f" % q["volume"],
        "pct": "%.3f" % q["pct"],
        "status": ("stale" if stale else "ok") + ("" if not kept else "/" + ",".join(s["kind"] for s in kept)),
    })

    log("%.2f (%+.2f%%)  %s %s  %s" % (
        q["last"], q["pct"], q["quote_date"], q["quote_time"],
        "stale" if stale else ("ok" if not kept else "ok/" + ",".join(s["kind"] for s in kept))))
    for d in dropped:
        log("抑制：%s" % d)

    if kept:
        if not channels:
            log("没有可用推送通道，只写 CSV（检查 channels / WECOM_KEY / SCKEY）")
        else:
            ok, _ = deliver(cfg, kept, q, channels, dry_run)
            if ok:
                st["push_count"] = int(st.get("push_count", 0)) + 1
                st["last_push_ts"] = now.strftime("%Y-%m-%d %H:%M:%S")
                for s in kept:
                    st["kind_last_ts"][s["kind"]] = now.strftime("%Y-%m-%d %H:%M:%S")
                settle_s = "%.2f" % q["prev_settle"]
                keys = {k for k in (st.get("day_tiers_done") or [])
                        if k.split("|")[0] == q["quote_date"] or k.split("|")[-1] == settle_s}
                keys |= {s["day_key"] for s in kept if s.get("day_key")}
                st["day_tiers_done"] = sorted(keys)
    if stale:
        log("行情已 %d 分钟未更新，视为休市/停更，只记录" % age)
    save_state(cfg["state_path"], st)
    return q


def summary(cfg: dict, hours: int = 24) -> None:
    rows = read_rows(cfg["csv_path"])
    cutoff = datetime.now(TZ) - timedelta(hours=hours)
    rows = [r for r in rows if r["_ts"] >= cutoff]
    if not rows:
        log("最近 %dh 没有样本" % hours)
        return
    lasts = [r["_last"] for r in rows]
    flips = sum(1 for r in rows if "flip" in r.get("status", ""))
    m5 = sum(1 for r in rows if "m5" in r.get("status", ""))
    print("最近 %dh：%d 个样本，最新 %.2f，区间 %.2f–%.2f，均值 %.2f" % (
        hours, len(rows), lasts[-1], min(lasts), max(lasts), sum(lasts) / len(lasts)))
    print("其中翻红/翻绿 %d 次，5 分钟急涨/急跌 %d 次" % (flips, m5))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "config.json"))
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--loop", action="store_true")
    ap.add_argument("--summary", action="store_true")
    ap.add_argument("--test", action="store_true", help="发一条测试消息，验证通道配置")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    cfg = load_config(args.config)
    base = os.path.dirname(os.path.abspath(args.config))
    for k in ("csv_path", "state_path"):
        if not os.path.isabs(cfg[k]):
            cfg[k] = os.path.join(base, cfg[k])

    if args.summary:
        summary(cfg)
        return 0
    if args.test:
        return test_channels(cfg, args.dry_run)
    if args.loop:
        log("本地循环模式，每 %ss 采样一次（Ctrl-C 退出）" % cfg["interval_sec"])
        while True:
            try:
                sample_once(cfg, args.dry_run)
            except Exception as e:  # noqa: BLE001
                log("采样失败：%s" % e)
            time.sleep(float(cfg["interval_sec"]))
    sample_once(cfg, args.dry_run)
    return 0


if __name__ == "__main__":
    sys.exit(main())
