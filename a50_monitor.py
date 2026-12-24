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
import difflib
import email.utils
import hashlib
import os
import re
import secrets
import xml.etree.ElementTree as ET
from html import unescape as html_unescape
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
NEWS_SINA_URL = "https://zhibo.sina.com.cn/api/zhibo/feed?page=1&page_size=50&zhibo_id=152&tag_id=0&dire=f&dpc=1"
NEWS_EM_URL = ("https://np-listapi.eastmoney.com/comm/web/getFastNewsList?client=web&biz=web_724"
               "&fastColumn=102&sortEnd=&pageSize=50&req_trace=abc")
VERSION = "v2.8"
CNINFO_QUERY_URL = "https://www.cninfo.com.cn/new/hisAnnouncement/query"
CNINFO_STATIC = "https://static.cninfo.com.cn/"
CLS_ROLL_URL = "https://www.cls.cn/v1/roll/get_roll_list"
JIN10_FLASH_URL = "https://flash-api.jin10.com/get_flash_list?channel=-8200&vip=1"
THS_NEWS_URL = "https://news.10jqka.com.cn/tapp/news/push/stock/?page=1&tag=&track=website&pagesize=30"
YICAI_URL = "https://www.yicai.com/api/ajax/getlatest?page=1&pagesize=30"

# 一手来源（官方机构 / 监管 / 统计部门），默认只用这些
PRIMARY_SOURCES = [
    {"id": "fed", "name": "美联储", "kind": "rss", "url": "https://www.federalreserve.gov/feeds/press_all.xml"},
    {"id": "fedmp", "name": "美联储(货币)", "kind": "rss", "url": "https://www.federalreserve.gov/feeds/press_monetary.xml"},
    {"id": "ecb", "name": "欧洲央行", "kind": "rss", "url": "https://www.ecb.europa.eu/rss/press.html"},
    {"id": "boj", "name": "日本央行", "kind": "rss", "url": "https://www.boj.or.jp/en/rss/whatsnew.xml"},
    {"id": "boe", "name": "英国央行", "kind": "rss", "url": "https://www.bankofengland.co.uk/rss/news"},
    {"id": "sec", "name": "美国SEC", "kind": "rss", "url": "https://www.sec.gov/news/pressreleases.rss",
     "ua": "a50-monitor/1.0 (a50-monitor@users.noreply.github.com)"},
    {"id": "pbc", "name": "中国人民银行", "kind": "html",
     "url": "https://www.pbc.gov.cn/goutongjiaoliu/113456/113469/index.html",
     "base": "https://www.pbc.gov.cn", "link_filter": "/goutongjiaoliu/"},
    {"id": "csrc", "name": "中国证监会", "kind": "html", "url": "https://www.csrc.gov.cn/csrc/index.shtml",
     "base": "https://www.csrc.gov.cn", "link_filter": "/csrc/c"},
    {"id": "stats", "name": "国家统计局", "kind": "html", "url": "https://www.stats.gov.cn/sj/zxfb/",
     "base": "https://www.stats.gov.cn/sj/zxfb/", "link_filter": "/t20"},
]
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
    # 新闻快讯：每轮采样顺带扫一遍，只推「利多/利空 + 对股市有直接影响」的
    "news_alert": False,   # 已暂停；要恢复改成 True（需重新上传脚本）
    # 默认一手官方源；新浪/东方财富等二线源可选加回 "sina"/"eastmoney"
    "news_sources": ["fed", "fedmp", "ecb", "boj", "boe", "sec", "pbc", "csrc", "stats",
                     "sina", "eastmoney", "cls", "jin10", "10jqka", "yicai"],
    "news_custom_rss": [],
    # 公告雷达（巨潮资讯网，沪深北全部公告）
    "announcement_alert": False,   # 已暂停；要恢复改成 True（需重新上传脚本）
    "announcement_max_items": 5,
    "announcement_max_pushes_per_hour": 0,   # 0=不限
    "ann_pos": ["回购", "增持", "中标", "预增", "预盈", "扭亏", "业绩增长", "签订", "重大合同",
                "中标通知书", "获批", "批准", "注册", "分红", "派息", "涨价", "提价", "投产",
                "战略合作", "收购", "股权激励", "员工持股", "回购股份", "增持计划", "业绩预增",
                "订单", "中选", "和解", "胜诉", "专利", "获得批准", "获得受理"],
    "ann_neg": ["减持", "立案", "调查", "处罚", "警示函", "问询函", "关注函", "预亏", "预减",
                "亏损", "退市风险", "终止", "中止", "诉讼", "仲裁", "质押", "冻结", "违规",
                "风险提示", "减值", "商誉", "辞职", "留置", "逮捕", "业绩预亏", "可能被终止上市",
                "无法表示意见", "解禁", "限售股解禁", "失败"],
    "news_max_items": 5,
    "news_min_score": 2,
    "news_window_min": 90,
    "news_seen_days": 7,
    "news_max_pushes_per_hour": 0,   # 0=不限（每轮扫描最多推 1 条合并消息）；要限流可填数字
    "news_neutral_min_macro": 2,   # 中性「关注」要闻至少命中几个宏观重磅词（默认2，避免小新闻推送）
    "news_topics": [
        {"name": "半导体/芯片", "kw": ["半导体", "芯片", "晶圆", "光刻", "EDA", "集成电路", "存储芯片", "HBM", "先进封装", "中芯国际", "台积电"],
         "tickers": ["中芯国际(0981.HK)", "北方华创(002371)", "中微公司(688012)", "寒武纪(688256)", "芯片ETF(159995)"]},
        {"name": "AI/算力", "kw": ["人工智能", "大模型", "算力", "GPU", "数据中心", "英伟达", "CPO", "光模块", "AIGC"],
         "tickers": ["英伟达(NVDA)", "中科曙光(603019)", "浪潮信息(000977)", "中际旭创(300308)", "人工智能ETF(159819)"]},
        {"name": "机器人", "kw": ["机器人", "人形机器人", "减速器", "伺服系统"],
         "tickers": ["特斯拉(TSLA)", "三花智控(002050)", "绿的谐波(688017)", "机器人ETF(159770)"]},
        {"name": "新能源车/锂电", "kw": ["新能源车", "电动车", "锂电池", "锂电", "比亚迪", "特斯拉", "动力电池", "充电桩", "碳酸锂"],
         "tickers": ["宁德时代(300750)", "比亚迪(002594)", "赣锋锂业(002460)", "新能源车ETF(515030)"]},
        {"name": "光伏/风电/储能", "kw": ["光伏", "硅料", "组件", "风电", "储能", "逆变器", "氢能", "新能源"],
         "tickers": ["隆基绿能(601012)", "阳光电源(300274)", "宁德时代(300750)", "光伏ETF(515790)"]},
        {"name": "军工/国防", "kw": ["军工", "国防", "导弹", "战机", "航母", "无人机", "武器", "空袭", "冲突", "战争"],
         "tickers": ["中航沈飞(600760)", "航发动力(600893)", "中航光电(002179)", "军工ETF(512660)"]},
        {"name": "金融/银行/券商", "kw": ["银行", "券商", "证券", "保险", "LPR", "降准", "降息", "加息", "利率", "存款", "贷款"],
         "tickers": ["招商银行(600036)", "中信证券(600030)", "中国平安(601318)", "券商ETF(512000)"]},
        {"name": "房地产", "kw": ["房地产", "楼市", "房价", "拿地", "保交楼", "城中村", "万科"],
         "tickers": ["万科A(000002)", "保利发展(600048)", "房地产ETF(512200)"]},
        {"name": "消费/白酒", "kw": ["白酒", "消费", "茅台", "五粮液", "社零", "餐饮", "旅游", "零售"],
         "tickers": ["贵州茅台(600519)", "五粮液(000858)", "消费ETF(159928)"]},
        {"name": "医药/医疗", "kw": ["医药", "创新药", "疫苗", "医疗", "医保", "集采", "生物医药"],
         "tickers": ["恒瑞医药(600276)", "药明康德(603259)", "创新药ETF(159992)"]},
        {"name": "互联网/平台经济", "kw": ["互联网", "平台经济", "阿里", "腾讯", "美团", "京东", "拼多多", "游戏", "电商"],
         "tickers": ["腾讯(0700.HK)", "阿里(9988.HK)", "美团(3690.HK)", "中概互联ETF(513050)"]},
        {"name": "稀土/有色/黄金", "kw": ["稀土", "黄金", "白银", "铜", "铝", "锂矿", "小金属"],
         "tickers": ["北方稀土(600111)", "紫金矿业(601899)", "山东黄金(600547)", "有色ETF(512400)"]},
        {"name": "原油/能源", "kw": ["原油", "石油", "油价", "OPEC", "天然气", "伊朗", "中东", "红海"],
         "tickers": ["中国石油(601857)", "中国海油(600938)", "WTI原油", "能源ETF(159930)"]},
        {"name": "汇率/外资", "kw": ["人民币", "离岸人民币", "汇率", "美元指数", "外资", "美联储", "美债", "国债收益率", "议息"],
         "tickers": ["离岸人民币(USDCNH)", "A50期货(CHA50CFD)", "北向资金"]},
        {"name": "出口/贸易", "kw": ["出口", "贸易", "关税", "制裁", "反倾销", "实体清单", "贸易协定"],
         "tickers": ["中远海控(601919)", "航运/家电/纺织出口链"]},
        {"name": "宏观/政策", "kw": ["央行", "发改委", "财政部", "证监会", "政治局", "两会", "中央经济工作会议", "GDP", "CPI", "PPI", "PMI", "非农", "就业", "财政", "特别国债", "专项债"],
         "tickers": ["A50期货(CHA50CFD)", "沪深300ETF(510300)", "券商ETF(512000)"]},
    ],
    "news_core": [
        "美联储", "federal reserve", "fomc", "鲍威尔", "powell", "欧洲央行", "ecb", "lagarde",
        "日本央行", "boj", "bank of japan", "英国央行", "boe", "bank of england",
        "央行", "降息", "降准", "加息", "利率决议", "议息", "monetary policy", "rate decision",
        "interest rate", "interest rates", "lpr", "mlf", "逆回购",
        "cpi", "ppi", "pce", "非农", "nonfarm", "payrolls", "gdp", "pmi", "通胀", "inflation",
        "通缩", "失业率", "unemployment", "就业数据",
        "关税", "tariff", "tariffs", "制裁", "sanctions", "出口管制", "export control", "export controls",
        "实体清单", "entity list", "禁令", "反倾销", "贸易战",
        "证监会", "政治局", "两会", "中央经济工作会议", "国务院", "发改委", "财政部", "商务部", "统计局",
        "人民币", "离岸人民币", "汇率", "yuan", "renminbi", "rmb", "美元指数", "美债", "收益率",
        "semiconductor", "semiconductors", "chip", "chips", "半导体", "芯片", "晶圆", "光刻",
        "人工智能", "ai", "算力", "大模型", "gpu", "artificial intelligence",
        "新能源", "光伏", "锂电", "储能", "电动车",
        "房地产", "楼市", "housing", "property", "ipo", "印花税", "特别国债", "专项债", "减税", "降费",
        "原油", "油价", "opec", "oil", "天然气", "黄金", "稀土", "rare earth", "rare earths",
        "treasury", "yield", "data center", "deficit", "stimulus", "fiscal",
    ],
    "news_macro_core": [
        "美联储", "federal reserve", "fomc", "鲍威尔", "powell", "欧洲央行", "ecb", "lagarde",
        "日本央行", "boj", "英国央行", "boe", "央行", "降息", "降准", "加息", "利率决议", "议息",
        "monetary policy", "rate decision", "interest rate", "interest rates", "lpr", "mlf", "cpi",
        "ppi", "pce", "非农", "nonfarm", "payrolls", "gdp", "pmi", "通胀", "inflation", "失业率",
        "unemployment", "关税", "tariff", "tariffs", "制裁", "sanctions", "出口管制", "export control",
        "export controls", "实体清单", "entity list", "证监会", "政治局", "两会", "中央经济工作会议",
        "国务院", "发改委", "财政部", "商务部", "统计局", "人民币", "yuan", "renminbi", "rmb",
        "汇率", "美元指数", "美债", "treasury", "yield", "ipo", "印花税", "特别国债", "专项债",
        "财政", "fiscal", "stimulus", "刺激", "opec", "油价", "原油", "oil",
    ],
    "news_pos": ["降息", "降准", "下调利率", "下调LPR", "宽松", "刺激", "提振", "利好", "超预期", "好于预期",
                 "高于预期", "回升", "增长", "上调评级", "上调目标价", "回购", "增持", "分红", "减税", "退税",
                 "补贴", "放宽", "放松", "取消限制", "取消关税", "豁免", "达成协议", "达成共识", "停火",
                 "缓和", "复苏", "创新高", "中标", "获批", "量产", "突破", "改善", "扩大内需", "降费"],
    "news_neg": ["加息", "上调利率", "上调LPR", "收紧", "缩表", "利空", "不及预期", "低于预期", "差于预期",
                 "下滑", "下降", "亏损", "违约", "爆雷", "下调评级", "下调目标价", "减持", "抛售", "制裁",
                 "限制出口", "出口管制", "禁令", "加征关税", "加征", "关税", "处罚", "立案调查", "退市",
                 "停牌", "裁员", "破产", "衰退", "暴跌", "冲突", "战争", "袭击", "空袭", "封锁", "断供",
                 "风险提示", "监管约谈", "反倾销", "实体清单", "中止", "终止"],
    "news_importance": ["美联储", "欧洲央行", "日本央行", "英国央行", "央行", "降息", "加息", "降准", "LPR",
                        "MLF", "逆回购", "CPI", "PPI", "非农", "失业率", "GDP", "PMI", "议息", "鲍威尔",
                        "白宫", "商务部", "国务院", "发改委", "证监会", "政治局", "两会", "中央经济工作会议",
                        "关税", "制裁", "出口管制", "实体清单", "人民币", "汇率", "美元指数", "美债",
                        "OPEC", "伊朗", "俄罗斯", "乌克兰", "中东", "以色列", "停火", "战争", "冲突", "袭击",
                        "原油", "黄金", "稀土", "半导体", "芯片", "人工智能", "算力", "新能源", "房地产", "楼市",
                        "债务", "违约", "IPO", "印花税", "特别国债"],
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


# ---- 英文官方源关键词（和中文关键词合并使用；ASCII 词按整词匹配） ----
_NEWS_POS_EN = [
    "rate cut", "rate cuts", "cuts rates", "cut rates", "lower rates", "lower interest rates",
    "easing", "stimulus", "boost", "boosted", "better than expected", "beats expectations",
    "beat expectations", "exceeds expectations", "upgrade", "upgrades", "upgraded", "buyback",
    "buybacks", "repurchase", "repurchases", "tariff cut", "tariffs cut", "ceasefire",
    "cease-fire", "truce", "approval", "approves", "approved", "expansion", "rebound",
    "record high", "raises outlook", "raises guidance", "stronger", "improves", "improved",
]
_NEWS_NEG_EN = [
    "rate hike", "rate hikes", "hikes rates", "raise rates", "raises rates", "higher rates",
    "tightening", "tightens", "taper", "worse than expected", "misses expectations",
    "below expectations", "downgrade", "downgrades", "downgraded", "sanctions", "sanction",
    "export controls", "export restrictions", "restrictions", "tariffs", "tariff", "ban",
    "bans", "banned", "probe", "investigation", "investigating", "penalty", "fine", "fines",
    "default", "recession", "layoff", "layoffs", "war", "attacks", "attack", "conflict",
    "blockade", "halt", "halts", "halted", "suspended", "suspension", "delays", "cuts forecast",
    "profit warning", "collapse", "plunge", "selloff", "sell-off", "fraud", "charges", "charged",
]
_NEWS_IMP_EN = [
    "federal reserve", "fomc", "powell", "ecb", "lagarde", "bank of japan", "boj", "ueda",
    "bank of england", "boe", "monetary policy", "rate decision", "interest rate",
    "interest rates", "inflation", "cpi", "ppi", "pce", "gdp", "pmi", "nonfarm", "payrolls",
    "unemployment", "jobless", "retail sales", "industrial production", "treasury", "yields",
    "tariff", "tariffs", "sanctions", "export control", "export controls", "entity list",
    "china", "chinese", "yuan", "renminbi", "rmb", "semiconductor", "semiconductors", "chip",
    "chips", "artificial intelligence", "ai", "data center", "oil", "opec", "gold", "rare earth",
    "rare earths", "housing", "property", "debt", "default", "ipo", "stimulus", "fiscal",
    "deficit", "shutdown", "trade war", "world trade organization",
]
_EN_TOPIC_KW = {
    "半导体/芯片": ["semiconductor", "semiconductors", "chip", "chips", "wafer", "lithography",
                "foundry", "tsmc", "smic", "hbm", "eda", "integrated circuit"],
    "AI/算力": ["artificial intelligence", "ai", "data center", "data centers", "data centre",
              "gpu", "nvidia", "openai", "large language model", "llm"],
    "机器人": ["robot", "robots", "robotics", "humanoid"],
    "新能源车/锂电": ["electric vehicle", "electric vehicles", "ev", "evs", "battery", "batteries",
                 "lithium", "tesla", "catl", "byd"],
    "光伏/风电/储能": ["solar", "photovoltaic", "wind power", "energy storage", "hydrogen", "renewable"],
    "军工/国防": ["defense", "defence", "military", "missile", "missiles", "drone", "drones",
              "navy", "fighter jet", "arms"],
    "金融/银行/券商": ["bank", "banks", "banking", "securities", "lender", "lenders", "lending",
                 "deposit", "loan", "loans", "broker", "brokerage", "insurer", "insurance"],
    "房地产": ["property", "real estate", "housing", "home sales", "mortgage", "mortgages"],
    "消费/白酒": ["consumer", "consumption", "retail sales", "luxury", "spending"],
    "医药/医疗": ["drug", "drugs", "pharma", "pharmaceutical", "biotech", "vaccine", "healthcare", "medical"],
    "互联网/平台经济": ["internet", "platform", "alibaba", "tencent", "jd.com", "meituan",
                 "pinduoduo", "pdd", "e-commerce", "ecommerce"],
    "稀土/有色/黄金": ["rare earth", "rare earths", "gold", "silver", "copper", "aluminum",
                 "aluminium", "lithium", "nickel"],
    "原油/能源": ["oil", "crude", "opec", "natural gas", "energy", "iran", "middle east", "red sea"],
    "汇率/外资": ["yuan", "renminbi", "rmb", "dollar", "currency", "exchange rate", "treasury yields",
              "yield", "foreign investment", "capital flows"],
    "出口/贸易": ["export", "exports", "import", "imports", "trade", "tariff", "tariffs", "sanction",
              "sanctions", "export control", "export controls"],
    "宏观/政策": ["federal reserve", "fomc", "ecb", "boj", "bank of england", "monetary policy",
              "fiscal", "stimulus", "inflation", "cpi", "ppi", "gdp", "pmi", "nonfarm", "payrolls",
              "unemployment", "budget", "deficit", "shutdown"],
}
DEFAULTS["news_pos"] = list(DEFAULTS["news_pos"]) + _NEWS_POS_EN
DEFAULTS["news_neg"] = list(DEFAULTS["news_neg"]) + _NEWS_NEG_EN
DEFAULTS["news_importance"] = list(DEFAULTS["news_importance"]) + _NEWS_IMP_EN
for _tp in DEFAULTS["news_topics"]:
    _tp["kw"] = list(_tp["kw"]) + _EN_TOPIC_KW.get(_tp["name"], [])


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
    cfg["wecom_webhook"] = os.environ.get("WECOM_WEBHOOK") or cfg.get("wecom_webhook", "")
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


def _http_text(url: str, referer: str, timeout: int = 10) -> str:
    req = urllib.request.Request(
        url,
        headers={"Referer": referer, "User-Agent": "Mozilla/5.0 (a50-monitor)"},
    )
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "replace")


def _split_cn_news(text: str) -> tuple[str, str]:
    text = (text or "").strip()
    if text.startswith("【") and "】" in text:
        i = text.index("】")
        return text[1:i].strip(), text[i + 1:].strip()
    return text[:60], text


def _fetch_bytes(url: str, ua: str | None = None, timeout: int = 10) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": ua or "Mozilla/5.0 (a50-monitor)"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def _to_bj_time(value: str) -> str:
    """把 RSS/Atom 的时间字符串转成北京时间 YYYY-MM-DD HH:MM:SS；解析失败返回空串。"""
    s = (value or "").strip()
    if not s:
        return ""
    dt = None
    try:
        dt = email.utils.parsedate_to_datetime(s)
    except (TypeError, ValueError):
        dt = None
    if dt is None:
        try:
            dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        except ValueError:
            return ""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(TZ).strftime("%Y-%m-%d %H:%M:%S")


def _clean_html_text(text: str, limit: int = 400) -> str:
    text = re.sub(r"<[^>]+>", " ", text or "")
    text = html_unescape(text)
    text = re.sub(r"\s+", " ", text).strip()
    return text[:limit]


def parse_rss_items(raw: bytes, source_name: str, limit: int = 40) -> list[dict]:
    """解析 RSS 2.0 / Atom，返回统一结构。"""
    try:
        root = ET.fromstring(raw)
    except ET.ParseError:
        return []

    def local(tag: str) -> str:
        return tag.split("}")[-1]

    out: list[dict] = []
    for node in root.iter():
        if local(node.tag) not in ("item", "entry"):
            continue
        title = link = pub = desc = ""
        for ch in list(node):
            t = local(ch.tag)
            if t == "title" and not title:
                title = _clean_html_text(ch.text or "", 200)
            elif t == "link" and not link:
                link = (ch.get("href") or ch.text or "").strip()
            elif t in ("pubDate", "published", "updated", "date") and not pub:
                pub = (ch.text or "").strip()
            elif t in ("description", "summary", "content") and not desc:
                desc = _clean_html_text(ch.text or "", limit=400)
        if not title:
            continue
        out.append({
            "id": "rss:%s:%s" % (source_name, link or title),
            "title": title, "body": desc, "time": _to_bj_time(pub),
            "source": source_name, "url": link, "stocks": [],
        })
        if len(out) >= limit:
            break
    return out


def parse_html_items(page: str, src: dict, now: datetime, limit: int = 30) -> list[dict]:
    """解析官方网页的新闻列表（服务器渲染的 <a> + 附近的日期）。"""
    out: list[dict] = []
    seen: set[str] = set()
    base = src.get("base") or src.get("url") or ""
    flt = src.get("link_filter")
    for m in re.finditer(r'<a[^>]+href="([^"]+)"[^>]*>(.*?)</a>', page, re.S):
        href, inner = m.group(1), m.group(2)
        if flt and flt not in href:
            continue
        title = _clean_html_text(inner, 120)
        if len(title) < 8:
            continue
        url = urllib.parse.urljoin(base, href)
        if url in seen:
            continue
        seen.add(url)
        tail = page[m.end():m.end() + 600]
        date = ""
        dm = re.search(r"(20\d{2})-(\d{2})-(\d{2})", tail)
        if dm:
            date = "%s-%s-%s" % dm.groups()
        else:
            d2 = re.search(r">\s*(\d{2})-(\d{2})\s*<", tail)
            if d2:
                mm, dd = int(d2.group(1)), int(d2.group(2))
                try:
                    cand = now.replace(month=mm, day=dd)
                except ValueError:
                    continue
                year = now.year
                if (cand - now).days > 2:
                    year -= 1
                    try:
                        cand = now.replace(year=year, month=mm, day=dd)
                    except ValueError:
                        continue
                date = "%04d-%02d-%02d" % (year, mm, dd)
        if not date:
            continue
        out.append({
            "id": "html:%s" % url, "title": title, "body": "",
            "time": date + " 00:00:00", "date_only": date,
            "source": src.get("name") or src.get("id") or "", "url": url, "stocks": [],
        })
        if len(out) >= limit:
            break
    return out


def _unixtime_bj(value) -> str:
    try:
        return datetime.fromtimestamp(int(float(value)), TZ).strftime("%Y-%m-%d %H:%M:%S")
    except (TypeError, ValueError, OSError):
        return ""


def fetch_cls_news(timeout: int = 8) -> list[dict]:
    """财联社电报（需要签名）。"""
    params = {"app": "CailianpressWeb", "category": "", "lastTime": "", "last_time": "",
              "os": "web", "refresh_type": "1", "rn": "30", "sv": "7.7.5"}
    qs = urllib.parse.urlencode(sorted(params.items()))
    sign = hashlib.md5(hashlib.sha1(qs.encode()).hexdigest().encode()).hexdigest()
    req = urllib.request.Request(
        CLS_ROLL_URL + "?" + qs + "&sign=" + sign,
        headers={"User-Agent": "Mozilla/5.0 (a50-monitor)", "Referer": "https://www.cls.cn/telegraph"},
    )
    with urllib.request.urlopen(req, timeout=timeout) as r:
        data = json.loads(r.read().decode("utf-8", "replace"))
    out: list[dict] = []
    for it in ((data.get("data") or {}).get("roll_data") or []):
        content = _clean_html_text(it.get("content") or it.get("brief") or "", 600)
        title = _clean_html_text(it.get("title") or "", 200)
        body = content
        if not title:
            title, body = _split_cn_news(content)
        elif content.startswith("【"):
            _, body = _split_cn_news(content)
        if not title:
            continue
        out.append({
            "id": "cls:%s" % it.get("id"), "title": title, "body": body,
            "time": _unixtime_bj(it.get("ctime")), "source": "财联社",
            "url": it.get("shareurl") or "", "stocks": [],
        })
    return out


def fetch_jin10_news(timeout: int = 8) -> list[dict]:
    """金十数据快讯。"""
    req = urllib.request.Request(JIN10_FLASH_URL, headers={
        "User-Agent": "Mozilla/5.0 (a50-monitor)", "Referer": "https://www.jin10.com/",
        "x-app-id": "bVBF4FyRTn5NJF5n", "x-version": "1.0.0",
    })
    with urllib.request.urlopen(req, timeout=timeout) as r:
        data = json.loads(r.read().decode("utf-8", "replace"))
    out: list[dict] = []
    for it in (data.get("data") or []):
        payload = it.get("data") or {}
        content = _clean_html_text(payload.get("content") or payload.get("title") or "", 600)
        if not content:
            continue
        title, body = _split_cn_news(content)
        out.append({
            "id": "jin10:%s" % it.get("id"), "title": title, "body": body,
            "time": it.get("time") or "", "source": "金十数据",
            "url": payload.get("link") or "https://www.jin10.com/", "stocks": [],
        })
    return out


def fetch_ths_news(timeout: int = 8) -> list[dict]:
    """同花顺 7x24。"""
    req = urllib.request.Request(THS_NEWS_URL, headers={
        "User-Agent": "Mozilla/5.0 (a50-monitor)", "Referer": "https://news.10jqka.com.cn/",
    })
    with urllib.request.urlopen(req, timeout=timeout) as r:
        data = json.loads(r.read().decode("utf-8", "replace"))
    out: list[dict] = []
    for it in (((data.get("data") or {}).get("list")) or []):
        title = (it.get("title") or "").strip()
        body = _clean_html_text(it.get("digest") or "", 300)
        if not title:
            continue
        out.append({
            "id": "ths:%s" % it.get("id"), "title": title, "body": body,
            "time": _unixtime_bj(it.get("ctime")), "source": "同花顺7x24",
            "url": it.get("url") or "", "stocks": [],
        })
    return out


def fetch_yicai_news(timeout: int = 8) -> list[dict]:
    """第一财经最新资讯。"""
    req = urllib.request.Request(YICAI_URL, headers={
        "User-Agent": "Mozilla/5.0 (a50-monitor)", "Referer": "https://www.yicai.com/",
    })
    with urllib.request.urlopen(req, timeout=timeout) as r:
        data = json.loads(r.read().decode("utf-8", "replace"))
    out: list[dict] = []
    for it in (data or []):
        title = (it.get("NewsTitle") or "").strip()
        if not title:
            continue
        try:
            ts = datetime.strptime((it.get("CreateDate") or "")[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=TZ)
            tstr = ts.strftime("%Y-%m-%d %H:%M:%S")
        except ValueError:
            tstr = ""
        url = it.get("url") or it.get("NewsUrl") or ""
        if url.startswith("/"):
            url = "https://www.yicai.com" + url
        out.append({
            "id": "yicai:%s" % (it.get("NewsID") or url), "title": title,
            "body": _clean_html_text(it.get("NewsNotes") or "", 300),
            "time": tstr, "source": "第一财经",
            "url": url, "stocks": [],
        })
    return out


def fetch_announcements(timeout: int = 10) -> list[dict]:
    """巨潮资讯网最新公告（沪深北），只保留今天/明天日期的，取最新 150 条。"""
    now = datetime.now(TZ)
    d0 = now.strftime("%Y-%m-%d")
    d1 = (now + timedelta(days=1)).strftime("%Y-%m-%d")
    out: list[dict] = []
    seen_ids: set[str] = set()
    headers = {
        "User-Agent": "Mozilla/5.0 (a50-monitor)",
        "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
        "Referer": "https://www.cninfo.com.cn/new/commonUrl?url=disclosure/list/notice",
        "Origin": "https://www.cninfo.com.cn",
        "X-Requested-With": "XMLHttpRequest",
    }
    got_any = False
    for page in (1, 2, 3):
        data = {"pageNum": page, "pageSize": 50, "column": "szse", "tabName": "fulltext",
                "plate": "", "stock": "", "searchkey": "", "secid": "", "category": "",
                "trade": "", "seDate": "%s~%s" % (d0, d1), "sortName": "", "sortType": "",
                "isHLtitle": "true"}
        req = urllib.request.Request(CNINFO_QUERY_URL, data=urllib.parse.urlencode(data).encode(),
                                     headers=headers)
        with urllib.request.urlopen(req, timeout=timeout) as r:
            payload = json.loads(r.read().decode("utf-8", "replace"))
        got_any = True
        anns = payload.get("announcements") or []
        for a in anns:
            aid = str(a.get("announcementId") or "")
            if not aid or aid in seen_ids:
                continue
            seen_ids.add(aid)
            title = (a.get("announcementTitle") or "").strip()
            code = (a.get("secCode") or "").strip()
            name = (a.get("secName") or "").strip()
            if not title or not code:
                continue
            try:
                ad = datetime.fromtimestamp(int(a.get("announcementTime") or 0) / 1000.0, TZ).strftime("%Y-%m-%d")
            except (TypeError, ValueError, OSError):
                ad = d0
            if ad not in (d0, d1):
                continue
            adj = (a.get("adjunctUrl") or "").strip()
            url = (CNINFO_STATIC + adj) if adj else ""
            short = (a.get("shortTitle") or "").strip() or title
            out.append({
                "id": "cninfo:%s" % aid,
                "key": "ann:%s" % aid,
                "title": "%s（%s）：%s" % (name, code, short),
                "body": "", "time": ad + " 00:00:00", "date_only": ad,
                "source": "巨潮公告", "url": url, "stocks": [],
                "announcement": True, "ann_stock": "%s(%s)" % (name, code),
            })
        if len(anns) < 50:
            break
    if not got_any:
        log("巨潮公告获取失败：无返回")
    return out


def fetch_news_items(cfg: dict, timeout: int = 10) -> list[dict]:
    """抓取新闻：默认是一手官方源；新浪/东方财富作为可选的二线源保留。"""
    items: list[dict] = []
    sel = cfg.get("news_sources") or []
    by_id = {s["id"]: s for s in PRIMARY_SOURCES}
    for sid in sel:
        src = by_id.get(sid)
        if src is None:
            continue
        try:
            raw = _fetch_bytes(src["url"], src.get("ua"), timeout)
            if src.get("kind") == "rss":
                got = parse_rss_items(raw, src["name"])
            else:
                got = parse_html_items(raw.decode("utf-8", "replace"), src, datetime.now(TZ))
            items.extend(got)
        except Exception as e:  # noqa: BLE001
            log("%s 获取失败：%s" % (src["name"], e))
    for extra in (cfg.get("news_custom_rss") or []):
        try:
            raw = _fetch_bytes(extra["url"], extra.get("ua"), timeout)
            items.extend(parse_rss_items(raw, extra.get("name") or extra["url"][:40]))
        except Exception as e:  # noqa: BLE001
            log("自定义 RSS %s 获取失败：%s" % (extra.get("name") or extra.get("url"), e))
    for sid, fn, label in (("cls", fetch_cls_news, "财联社"), ("jin10", fetch_jin10_news, "金十数据"),
                           ("10jqka", fetch_ths_news, "同花顺"), ("yicai", fetch_yicai_news, "第一财经")):
        if sid in sel:
            try:
                items.extend(fn(timeout))
            except Exception as e:  # noqa: BLE001
                log("%s 获取失败：%s" % (label, e))
    if "sina" in sel:
        try:
            data = json.loads(_http_text(NEWS_SINA_URL, "https://finance.sina.com.cn/", timeout))
            feeds = ((((data.get("result") or {}).get("data") or {}).get("feed") or {}).get("list")) or []
            for it in feeds:
                txt = (it.get("rich_text") or "").strip()
                if not txt:
                    continue
                title, body = _split_cn_news(txt)
                stocks: list[str] = []
                try:
                    ext = json.loads(it.get("ext") or "{}")
                    for s in ext.get("stocks") or []:
                        key = (s.get("key") or "").strip()
                        if key and key not in stocks:
                            stocks.append(key)
                except (TypeError, ValueError):
                    pass
                items.append({
                    "id": "sina:%s" % it.get("id"),
                    "title": title, "body": body,
                    "time": it.get("create_time") or "",
                    "source": "新浪7x24",
                    "url": it.get("docurl") or "",
                    "stocks": stocks,
                })
        except Exception as e:  # noqa: BLE001
            log("新浪 7x24 获取失败：%s" % e)
    if "eastmoney" in sel:
        try:
            data = json.loads(_http_text(NEWS_EM_URL, "https://www.eastmoney.com/", timeout))
            feeds = ((data.get("data") or {}).get("fastNewsList")) or []
            for it in feeds:
                title = (it.get("title") or "").strip()
                summary = (it.get("summary") or "").strip()
                if not title and not summary:
                    continue
                stocks: list[str] = []
                for s in it.get("stockList") or []:
                    code = str(s).split(".")[-1]
                    if code.isdigit() and len(code) == 6 and code not in stocks:
                        stocks.append(code)
                items.append({
                    "id": "eastmoney:%s" % (it.get("code") or ""),
                    "title": title or _split_cn_news(summary)[0], "body": summary,
                    "time": it.get("showTime") or "",
                    "source": "东方财富7x24", "url": "", "stocks": stocks,
                })
        except Exception as e:  # noqa: BLE001
            log("东方财富 7x24 获取失败：%s" % e)
    return items


def _news_hits(kw_list: list[str], text: str) -> list[str]:
    """关键词命中：ASCII 词按整词匹配（避免 ai 命中 said、war 命中 toward），中文按子串。"""
    out: list[str] = []
    for k in kw_list:
        if not k:
            continue
        if k.isascii():
            if re.search(r"(?<![A-Za-z])%s(?![A-Za-z])" % re.escape(k), text, re.I):
                out.append(k)
        elif k in text:
            out.append(k)
    return out


def classify_news(item: dict, cfg: dict) -> dict | None:
    """关键词规则：判利多/利空/关注、找相关板块与标的、打分；不相关或看不出方向返回 None。

    方向以标题为准（正文只在标题完全看不出方向时作为兜底，且要求至少命中两个方向词），
    这样标题党/正文里的「改善」「回购」之类噪声词不会把不相关新闻误判成利多/利空。
    """
    title = (item.get("title") or "").strip()
    body = (item.get("body") or "").strip()
    if item.get("announcement"):
        apos = _news_hits(cfg.get("ann_pos") or [], title)
        aneg = _news_hits(cfg.get("ann_neg") or [], title)
        strong = ["回购", "增持", "减持", "中标", "预增", "预亏", "立案", "处罚", "退市", "冻结",
                  "诉讼", "仲裁", "终止", "重大合同", "业绩预增", "业绩预亏", "获批", "批准", "计提"]
        noise_docs = ["评估报告", "法律意见书", "审计报告", "核查意见", "独立财务顾问", "律师事务所",
                      "回复", "进展", "更正公告", "提示性公告"]
        if _news_hits(noise_docs, title) and not _news_hits(strong, title):
            return None
        if not apos and not aneg:
            return None
        pw2 = sum(len(k) for k in apos)
        nw2 = sum(len(k) for k in aneg)
        direction = 1 if pw2 > nw2 else (-1 if nw2 > pw2 else 0)
        if direction == 0:
            return None
        stock = (item.get("ann_stock") or "").strip()
        return {"direction": direction, "score": 3 + min(2, len(apos) + len(aneg)),
                "topics": [], "tickers": [stock] if stock else [],
                "hits": (apos if direction > 0 else aneg)[:3]}
    pos_kw = cfg.get("news_pos") or []
    neg_kw = cfg.get("news_neg") or []
    imp_kw = cfg.get("news_importance") or []

    def hits(kw_list: list[str], text: str) -> list[str]:
        return _news_hits(kw_list, text)

    pos_t, neg_t = hits(pos_kw, title), hits(neg_kw, title)
    pos_b, neg_b = hits(pos_kw, body), hits(neg_kw, body)
    if pos_t or neg_t:
        pw, nw = sum(len(k) for k in pos_t), sum(len(k) for k in neg_t)
    else:
        pw, nw = sum(len(k) for k in pos_b), sum(len(k) for k in neg_b)
        if len(pos_b) + len(neg_b) < 2:
            pw = nw = 0
    direction = 1 if pw > nw else (-1 if nw > pw else 0)

    topics: list[str] = []
    tickers: list[str] = []
    for tp in (cfg.get("news_topics") or []):
        if _news_hits(tp.get("kw") or [], title):
            name = tp.get("name") or ""
            if name and name not in topics:
                topics.append(name)
            for t in (tp.get("tickers") or []):
                if t not in tickers:
                    tickers.append(t)
    for stk in item.get("stocks") or []:
        if stk and stk not in tickers and len(tickers) < 8:
            tickers.append(stk)
    imp_t, imp_b = hits(imp_kw, title), hits(imp_kw, body)
    core_t = hits(cfg.get("news_core") or [], title)

    if direction == 0:
        # 中性：标题要同时含 ≥2 个宏观重磅词 + 板块 + 重要词，才当「关注」要闻
        macro_t = hits(cfg.get("news_macro_core") or [], title)
        if len(macro_t) < int(cfg.get("news_neutral_min_macro") or 2):
            return None
        if not (core_t and topics and imp_t):
            return None
        return {"direction": 0, "score": 4 * min(2, len(core_t)) + min(2, len(imp_t)),
                "topics": topics[:4], "tickers": tickers[:6], "hits": imp_t[:3]}

    # 有方向：标题必须命中「重磅词」才算值得推（地缘小新闻等直接过滤）
    if not core_t:
        return None
    score = 8 * len(core_t) + 2 * min(3, len(pos_t) + len(neg_t) + len(pos_b) + len(neg_b)) \
        + (1 if topics else 0) + (1 if imp_t else 0)
    shown = (pos_t + neg_t) or (pos_b if direction > 0 else neg_b)
    return {"direction": direction, "score": score,
            "topics": topics[:4], "tickers": tickers[:6], "hits": shown[:3]}


def news_title_key(title: str) -> str:
    t = "".join(ch for ch in (title or "") if ch.isalnum() or "\u4e00" <= ch <= "\u9fff")
    return t[:48]


def collect_news(cfg: dict, st: dict, now: datetime) -> list[dict]:
    """抓新闻 → 过滤打分 → 去重 → 排序 → 取前 N 条待推（不改 seen，推送成功后再记）。"""
    seen = st.setdefault("news_seen", {})
    keep_days = int(cfg.get("news_seen_days") or 7)
    cutoff = now - timedelta(days=keep_days)
    for k in list(seen.keys()):
        try:
            ts = datetime.strptime(seen[k], "%Y-%m-%d %H:%M:%S").replace(tzinfo=TZ)
            if ts < cutoff:
                seen.pop(k, None)
        except Exception:  # noqa: BLE001
            seen.pop(k, None)
    window = float(cfg.get("news_window_min") or 90)
    raw = fetch_news_items(cfg)
    picked: list[dict] = []
    seen_keys = set(seen.keys())
    seen_titles = list(seen_keys)
    for it in raw:
        date_only = it.get("date_only")
        if date_only:
            if date_only != now.strftime("%Y-%m-%d"):
                continue
            tdt = now
        else:
            try:
                tdt = datetime.strptime(it.get("time") or "", "%Y-%m-%d %H:%M:%S").replace(tzinfo=TZ)
            except ValueError:
                continue
            age_min = (now - tdt).total_seconds() / 60.0
            if age_min < -10 or age_min > window:
                continue
        key = it.get("key") or news_title_key(it.get("title") or "")
        if not key or key in seen_keys:
            continue
        dup = False
        for old in seen_titles:
            if not old:
                continue
            if len(old) >= 10 and len(key) >= 10 and (key in old or old in key):
                dup = True
                break
            if len(old) >= 8 and len(key) >= 8:
                sm = difflib.SequenceMatcher(None, key, old)
                if sm.find_longest_match(0, len(key), 0, len(old)).size >= 8:
                    dup = True
                    break
        if dup:
            continue
        cls = classify_news(it, cfg)
        if not cls or cls["score"] < int(cfg.get("news_min_score") or 2):
            continue
        it = dict(it)
        it["key"] = key
        it["dt"] = tdt
        it["cls"] = cls
        picked.append(it)
        seen_keys.add(key)
        seen_titles.append(key)
    picked.sort(key=lambda x: (-x["cls"]["score"], -x["dt"].timestamp()))
    return picked[: int(cfg.get("news_max_items") or 5)]


def collect_announcements(cfg: dict, st: dict, now: datetime) -> list[dict]:
    """抓公告 → 分类（只留有正/负影响的）→ 去重 → 取前 N 条待推。"""
    seen = st.setdefault("ann_seen", {})
    cutoff = now - timedelta(days=int(cfg.get("news_seen_days") or 7))
    for k in list(seen.keys()):
        try:
            if datetime.strptime(seen[k], "%Y-%m-%d %H:%M:%S").replace(tzinfo=TZ) < cutoff:
                seen.pop(k, None)
        except Exception:  # noqa: BLE001
            seen.pop(k, None)
    raw = fetch_announcements()
    picked: list[dict] = []
    for it in raw:
        key = it.get("key") or ""
        if not key or key in seen:
            continue
        cls = classify_news(it, cfg)
        if not cls:
            continue
        it = dict(it)
        it["dt"] = now
        it["cls"] = cls
        picked.append(it)
    picked.sort(key=lambda x: (-x["cls"]["score"], x.get("title") or ""))
    return picked[: int(cfg.get("announcement_max_items") or 5)]


def format_news_bodies(items: list[dict], now: datetime, header: str = "财经要闻") -> tuple[str, str, str]:
    """返回 (标题, 纯文本正文, 企业微信 markdown 正文)。"""
    pos = [i for i in items if i["cls"]["direction"] > 0]
    neg = [i for i in items if i["cls"]["direction"] < 0]
    neu = [i for i in items if i["cls"]["direction"] == 0]
    title = "%s 利多%d 利空%d 关注%d" % (header, len(pos), len(neg), len(neu))
    md = ["## 📰 %s（%s 扫描）" % (header, now.strftime("%H:%M")),
          "> 5 分钟扫描 · 利多 %d · 利空 %d · 关注 %d" % (len(pos), len(neg), len(neu)), ""]
    txt = ["%s（%s）" % (header, now.strftime("%H:%M"))]
    for label, group, color in (("利多", pos, "warning"), ("利空", neg, "info"), ("关注", neu, "comment")):
        if not group:
            continue
        md.append('<font color="%s">**%s**</font>' % (color, label))
        txt.append("【%s】" % label)
        for i, it in enumerate(group, 1):
            hm = (it.get("date_only")[5:] if it.get("date_only") else it["dt"].strftime("%H:%M"))
            ttl = (it.get("title") or "").strip()
            src = it.get("source") or ""
            md.append("%d. **%s**（%s %s）" % (i, ttl[:70], src, hm))
            txt.append("%d. %s（%s %s）" % (i, ttl[:70], src, hm))
            bits = []
            if it["cls"]["topics"]:
                bits.append("影响 " + "、".join(it["cls"]["topics"]))
            if it["cls"]["tickers"]:
                bits.append("相关 " + "、".join(it["cls"]["tickers"]))
            if it["cls"]["hits"]:
                bits.append("命中 " + "、".join(it["cls"]["hits"]))
            link = (it.get("url") or "").strip()
            if link and len(link) <= 160:
                bits.append("原文 " + link)
            if bits:
                md.append("　" + "；".join(bits))
                txt.append("　" + "；".join(bits))
            md.append("")
    md_s = "\n".join(md).strip()
    txt_s = "\n".join(txt).strip()
    if len(md_s.encode("utf-8")) > WECOM_LIMIT_BYTES:
        tail = "\n…（内容过长已截断）"
        budget = WECOM_LIMIT_BYTES - len(tail.encode("utf-8"))
        md_s = md_s.encode("utf-8")[:budget].decode("utf-8", "ignore") + tail
    return title, txt_s, md_s


def push_news(cfg: dict, items: list[dict], channels: list[str], now: datetime,
              dry_run: bool = False, header: str = "财经要闻") -> bool:
    title, txt, md = format_news_bodies(items, now, header)
    results: dict = {}
    if "wecom" in channels:
        results["wecom"] = push_wecom(cfg, title, md, dry_run)
    if "wechat" in channels:
        results["wechat"] = push_wechat(cfg, title, txt, dry_run)
    # Server酱 每天只有 5 条，新闻不占它的配额
    ok = any(results.values())
    if not ok and results:
        log("新闻推送全部通道失败，下个周期重试")
    return ok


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


def netshort_latest_line(cfg: dict) -> str:
    """读取 data/netshort.csv 的最新一行，生成“净空单背景”短句；没有数据返回空串。"""
    path = cfg.get("netshort_csv", "data/netshort.csv")
    try:
        with open(path, "r", encoding="utf-8-sig") as f:
            rows = list(csv.DictReader(f))
        if not rows:
            return ""
        r = rows[-1]
        total = int(float(r.get("total_netshort") or 0))
        if total <= 0:
            return ""
        if total < 80000:
            zone = "低于8万·最好区"
        elif total < 90000:
            zone = "低于9万·考虑区"
        elif total > 130000:
            zone = "高于13万·见顶区"
        else:
            zone = "9-13万·中间区"
        return "净空单 %.2f 万手（%s，%s）" % (total / 10000, zone, r.get("date", ""))
    except Exception:
        return ""


def format_bodies(signals: list[dict], q: dict, cfg: dict) -> tuple[str, str, str]:
    """返回 (标题, Server酱正文, 企业微信markdown正文)。"""
    head = signals[0]["title"] if len(signals) == 1 else "%s 等 %d 项触发" % (signals[0]["title"], len(signals))
    title = "A50 %s  %.2f (%+.2f%%)" % (head, q["last"], q["pct"])

    def color(sig: dict, text: str) -> str:
        return '<font color="%s">%s</font>' % ("warning" if sig["dir"] == "up" else "info", text)

    ns_line = netshort_latest_line(cfg)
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
    ]
    if ns_line:
        lines += ["**净空单背景**：%s" % ns_line, ""]
    lines += [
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
    ]
    if ns_line:
        w_lines += ["**净空单背景**：%s" % ns_line, ""]
    w_lines += [rules_text(cfg)]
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
    if cfg.get("news_alert"):
        try:
            news = collect_news(cfg, st, now)
        except Exception as e:  # noqa: BLE001
            log("新闻扫描失败：%s" % e)
            news = []
        if news:
            hour_times = []
            for t in (st.get("news_push_times") or []):
                try:
                    if (now - datetime.strptime(t, "%Y-%m-%d %H:%M:%S").replace(tzinfo=TZ)).total_seconds() < 3600:
                        hour_times.append(t)
                except Exception:  # noqa: BLE001
                    pass
            limit = int(cfg.get("news_max_pushes_per_hour") or 0)
            if not channels:
                log("有 %d 条新闻但无可用通道" % len(news))
            elif limit > 0 and len(hour_times) >= limit:
                log("新闻推送已达每小时上限 %d 次，本轮先不发" % limit)
            elif push_news(cfg, news, channels, now, dry_run):
                seen = st.setdefault("news_seen", {})
                stamp = now.strftime("%Y-%m-%d %H:%M:%S")
                for it in news:
                    seen[it["key"]] = stamp
                hour_times.append(stamp)
                st["news_push_times"] = hour_times
                st["news_last_ts"] = stamp
                log("新闻推送：%d 条" % len(news))
    if cfg.get("announcement_alert"):
        try:
            anns = collect_announcements(cfg, st, now)
        except Exception as e:  # noqa: BLE001
            log("公告扫描失败：%s" % e)
            anns = []
        if anns:
            ann_times = []
            for t in (st.get("ann_push_times") or []):
                try:
                    if (now - datetime.strptime(t, "%Y-%m-%d %H:%M:%S").replace(tzinfo=TZ)).total_seconds() < 3600:
                        ann_times.append(t)
                except Exception:  # noqa: BLE001
                    pass
            limit = int(cfg.get("announcement_max_pushes_per_hour") or 0)
            if not channels:
                log("有 %d 条公告但无可用通道" % len(anns))
            elif limit > 0 and len(ann_times) >= limit:
                log("公告推送已达每小时上限 %d 次，本轮先不发" % limit)
            elif push_news(cfg, anns, channels, now, dry_run, header="公告雷达"):
                seen = st.setdefault("ann_seen", {})
                stamp = now.strftime("%Y-%m-%d %H:%M:%S")
                for it in anns:
                    seen[it["key"]] = stamp
                ann_times.append(stamp)
                st["ann_push_times"] = ann_times
                st["ann_last_ts"] = stamp
                log("公告推送：%d 条" % len(anns))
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
    log("a50-monitor %s" % VERSION)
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
