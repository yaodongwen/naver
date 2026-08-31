# -*- coding: utf-8 -*-

"""
Naver Finance 新闻爬虫配置文件

"""

import os
from pathlib import Path


# ======================================================
# 数据保存目录
# ======================================================

# 你的内网服务器以后改这里即可
#
# 例如：
# OUTPUT_ROOT = Path("/mnt/server/news")
#
# 运行
## umount ~/myserver 2>/dev/null
## rmdir ~/myserver 2>/dev/null
## sshfs dwyao@192.168.1.33:/mnt/nas-intern/homes/dwyao ~/myserver -o volname=MyServer,reconnect,ServerAliveInterval=15,defer_permissions,noappledouble -f
OUTPUT_ROOT = Path(
    os.getenv(
        "NAVER_OUTPUT_ROOT",
        "../outputs"
    )
).expanduser()

# ==========================
# 爬取模式
# ==========================

CRAWL_MODE = "full"


# 增量停止条件
# 连续多少页没有新增数据停止

STOP_REPEAT_PAGES = 3


# ======================================================
# 市场
# ======================================================

MARKETS = {

    # KOSPI
    "KOSPI": 0,

    # KOSDAQ
    "KOSDAQ": 1,

}



# ======================================================
# 测试参数
# ======================================================


# 测试阶段：
# 1
# 只跑1只股票

# 全量：
# None

MAX_STOCKS = None



# 每只股票测试新闻页数

# 测试：
# 2

# 全量：
# None

MAX_NEWS_PAGES_PER_STOCK = None

MAX_COMMENT_PAGES_PER_STOCK = 1000000



# ======================================================
# 性能优化配置
# ======================================================


# 股票级并发数
# 总请求并发约等于 STOCK_WORKERS * 单股票内正文并发
STOCK_WORKERS = int(
    os.getenv(
        "NAVER_STOCK_WORKERS",
        "16"
    )
)


# 新闻正文并发线程数
# 建议 3-8
NEWS_WORKERS = 8


# 评论请求线程数
# Naver限制较严，建议不要太高
COMMENT_WORKERS = 8


# HTTP连接池大小
# 高并发/IP池环境下应大于等于 NEWS_WORKERS 和 COMMENT_WORKERS
HTTP_POOL_MAXSIZE = int(
    os.getenv(
        "NAVER_HTTP_POOL_MAXSIZE",
        "256"
    )
)


# SQLite繁忙等待时间（秒）
CACHE_BUSY_TIMEOUT = int(
    os.getenv(
        "NAVER_CACHE_BUSY_TIMEOUT",
        "2"
    )
)



# ======================================================
# 缓存配置
# ======================================================


CACHE_DIR = (
    OUTPUT_ROOT /
    "cache"
)


# SQLite缓存文件
CACHE_DB_FILE = (
    CACHE_DIR /
    "naver_cache.sqlite3"
)



# 新闻失败重试次数
NEWS_RETRY = 3


# 评论失败重试次数
COMMENT_RETRY = 3



# 429限流等待最大时间（秒）
MAX_429_WAIT = 300



# ======================================================
# 评论运行模式
# ======================================================


# full:
# 第一次建立历史数据
#
# increment:
# 后续只抓最新评论页

COMMENT_MODE = "full"



# 增量模式抓取评论页数

COMMENT_INCREMENT_PAGES = 20



# ======================================================
# 请求配置
# ======================================================


REQUEST_TIMEOUT = 20



# SSL问题
# 你的Mac环境需要False

VERIFY_SSL = False



# 请求间隔

REQUEST_DELAY_MIN = 0.5

REQUEST_DELAY_MAX = 1.5



# 股票之间额外等待

STOCK_DELAY_MIN = 2

STOCK_DELAY_MAX = 3



USER_AGENTS = [

    (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 "
        "(KHTML, like Gecko) "
        "Chrome/126.0 Safari/537.36"
    ),


    (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 "
        "Chrome/131.0 Safari/537.36"
    ),

]



# ======================================================
# Naver URL
# ======================================================


NAVER_ROOT = (
    "https://finance.naver.com"
)


# 股票市值列表

MARKET_SUM_URL = (
    NAVER_ROOT +
    "/sise/sise_market_sum.naver"
)



# 股票主页

STOCK_MAIN_URL = (
    NAVER_ROOT +
    "/item/main.naver"
)



# 新闻iframe真实地址
#
# 已经通过你的Chrome验证
#
# /item/news_news.naver?
# code=000660&page=1&clusterId=

STOCK_NEWS_URL = (
    NAVER_ROOT +
    "/item/news_news.naver"
)



# ======================================================
# 文件
# ======================================================


STOCK_CACHE_FILE = (
    OUTPUT_ROOT /
    "stocks.csv"
)


NEWS_INDEX_FILE = (
    OUTPUT_ROOT /
    "news_index.csv"
)


FAILED_FILE = (
    OUTPUT_ROOT /
    "failed_news.jsonl"
)


LOG_FILE = (
    OUTPUT_ROOT /
    "crawler.log"
)



# ======================================================
# 行为控制
# ======================================================


# 已存在新闻是否跳过

SKIP_EXISTING = True



# 是否保存HTML

SAVE_HTML = False



# 正文最小长度

MIN_BODY_LENGTH = 100

# ======================================================
# 初始化目录
# ======================================================

OUTPUT_ROOT.mkdir(
    parents=True,
    exist_ok=True
)


CACHE_DIR.mkdir(
    parents=True,
    exist_ok=True
)

# ==========================
# 代理
# ==========================

PROXY_ENABLE = (
    os.getenv(
        "NAVER_PROXY_ENABLE",
        "1"
    ).lower()
    not in {
        "0",
        "false",
        "no",
        "off",
    }
)


PROXY_URL = os.getenv(
    "NAVER_PROXY_URL",
    "http://127.0.0.1:7897"
)


PROXIES = {

    "http":
        PROXY_URL,

    "https":
        PROXY_URL

}
