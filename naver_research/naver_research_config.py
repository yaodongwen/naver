# -*- coding: utf-8 -*-

"""
Naver Research 爬虫配置文件

设计原则：
1. Research 与股票新闻、评论分开保存。
2. Research 不强制绑定股票代码。
3. 公司研究报告可以另外保存 stock_name、stock_code。
4. 本地只作为暂存区，不再通过 SSHFS 逐条写服务器。
5. 后续由独立同步程序上传服务器并转换为 Parquet。
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Final


# ============================================================
# 一、项目路径
# ============================================================

PROJECT_ROOT: Final[Path] = Path(__file__).resolve().parent


# 本地临时数据根目录。
#
# 可以通过环境变量覆盖：
#
# export NAVER_RESEARCH_ROOT="/其他路径/research_spool"
#
# 默认：
# /Users/yaodongdong/Desktop/naver/research_spool
RESEARCH_ROOT: Final[Path] = Path(
    os.environ.get(
        "NAVER_RESEARCH_ROOT",
        str(PROJECT_ROOT / "research_spool")
    )
).expanduser().resolve()


# 原始研究报告 JSON
RAW_ROOT: Final[Path] = RESEARCH_ROOT / "raw"


# PDF 文件
PDF_ROOT: Final[Path] = RESEARCH_ROOT / "pdf"


# SQLite 缓存与进度
CACHE_ROOT: Final[Path] = RESEARCH_ROOT / "cache"


# 日志目录
LOG_ROOT: Final[Path] = RESEARCH_ROOT / "logs"


# 失败记录
FAILED_ROOT: Final[Path] = RESEARCH_ROOT / "failed"


# 临时下载文件
TEMP_ROOT: Final[Path] = RESEARCH_ROOT / "tmp"


# ============================================================
# 二、初始化本地目录
# ============================================================

# 注意：
# 这里必须是 Mac 本地普通目录。
# 不要配置为：
#
# /Users/yaodongdong/myserver/...
#
# 因为 SSHFS/macFUSE 中断后可能出现：
# Device not configured
# FileExistsError
# SQLite unable to open database file
LOCAL_DIRECTORIES: Final[tuple[Path, ...]] = (
    RESEARCH_ROOT,
    RAW_ROOT,
    PDF_ROOT,
    CACHE_ROOT,
    LOG_ROOT,
    FAILED_ROOT,
    TEMP_ROOT,
)


def initialize_research_directories() -> None:
    """
    创建 Research 爬虫需要的本地目录。

    如果路径不可写，会在程序启动阶段直接抛出明确异常。
    """

    for directory in LOCAL_DIRECTORIES:
        try:
            directory.mkdir(
                parents=True,
                exist_ok=True,
            )
        except OSError as exc:
            raise RuntimeError(
                "无法创建 Research 本地目录：{}\n"
                "请确认该路径是 Mac 本地磁盘目录，"
                "不要使用已中断的 SSHFS/macFUSE 挂载目录。\n"
                "原始错误：{}".format(
                    directory,
                    exc,
                )
            ) from exc

        if not directory.is_dir():
            raise RuntimeError(
                "Research 路径存在，但不是目录：{}".format(
                    directory
                )
            )

        if not os.access(
            str(directory),
            os.W_OK,
        ):
            raise RuntimeError(
                "Research 目录没有写权限：{}".format(
                    directory
                )
            )


# ============================================================
# 三、缓存数据库
# ============================================================

RESEARCH_CACHE_DB: Final[Path] = (
    CACHE_ROOT /
    "naver_research_cache.sqlite3"
)


# SQLite 连接等待时间
SQLITE_TIMEOUT_SECONDS: Final[int] = 30


# ============================================================
# 四、日志
# ============================================================

RESEARCH_LOG_FILE: Final[Path] = (
    LOG_ROOT /
    "naver_research.log"
)


LOG_LEVEL: Final[str] = "INFO"


# ============================================================
# 五、Naver Research 地址
# ============================================================

BASE_URL: Final[str] = "https://finance.naver.com"


RESEARCH_HOME_URL: Final[str] = (
    BASE_URL +
    "/research/"
)


# 六类报告。
#
# category：
# 程序内部使用的稳定英文分类。
#
# list_path：
# 报告列表地址。
#
# display_name：
# 日志和中文说明使用。
#
# has_stock：
# 是否存在明确的股票名称或股票代码字段。
RESEARCH_CATEGORIES: Final[dict[str, dict[str, object]]] = {
    "market": {
        "display_name": "市场信息报告",
        "korean_name": "시황정보 리포트",
        "list_path": "/research/market_info_list.naver",
        "has_stock": False,
    },

    "invest": {
        "display_name": "投资信息报告",
        "korean_name": "투자정보 리포트",
        "list_path": "/research/invest_list.naver",
        "has_stock": False,
    },

    "company": {
        "display_name": "股票分析报告",
        "korean_name": "종목분석 리포트",
        "list_path": "/research/company_list.naver",
        "has_stock": True,
    },

    "industry": {
        "display_name": "行业分析报告",
        "korean_name": "산업분석 리포트",
        "list_path": "/research/industry_list.naver",
        "has_stock": False,
    },

    "economy": {
        "display_name": "经济分析报告",
        "korean_name": "경제분석 리포트",
        "list_path": "/research/economy_list.naver",
        "has_stock": False,
    },

    "debenture": {
        "display_name": "债券分析报告",
        "korean_name": "채권분석 리포트",
        "list_path": "/research/debenture_list.naver",
        "has_stock": False,
    },
}


def get_research_list_url(
    category: str,
    page: int = 1,
) -> str:
    """
    生成指定报告分类和页码的列表地址。

    示例：
        get_research_list_url("market", 1)

    返回：
        https://finance.naver.com/research/
        market_info_list.naver?page=1
    """

    category_config = RESEARCH_CATEGORIES.get(
        category
    )

    if category_config is None:
        raise ValueError(
            "不支持的 Research 分类：{}；可选值：{}".format(
                category,
                ", ".join(
                    RESEARCH_CATEGORIES.keys()
                ),
            )
        )

    if page < 1:
        raise ValueError(
            "page 必须大于或等于 1"
        )

    list_path = str(
        category_config["list_path"]
    )

    return "{}{}?page={}".format(
        BASE_URL,
        list_path,
        page,
    )


# ============================================================
# 六、请求参数
# ============================================================

REQUEST_HEADERS: Final[dict[str, str]] = {
    "User-Agent": (
        "Mozilla/5.0 "
        "(Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 "
        "(KHTML, like Gecko) "
        "Chrome/150.0.0.0 "
        "Safari/537.36"
    ),

    "Accept": (
        "text/html,"
        "application/xhtml+xml,"
        "application/xml;q=0.9,"
        "image/avif,"
        "image/webp,"
        "*/*;q=0.8"
    ),

    "Accept-Language": (
        "ko-KR,ko;q=0.9,"
        "zh-CN;q=0.8,"
        "en;q=0.7"
    ),

    "Connection": "keep-alive",

    "Referer": RESEARCH_HOME_URL,
}


# HTML 请求超时
HTML_TIMEOUT_SECONDS: Final[int] = 30


# PDF 下载超时
PDF_TIMEOUT_SECONDS: Final[int] = 120


# PDF 下载整文件重试次数。
#
# HTTPAdapter 的 read retry 不一定覆盖 iter_content() 已经开始
# 流式读取后发生的 IncompleteRead / ChunkedEncodingError。
PDF_DOWNLOAD_RETRIES: Final[int] = int(
    os.environ.get(
        "NAVER_RESEARCH_PDF_DOWNLOAD_RETRIES",
        "3",
    )
)


# PDF 下载并发上限。
#
# 详情页可以高并发，但 PDF 是长连接/大流量，更容易被代理或远端断流。
PDF_DOWNLOAD_WORKERS: Final[int] = int(
    os.environ.get(
        "NAVER_RESEARCH_PDF_DOWNLOAD_WORKERS",
        "8",
    )
)


# 请求失败重试次数
REQUEST_RETRIES: Final[int] = 4


# 重试退避基数
RETRY_BACKOFF_SECONDS: Final[float] = 2.0


# 每次普通请求之间的随机等待时间
REQUEST_SLEEP_MIN_SECONDS: Final[float] = 1.0
REQUEST_SLEEP_MAX_SECONDS: Final[float] = 2.5


# 每页处理完成后的等待时间
PAGE_SLEEP_MIN_SECONDS: Final[float] = 1.5
PAGE_SLEEP_MAX_SECONDS: Final[float] = 3.5


# PDF 下载之间的等待时间
PDF_SLEEP_MIN_SECONDS: Final[float] = 1.0
PDF_SLEEP_MAX_SECONDS: Final[float] = 2.0


# 详情页与PDF下载并发 worker 数。
#
# 默认保持单线程，避免不带参数运行时突然增加请求压力。
DEFAULT_DETAIL_WORKERS: Final[int] = int(
    os.environ.get(
        "NAVER_RESEARCH_DETAIL_WORKERS",
        "1",
    )
)


# ============================================================
# 七、爬取范围
# ============================================================

# 默认爬取全部六类报告
DEFAULT_CATEGORIES: Final[tuple[str, ...]] = (
    "market",
    "invest",
    "company",
    "industry",
    "economy",
    "debenture",
)


# 默认开始页
DEFAULT_START_PAGE: Final[int] = 1


# 最大页数。
#
# None：
# 自动爬到没有数据为止。
#
# 测试时可以暂时改为：
# DEFAULT_MAX_PAGES = 3
DEFAULT_MAX_PAGES: Final[int | None] = None


# 连续多少页没有有效报告后停止
MAX_CONSECUTIVE_EMPTY_PAGES: Final[int] = 2


# ============================================================
# 八、运行模式
# ============================================================

# incremental：
# 已经成功保存的 report_id 直接跳过。
#
# full：
# 继续扫描全部历史页面，但已经存在的报告仍默认不重复保存。
DEFAULT_CRAWL_MODE: Final[str] = "incremental"


VALID_CRAWL_MODES: Final[tuple[str, ...]] = (
    "incremental",
    "full",
)


# 增量模式下，如果某一页所有报告均已存在，
# 连续达到此页数后，可以提前停止。
INCREMENTAL_STOP_EXISTING_PAGES: Final[int] = 3


# ============================================================
# 九、PDF配置
# ============================================================

# 是否下载PDF
DOWNLOAD_PDF: Final[bool] = True


# 已经存在PDF时是否跳过
SKIP_EXISTING_PDF: Final[bool] = True


# PDF 最大允许大小。
#
# 200 MB，防止异常链接导致磁盘占用失控。
MAX_PDF_SIZE_BYTES: Final[int] = (
    200 *
    1024 *
    1024
)


# PDF 下载分块大小
PDF_CHUNK_SIZE_BYTES: Final[int] = (
    1024 *
    1024
)


# PDF 文件头
PDF_MAGIC_HEADER: Final[bytes] = b"%PDF"


# ============================================================
# 十、JSON保存
# ============================================================

# 是否跳过已经存在且合法的JSON
SKIP_EXISTING_JSON: Final[bool] = True


# JSON缩进。
#
# 本地调试阶段使用 2，方便查看。
# 后续改成 JSONL/Parquet 后可以取消缩进。
JSON_INDENT: Final[int | None] = 2


# JSON是否保留韩文原文
JSON_ENSURE_ASCII: Final[bool] = False


# ============================================================
# 十一、保存目录结构
# ============================================================

def get_report_json_directory(
    category: str,
    year: int,
    month: int,
    day: int,
) -> Path:
    """
    获取报告 JSON 保存目录。

    最终结构：

    research_spool/
      raw/
        market/
          year=2026/
            month=08/
              day=07/
                37070.json
    """

    return (
        RAW_ROOT /
        category /
        "year={:04d}".format(year) /
        "month={:02d}".format(month) /
        "day={:02d}".format(day)
    )


def get_report_pdf_directory(
    category: str,
    year: int,
    month: int,
    day: int,
) -> Path:
    """
    获取PDF保存目录。

    最终结构：

    research_spool/
      pdf/
        market/
          year=2026/
            month=08/
              day=07/
                37070.pdf
    """

    return (
        PDF_ROOT /
        category /
        "year={:04d}".format(year) /
        "month={:02d}".format(month) /
        "day={:02d}".format(day)
    )


# ============================================================
# 十二、字段版本
# ============================================================

# 后续字段变化时提升版本，便于历史数据迁移。
RESEARCH_SCHEMA_VERSION: Final[int] = 2


# 数据来源名称
DATA_SOURCE_NAME: Final[str] = "naver_finance_research"


# ============================================================
# 十三、开发调试
# ============================================================

DEBUG: Final[bool] = False


# 是否保存抓取失败的HTML，方便分析页面结构变化
SAVE_FAILED_HTML: Final[bool] = True


# 失败HTML最大保留数量
MAX_FAILED_HTML_FILES: Final[int] = 500


# ============================================================
# 十四、配置检查
# ============================================================

def validate_research_config() -> None:
    """
    检查配置是否存在明显错误。
    """

    if DEFAULT_CRAWL_MODE not in VALID_CRAWL_MODES:
        raise ValueError(
            "DEFAULT_CRAWL_MODE 配置错误：{}".format(
                DEFAULT_CRAWL_MODE
            )
        )

    if REQUEST_SLEEP_MIN_SECONDS < 0:
        raise ValueError(
            "REQUEST_SLEEP_MIN_SECONDS 不能小于0"
        )

    if (
        REQUEST_SLEEP_MAX_SECONDS <
        REQUEST_SLEEP_MIN_SECONDS
    ):
        raise ValueError(
            "REQUEST_SLEEP_MAX_SECONDS "
            "不能小于 REQUEST_SLEEP_MIN_SECONDS"
        )

    if REQUEST_RETRIES < 1:
        raise ValueError(
            "REQUEST_RETRIES 必须大于或等于1"
        )

    if PDF_DOWNLOAD_RETRIES < 1:
        raise ValueError(
            "PDF_DOWNLOAD_RETRIES 必须大于或等于1"
        )

    if PDF_DOWNLOAD_WORKERS < 1:
        raise ValueError(
            "PDF_DOWNLOAD_WORKERS 必须大于或等于1"
        )

    for category in DEFAULT_CATEGORIES:
        if category not in RESEARCH_CATEGORIES:
            raise ValueError(
                "默认分类不存在：{}".format(
                    category
                )
            )


def initialize_research_config() -> None:
    """
    程序入口调用的统一初始化函数。
    """

    validate_research_config()
    initialize_research_directories()


# 不在 import 阶段自动执行 mkdir。
#
# 这样可以避免：
# import 配置文件时，因为临时网络磁盘掉线，
# 导致整个程序无法导入。
#
# 应当由 run_naver_research.py 启动时显式调用：
#
# initialize_research_config()
