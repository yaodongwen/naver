# -*- coding: utf-8 -*-

"""
Naver Finance Research 核心爬虫。

支持六类报告：

1. market      市场信息报告
2. invest      投资信息报告
3. company     股票分析报告
4. industry    行业分析报告
5. economy     经济分析报告
6. debenture   债券分析报告

保存结构：

research_spool/
├── raw/
│   ├── market/year=2026/month=08/day=07/*.json
│   ├── invest/year=2026/month=08/day=07/*.json
│   ├── company/year=2026/month=08/day=07/*.json
│   ├── industry/year=2026/month=08/day=07/*.json
│   ├── economy/year=2026/month=08/day=07/*.json
│   └── debenture/year=2026/month=08/day=07/*.json
│
├── pdf/
│   ├── market/year=2026/month=08/day=07/*.pdf
│   ├── invest/year=2026/month=08/day=07/*.pdf
│   ├── company/year=2026/month=08/day=07/*.pdf
│   ├── industry/year=2026/month=08/day=07/*.pdf
│   ├── economy/year=2026/month=08/day=07/*.pdf
│   └── debenture/year=2026/month=08/day=07/*.pdf
│
├── failed/
├── cache/
└── logs/
"""

from __future__ import annotations

import hashlib
import html
import json
import logging
import os
import random
import re
import shutil
import threading
import time
import traceback

from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, asdict
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import (
    parse_qs,
    urljoin,
    urlparse,
)

import requests
from bs4 import BeautifulSoup, Tag
from requests import Response, Session
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from naver_research_config import (
    BASE_URL,
    DATA_SOURCE_NAME,
    DEBUG,
    DEFAULT_DETAIL_WORKERS,
    DOWNLOAD_PDF,
    FAILED_ROOT,
    HTML_TIMEOUT_SECONDS,
    JSON_ENSURE_ASCII,
    JSON_INDENT,
    MAX_CONSECUTIVE_EMPTY_PAGES,
    MAX_FAILED_HTML_FILES,
    MAX_PDF_SIZE_BYTES,
    PAGE_SLEEP_MAX_SECONDS,
    PAGE_SLEEP_MIN_SECONDS,
    PDF_CHUNK_SIZE_BYTES,
    PDF_DOWNLOAD_RETRIES,
    PDF_DOWNLOAD_WORKERS,
    PDF_MAGIC_HEADER,
    INCREMENTAL_STOP_EXISTING_PAGES,
    PDF_SLEEP_MAX_SECONDS,
    PDF_SLEEP_MIN_SECONDS,
    PDF_TIMEOUT_SECONDS,
    RETRY_BACKOFF_SECONDS,
    REQUEST_RETRIES,
    REQUEST_SLEEP_MAX_SECONDS,
    REQUEST_SLEEP_MIN_SECONDS,
    RESEARCH_CATEGORIES,
    RESEARCH_SCHEMA_VERSION,
    SAVE_FAILED_HTML,
    SKIP_EXISTING_JSON,
    SKIP_EXISTING_PDF,
    TEMP_ROOT,
    REQUEST_HEADERS,
    get_report_json_directory,
    get_report_pdf_directory,
    get_research_list_url,
)

from naver_research_cache import (
    get_report_record,
    mark_content_saved,
    mark_pdf_saved,
    mark_pdf_unavailable,
    mark_report_failed,
    record_page_failure,
    report_exists,
    report_pdf_saved,
    update_page_progress,
    upsert_discovered_report,
)


LOGGER = logging.getLogger(
    "naver_research"
)


_THREAD_LOCAL = threading.local()

_PDF_DOWNLOAD_RETRIES = PDF_DOWNLOAD_RETRIES
_PDF_DOWNLOAD_SEMAPHORE = threading.BoundedSemaphore(
    max(
        1,
        PDF_DOWNLOAD_WORKERS,
    )
)


def configure_pdf_download_limits(
    *,
    workers: int | None = None,
    retries: int | None = None,
) -> None:
    """
    Configure PDF download throttling for the current process.
    """

    global _PDF_DOWNLOAD_RETRIES
    global _PDF_DOWNLOAD_SEMAPHORE

    if retries is not None:

        if retries < 1:
            raise ValueError(
                "PDF下载重试次数必须大于或等于1"
            )

        _PDF_DOWNLOAD_RETRIES = retries

    if workers is not None:

        if workers < 1:
            raise ValueError(
                "PDF下载并发数必须大于或等于1"
            )

        _PDF_DOWNLOAD_SEMAPHORE = threading.BoundedSemaphore(
            workers
        )


# ============================================================
# 一、数据模型
# ============================================================

@dataclass
class ResearchListItem:
    """
    列表页中的一条研究报告。
    """

    report_type: str
    report_id: str

    title: str
    securities_company: str

    published_date: str | None
    views: int | None

    detail_url: str
    list_url: str
    list_page: int

    stock_code: str | None = None
    stock_name: str | None = None

    classification: str | None = None

    pdf_hint: bool = False


def build_research_list_signature(
    items: list[ResearchListItem],
) -> tuple[str, ...]:
    """
    Build a stable signature for one parsed list page.

    Naver Finance may return the last available list page when the requested
    page number is beyond the real end. Page numbers still increase, so the
    crawler must compare page content, not only the requested page number.
    """

    return tuple(
        item.report_id
        for item in items
    )


@dataclass
class ResearchDetail:
    """
    Naver Research 详情页标准数据结构。
    """

    # 主键
    report_type: str
    report_id: str

    # 基础字段
    title: str

    securities_company: str | None = None
    analyst: str | None = None

    published_date: str | None = None
    views: int | None = None

    # 股票/行业
    stock_code: str | None = None
    stock_name: str | None = None
    classification: str | None = None

    # company特有
    investment_opinion: str | None = None

    target_price: int | None = None
    target_price_text: str | None = None

    # 正文
    content: str = ""

    # URL
    list_url: str | None = None
    detail_url: str | None = None

    pdf_url: str | None = None
    pdf_path: str | None = None

    # 抓取时间
    crawl_time: str | None = None

    # schema
    schema_version: int = RESEARCH_SCHEMA_VERSION

# ============================================================
# 二、时间与文本工具
# ============================================================

def get_crawl_time() -> str:
    """
    返回当前抓取时间。

    统一使用 UTC ISO-8601，
    例如：

        2026-08-07T06:45:31.123456Z

    后续进入 PostgreSQL / Parquet 时可以直接转 timestamp。
    """

    return (
        datetime
        .now(timezone.utc)
        .isoformat(timespec="microseconds")
        .replace("+00:00", "Z")
    )

def utc_now_iso() -> str:
    """
    返回 UTC ISO 8601 时间。
    """

    return datetime.now(
        timezone.utc
    ).isoformat()


def clean_text(
    value: Any,
) -> str:
    """
    清理网页文本中的多余空白。
    """

    if value is None:
        return ""

    text = html.unescape(
        str(value)
    )

    text = text.replace(
        "\xa0",
        " ",
    )

    text = re.sub(
        r"[ \t\r\f\v]+",
        " ",
        text,
    )

    text = re.sub(
        r"\n[ \t]+",
        "\n",
        text,
    )

    text = re.sub(
        r"\n{3,}",
        "\n\n",
        text,
    )

    return text.strip()


def safe_filename(
    value: str,
    max_length: int = 120,
) -> str:
    """
    生成安全文件名。

    正常情况下报告文件主要使用 report_id，
    此函数用于失败页面或辅助文件命名。
    """

    value = clean_text(
        value
    )

    value = re.sub(
        r'[\\/:*?"<>|\x00-\x1f]',
        "_",
        value,
    )

    value = re.sub(
        r"\s+",
        "_",
        value,
    )

    value = value.strip(
        "._ "
    )

    if not value:
        value = "untitled"

    return value[:max_length]


def parse_integer(
    value: Any,
) -> int | None:
    """
    从字符串中解析整数。

    示例：
        "66"       -> 66
        "1,234"    -> 1234
        "조회수 66" -> 66
    """

    if value is None:
        return None

    text = str(value)

    match = re.search(
        r"(\d[\d,]*)",
        text,
    )

    if match is None:
        return None

    try:
        return int(
            match.group(1).replace(
                ",",
                "",
            )
        )

    except ValueError:
        return None


def normalize_date(
    value: Any,
) -> str | None:
    """
    将网页日期统一转换为 YYYY-MM-DD。

    支持：

    2026.08.07
    2026-08-07
    2026/08/07
    2026년 8월 7일
    """

    if value is None:
        return None

    text = clean_text(
        value
    )

    patterns = (
        r"(?P<year>\d{4})[.\-/]\s*"
        r"(?P<month>\d{1,2})[.\-/]\s*"
        r"(?P<day>\d{1,2})",

        r"(?P<year>\d{4})\s*년\s*"
        r"(?P<month>\d{1,2})\s*월\s*"
        r"(?P<day>\d{1,2})\s*일",
    )

    for pattern in patterns:

        match = re.search(
            pattern,
            text,
        )

        if match is None:
            continue

        try:
            parsed = date(
                int(match.group("year")),
                int(match.group("month")),
                int(match.group("day")),
            )

            return parsed.isoformat()

        except ValueError:
            continue

    return None

def normalize_research_date(
    value: Any,
) -> str | None:
    """
    Naver Research 日期标准化。

    支持：

    26.08.07
        ->
    2026-08-07

    2026.08.07
        ->
    2026-08-07

    2026-08-07
        ->
    2026-08-07
    """

    if value is None:
        return None

    text = clean_text(
        value
    )

    if not text:
        return None

    # --------------------------------------------------------
    # YYYY.MM.DD
    # --------------------------------------------------------

    match = re.search(
        r"(?P<year>\d{4})[.\-/]"
        r"(?P<month>\d{1,2})[.\-/]"
        r"(?P<day>\d{1,2})",
        text,
    )

    if match:

        try:

            parsed = date(
                int(
                    match.group("year")
                ),
                int(
                    match.group("month")
                ),
                int(
                    match.group("day")
                ),
            )

            return parsed.isoformat()

        except ValueError:
            return None

    # --------------------------------------------------------
    # YY.MM.DD
    # Naver Research 当前列表使用这种格式
    # --------------------------------------------------------

    match = re.search(
        r"(?<!\d)"
        r"(?P<year>\d{2})[.]"
        r"(?P<month>\d{1,2})[.]"
        r"(?P<day>\d{1,2})"
        r"(?!\d)",
        text,
    )

    if match:

        try:

            year = int(
                match.group("year")
            )

            # Naver Research 历史报告按2000年以后处理。
            year += 2000

            parsed = date(
                year,
                int(
                    match.group("month")
                ),
                int(
                    match.group("day")
                ),
            )

            return parsed.isoformat()

        except ValueError:
            return None

    # --------------------------------------------------------
    # 最后再调用原来的通用日期函数
    # --------------------------------------------------------

    return normalize_date(
        text
    )

def date_parts(
    published_date: str | None,
) -> tuple[int, int, int]:
    """
    根据发布日期生成目录分区日期。

    如果发布日期缺失，使用当前 UTC 日期。
    """

    if published_date:

        try:
            parsed = date.fromisoformat(
                published_date
            )

            return (
                parsed.year,
                parsed.month,
                parsed.day,
            )

        except ValueError:
            pass

    now = datetime.now(
        timezone.utc
    )

    return (
        now.year,
        now.month,
        now.day,
    )


def random_sleep(
    minimum: float,
    maximum: float,
) -> None:
    """
    随机等待。
    """

    if maximum <= 0:
        return

    duration = random.uniform(
        max(0.0, minimum),
        max(minimum, maximum),
    )

    time.sleep(
        duration
    )


# ============================================================
# 三、网络请求
# ============================================================

def create_session(
    *,
    pool_size: int = 10,
) -> Session:
    """
    创建带连接池和重试策略的 requests.Session。
    """

    session = requests.Session()

    retry = Retry(
        total=REQUEST_RETRIES,
        connect=REQUEST_RETRIES,
        read=REQUEST_RETRIES,
        status=REQUEST_RETRIES,

        backoff_factor=RETRY_BACKOFF_SECONDS,

        status_forcelist=(
            429,
            500,
            502,
            503,
            504,
        ),

        allowed_methods=(
            "GET",
            "HEAD",
        ),

        raise_on_status=False,
    )

    safe_pool_size = max(
        1,
        pool_size,
    )

    adapter = HTTPAdapter(
        max_retries=retry,
        pool_connections=safe_pool_size,
        pool_maxsize=safe_pool_size,
    )

    session.mount(
        "http://",
        adapter,
    )

    session.mount(
        "https://",
        adapter,
    )

    session.headers.update(
        REQUEST_HEADERS
    )

    return session


def get_thread_session(
    *,
    pool_size: int = 1,
) -> Session:
    """
    获取当前线程专用 Session。

    requests.Session 不是严格线程安全对象；
    并发处理详情页/PDF时，每个 worker 复用自己的连接池。
    """

    session = getattr(
        _THREAD_LOCAL,
        "session",
        None,
    )

    if session is None:

        session = create_session(
            pool_size=pool_size,
        )

        _THREAD_LOCAL.session = session

    return session


def decode_naver_html(
    response: Response,
) -> str:
    """
    解码 Naver Finance HTML。

    Naver Finance 的部分旧页面可能使用 EUC-KR/CP949。
    因此不完全依赖 requests 自动判断。
    """

    content = response.content

    encodings: list[str] = []

    if response.encoding:
        encodings.append(
            response.encoding
        )

    if response.apparent_encoding:
        encodings.append(
            response.apparent_encoding
        )

    encodings.extend(
        [
            "euc-kr",
            "cp949",
            "utf-8",
        ]
    )

    tested: set[str] = set()

    for encoding in encodings:

        normalized = encoding.lower()

        if normalized in tested:
            continue

        tested.add(
            normalized
        )

        try:
            text = content.decode(
                encoding
            )

            # 页面中通常会出现这些结构。
            # 用于避免自动检测成错误的单字节编码。
            if (
                "<html" in text.lower()
                or "<table" in text.lower()
                or "<body" in text.lower()
            ):
                return text

        except (
            UnicodeDecodeError,
            LookupError,
        ):
            continue

    return content.decode(
        "utf-8",
        errors="replace",
    )


def request_html(
    session: Session,
    url: str,
    *,
    referer: str | None = None,
) -> str:
    """
    请求 HTML 页面。
    """

    headers: dict[str, str] = {}

    if referer:
        headers["Referer"] = referer

    response = session.get(
        url,
        headers=headers,
        timeout=HTML_TIMEOUT_SECONDS,
    )

    response.raise_for_status()

    return decode_naver_html(
        response
    )


# ============================================================
# 四、URL与报告ID
# ============================================================

def absolute_url(
    url: str | None,
) -> str | None:
    """
    将相对地址转换为绝对地址。
    """

    if not url:
        return None

    return urljoin(
        BASE_URL,
        url,
    )


def extract_report_id(
    url: str,
) -> str | None:
    """
    从详情页 URL 中提取 nid。

    示例：

    market_info_read.naver?nid=37070&page=1
    """

    query = parse_qs(
        urlparse(url).query
    )

    values = query.get(
        "nid"
    )

    if not values:
        return None

    report_id = str(
        values[0]
    ).strip()

    return report_id or None


def extract_stock_code(
    url: str | None,
) -> str | None:
    """
    尝试从URL查询参数提取股票代码。
    """

    if not url:
        return None

    query = parse_qs(
        urlparse(url).query
    )

    for key in (
        "code",
        "itemcode",
        "stock_code",
    ):
        values = query.get(
            key
        )

        if not values:
            continue

        code = str(
            values[0]
        ).strip()

        if re.fullmatch(
            r"\d{6}",
            code,
        ):
            return code

    return None


# ============================================================
# 五、列表页解析
# ============================================================

def find_list_table(
    soup: BeautifulSoup,
) -> Tag | None:
    """
    查找研究报告列表表格。
    """

    selectors = (
        "table.type_1",
        "table[summary*='리포트']",
        "div.box_type_m table",
        "table",
    )

    for selector in selectors:

        for table in soup.select(
            selector
        ):

            if table.select_one(
                "a[href*='_read.naver'][href*='nid=']"
            ):
                return table

    return None


def get_cell_texts(
    row: Tag,
) -> list[str]:
    """
    获取表格行内各单元格文本。
    """

    return [
        clean_text(
            cell.get_text(
                " ",
                strip=True,
            )
        )
        for cell in row.select(
            ":scope > td"
        )
    ]


def find_title_cell_index(
    row: Tag,
    title_link: Tag,
) -> int | None:
    """
    查找标题链接所在 td 的位置。
    """

    cells = row.select(
        ":scope > td"
    )

    for index, cell in enumerate(
        cells
    ):
        if (
            title_link is cell
            or title_link in cell.descendants
        ):
            return index

    return None


def parse_list_metadata(
    report_type: str,
    row: Tag,
    title_link: Tag,
) -> dict[str, Any]:
    """
    从列表表格行中提取：

    - 证券公司
    - 日期
    - 浏览量
    - 股票名称
    - 分类名称
    """

    cells = row.select(
        ":scope > td"
    )

    cell_texts = get_cell_texts(
        row
    )

    title_index = find_title_cell_index(
        row,
        title_link,
    )

    published_date: str | None = None
    date_index: int | None = None

    for index, text in enumerate(
        cell_texts
    ):

        parsed_date = normalize_date(
            text
        )

        if parsed_date:
            published_date = parsed_date
            date_index = index
            break

    views: int | None = None

    # 一般浏览量位于日期之后的最后一个数字单元格。
    search_start = (
        date_index + 1
        if date_index is not None
        else 0
    )

    for index in range(
        len(cell_texts) - 1,
        search_start - 1,
        -1,
    ):

        text = cell_texts[index]

        if not text:
            continue

        if normalize_date(text):
            continue

        parsed_number = parse_integer(
            text
        )

        if parsed_number is not None:
            views = parsed_number
            break

    securities_company = ""

    if date_index is not None:

        for index in range(
            date_index - 1,
            -1,
            -1,
        ):

            if (
                title_index is not None
                and index == title_index
            ):
                continue

            text = cell_texts[index]

            if not text:
                continue

            # PDF图标单元格、仅数字单元格不作为证券公司。
            if re.fullmatch(
                r"[\d,]+",
                text,
            ):
                continue

            securities_company = text
            break

    stock_name: str | None = None
    stock_code: str | None = None
    classification: str | None = None

    if (
        title_index is not None
        and title_index > 0
    ):

        preceding_texts = [
            text
            for text in cell_texts[:title_index]
            if text
        ]

        if preceding_texts:

            preceding_value = preceding_texts[-1]

            if report_type == "company":
                stock_name = preceding_value

            elif report_type in (
                "industry",
                "invest",
                "economy",
                "debenture",
            ):
                classification = preceding_value

    if report_type == "company":

        # 有些公司报告的股票名称本身包含详情链接。
        for anchor in row.select(
            "a[href]"
        ):

            code = extract_stock_code(
                anchor.get(
                    "href"
                )
            )

            if code:
                stock_code = code
                break

    pdf_hint = bool(
        row.select_one(
            "a[href$='.pdf'], "
            "a[href*='.pdf?'], "
            "img[src*='pdf'], "
            "td.file img"
        )
    )

    return {
        "securities_company": securities_company,
        "published_date": published_date,
        "views": views,

        "stock_code": stock_code,
        "stock_name": stock_name,
        "classification": classification,

        "pdf_hint": pdf_hint,
    }


def parse_research_list(
    report_type: str,
    html_text: str,
    *,
    list_url: str,
    page: int,
) -> list[ResearchListItem]:
    """
    解析 Naver Research 六类列表页。

    列结构：

    market / invest / economy / debenture
        标题 | 证券公司 | 附件 | 日期 | 浏览量

    industry
        分类 | 标题 | 证券公司 | 附件 | 日期 | 浏览量

    company
        股票名称 | 标题 | 证券公司 | 附件 | 日期 | 浏览量
    """

    if report_type not in RESEARCH_CATEGORIES:
        raise ValueError(
            "不支持的报告类型：{}".format(
                report_type
            )
        )

    soup = BeautifulSoup(
        html_text,
        "lxml",
    )

    results: list[ResearchListItem] = []
    seen_ids: set[str] = set()

    # ========================================================
    # 1. 找真正的报告列表 table
    # ========================================================

    table = None

    for candidate in soup.find_all(
        "table",
        class_="type_1",
    ):

        if candidate.find(
            "a",
            href=re.compile(
                r"_read\.naver\?.*nid="
            ),
        ):
            table = candidate
            break

    if table is None:

        LOGGER.warning(
            "[%s] 没有找到报告列表 table",
            report_type,
        )

        return results

    rows = table.find_all(
        "tr"
    )

    LOGGER.info(
        "[%s] 报告列表 table 共找到 %s 个 tr",
        report_type,
        len(rows),
    )

    # ========================================================
    # 2. 根据类型确定各列位置
    # ========================================================

    if report_type == "industry":

        # 分类 | 标题 | 证券公司 | 附件 | 日期 | 浏览量
        extra_index = 0
        title_index = 1
        company_index = 2
        file_index = 3
        date_index = 4
        views_index = 5

    elif report_type == "company":

        # 股票名称 | 标题 | 证券公司 | 附件 | 日期 | 浏览量
        extra_index = 0
        title_index = 1
        company_index = 2
        file_index = 3
        date_index = 4
        views_index = 5

    else:

        # 标题 | 证券公司 | 附件 | 日期 | 浏览量
        extra_index = None
        title_index = 0
        company_index = 1
        file_index = 2
        date_index = 3
        views_index = 4

    # ========================================================
    # 3. 逐行解析
    # ========================================================

    for row in rows:

        cols = row.find_all(
            "td",
            recursive=False,
        )

        # 跳过空白线、分隔线等
        required_columns = (
            views_index + 1
        )

        if len(cols) < required_columns:
            continue

        # ----------------------------------------------------
        # 标题
        # ----------------------------------------------------

        title_cell = cols[
            title_index
        ]

        title_link = title_cell.find(
            "a",
            href=True,
        )

        if title_link is None:
            continue

        href = str(
            title_link.get(
                "href",
                ""
            )
        ).strip()

        if not href:
            continue

        if (
            "_read.naver" not in href
            or "nid=" not in href
        ):
            continue

        detail_url = urljoin(
            list_url,
            href,
        )

        report_id = extract_report_id(
            detail_url
        )

        if not report_id:
            continue

        if report_id in seen_ids:
            continue

        seen_ids.add(
            report_id
        )

        title = clean_text(
            title_link.get_text(
                " ",
                strip=True,
            )
        )

        if not title:
            continue

        # ----------------------------------------------------
        # 证券公司
        # ----------------------------------------------------

        securities_company = clean_text(
            cols[
                company_index
            ].get_text(
                " ",
                strip=True,
            )
        )

        # ----------------------------------------------------
        # 日期
        # ----------------------------------------------------

        published_date = (
            normalize_research_date(
                clean_text(
                    cols[
                        date_index
                    ].get_text(
                        " ",
                        strip=True,
                    )
                )
            )
        )

        # ----------------------------------------------------
        # 浏览量
        # ----------------------------------------------------

        views = parse_integer(
            clean_text(
                cols[
                    views_index
                ].get_text(
                    " ",
                    strip=True,
                )
            )
        )

        # ----------------------------------------------------
        # PDF
        # ----------------------------------------------------

        pdf_hint = False

        file_cell = cols[
            file_index
        ]

        pdf_anchor = file_cell.find(
            "a",
            href=True,
        )

        if pdf_anchor is not None:

            pdf_href = str(
                pdf_anchor.get(
                    "href",
                    ""
                )
            ).strip()

            if (
                ".pdf" in pdf_href.lower()
                or
                "stock-research" in pdf_href.lower()
            ):
                pdf_hint = True

        if file_cell.find(
            "img",
            alt=re.compile(
                "pdf",
                re.IGNORECASE,
            ),
        ):
            pdf_hint = True

        # ====================================================
        # 4. 类型特有字段
        # ====================================================

        stock_code = None
        stock_name = None
        classification = None

        # ----------------------------------------------------
        # industry：第一列是行业分类
        # ----------------------------------------------------

        if report_type == "industry":

            classification = clean_text(
                cols[
                    extra_index
                ].get_text(
                    " ",
                    strip=True,
                )
            )

        # ----------------------------------------------------
        # company：第一列是股票名称
        # ----------------------------------------------------

        elif report_type == "company":

            stock_cell = cols[
                extra_index
            ]

            stock_name = clean_text(
                stock_cell.get_text(
                    " ",
                    strip=True,
                )
            )

            # 尝试从股票链接提取代码
            stock_link = stock_cell.find(
                "a",
                href=True,
            )

            if stock_link is not None:

                stock_href = str(
                    stock_link.get(
                        "href",
                        ""
                    )
                )

                stock_code = (
                    extract_stock_code(
                        stock_href
                    )
                )

        # ====================================================
        # 5. 构建标准对象
        # ====================================================

        item = ResearchListItem(

            report_type=report_type,

            report_id=report_id,

            title=title,

            securities_company=(
                securities_company
            ),

            published_date=(
                published_date
            ),

            views=views,

            detail_url=detail_url,

            list_url=list_url,

            list_page=page,

            stock_code=stock_code,

            stock_name=stock_name,

            classification=classification,

            pdf_hint=pdf_hint,
        )

        results.append(
            item
        )

        if DEBUG:

            LOGGER.info(
                "[%s/%s] "
                "股票=%s 行业=%s "
                "证券公司=%s 日期=%s "
                "浏览量=%s PDF=%s 标题=%s",
                report_type,
                report_id,
                stock_name,
                classification,
                securities_company,
                published_date,
                views,
                pdf_hint,
                title,
            )

    LOGGER.info(
        "[%s] 列表解析完成：有效报告=%s",
        report_type,
        len(results),
    )

    return results



# ============================================================
# 六、详情页解析
# ============================================================

def extract_source_metadata(
    soup: BeautifulSoup,
) -> dict[str, Any]:
    """
    提取详情页来源、日期和浏览量。

    详情页一般类似：

    신한투자증권 | 2026년8월7일 | 조회수: 66
    """

    source_node = soup.select_one(
        "p.source"
    )

    if source_node is None:
        return {
            "securities_company": "",
            "published_date": None,
            "views": None,
        }

    source_text = clean_text(
        source_node.get_text(
            " ",
            strip=True,
        )
    )

    published_date = normalize_date(
        source_text
    )

    views: int | None = None

    view_patterns = (
        r"(?:조회수|浏览量|views?)\s*[:：]?\s*([\d,]+)",
        r"(?:조회|浏览)\s*[:：]?\s*([\d,]+)",
    )

    for pattern in view_patterns:

        match = re.search(
            pattern,
            source_text,
            flags=re.IGNORECASE,
        )

        if match:
            views = parse_integer(
                match.group(1)
            )
            break

    # 证券公司通常是第一个分隔段。
    parts = [
        clean_text(part)
        for part in re.split(
            r"[|｜]",
            source_text,
        )
        if clean_text(part)
    ]

    securities_company = ""

    for part in parts:

        if normalize_date(part):
            continue

        if re.search(
            r"(?:조회수|浏览量|views?)",
            part,
            flags=re.IGNORECASE,
        ):
            continue

        securities_company = part
        break

    return {
        "securities_company": securities_company,
        "published_date": published_date,
        "views": views,
    }


def extract_detail_title(
    soup: BeautifulSoup,
) -> str:
    """
    提取详情页标题。
    """

    selectors = (
        "th.view_sbj",
        "h3.sub_tlt",
        "div.box_type_m h3",
        "h3",
    )

    for selector in selectors:

        node = soup.select_one(
            selector
        )

        if node is None:
            continue

        title = clean_text(
            node.get_text(
                " ",
                strip=True,
            )
        )

        if title:
            return title

    return ""


def extract_pdf_url(
    soup: BeautifulSoup,
) -> str | None:
    """
    提取详情页 PDF 地址。
    """

    selectors = (
        "th.view_report a[href]",
        "a[href$='.pdf']",
        "a[href*='.pdf?']",
        "a[href*='stock-research']",
    )

    for selector in selectors:

        for anchor in soup.select(
            selector
        ):

            href = anchor.get(
                "href"
            )

            if not href:
                continue

            absolute = absolute_url(
                href
            )

            if not absolute:
                continue

            lowered = absolute.lower()

            if (
                ".pdf" in lowered
                or "stock-research" in lowered
            ):
                return absolute

    return None


def prepare_content_node(
    content_node: Tag,
) -> Tag:
    """
    复制并清理正文节点中不需要的结构。
    """

    content_soup = BeautifulSoup(
        str(content_node),
        "lxml",
    )

    copied_node = content_soup.select_one(
        "td.view_cnt"
    )

    if copied_node is None:
        copied_node = content_soup.body

    if copied_node is None:
        return content_node

    for selector in (
        "script",
        "style",
        "noscript",
        "iframe",
        "form",
        "button",
        "th.view_report",
    ):

        for node in copied_node.select(
            selector
        ):
            node.decompose()

    return copied_node


def extract_content(
    soup: BeautifulSoup,
) -> tuple[str, str]:
    """
    提取正文纯文本和清理后的正文 HTML。
    """

    content_node = soup.select_one(
        "td.view_cnt"
    )

    if content_node is None:
        content_node = soup.select_one(
            "div.view_cnt"
        )

    if content_node is None:
        return "", ""

    cleaned_node = prepare_content_node(
        content_node
    )

    # 将常见换行元素转换为换行符。
    for br in cleaned_node.find_all(
        "br"
    ):
        br.replace_with(
            "\n"
        )

    for paragraph in cleaned_node.find_all(
        [
            "p",
            "div",
            "li",
            "tr",
        ]
    ):
        paragraph.append(
            "\n"
        )

    content_text = clean_text(
        cleaned_node.get_text(
            "\n",
            strip=False,
        )
    )

    content_html = str(
        cleaned_node
    ).strip()

    return (
        content_text,
        content_html,
    )

def find_research_field_value(
    soup: BeautifulSoup,
    labels: tuple[str, ...],
) -> str | None:
    """
    根据韩国字段名寻找详情页中的字段值。

    兼容：

        <th>투자의견</th>
        <td>Buy</td>

    以及：

        <dt>투자의견</dt>
        <dd>Buy</dd>

    等结构。
    """

    normalized_labels = {
        clean_text(label)
        for label in labels
    }

    # ========================================================
    # 1. table:
    #
    # <th>目标价</th>
    # <td>200,000</td>
    # ========================================================

    for label_node in soup.find_all(
        [
            "th",
            "td",
        ]
    ):

        label_text = clean_text(
            label_node.get_text(
                " ",
                strip=True,
            )
        )

        if not label_text:
            continue

        matched = False

        for label in normalized_labels:

            if (
                label_text == label
                or label_text.startswith(
                    label
                )
            ):

                matched = True
                break

        if not matched:
            continue

        # 同一行下一个 td
        sibling = label_node.find_next_sibling(
            "td"
        )

        if sibling is not None:

            value = clean_text(
                sibling.get_text(
                    " ",
                    strip=True,
                )
            )

            if value:
                return value

        # 下一个元素
        sibling = (
            label_node.find_next_sibling()
        )

        if sibling is not None:

            value = clean_text(
                sibling.get_text(
                    " ",
                    strip=True,
                )
            )

            if value:
                return value

    # ========================================================
    # 2. dl:
    #
    # <dt>투자의견</dt>
    # <dd>Buy</dd>
    # ========================================================

    for dt in soup.find_all(
        "dt"
    ):

        label_text = clean_text(
            dt.get_text(
                " ",
                strip=True,
            )
        )

        if not label_text:
            continue

        matched = any(
            (
                label_text == label
                or
                label_text.startswith(
                    label
                )
            )
            for label in normalized_labels
        )

        if not matched:
            continue

        dd = dt.find_next_sibling(
            "dd"
        )

        if dd is not None:

            value = clean_text(
                dd.get_text(
                    " ",
                    strip=True,
                )
            )

            if value:
                return value

    return None

def parse_research_detail(
    report_type: str,
    report_id: str,
    html_text: str,
    *,
    detail_url: str,
    list_item: ResearchListItem | None = None,
) -> ResearchDetail:
    """
    解析 Naver Research 详情页。

    支持：

        market
        invest
        company
        industry
        economy
        debenture

    标准字段：

        report_type
        report_id

        title
        securities_company
        analyst

        published_date
        views

        stock_code
        stock_name
        classification

        investment_opinion
        target_price
        target_price_text

        content

        list_url
        detail_url

        pdf_url

        crawl_time

    设计原则：

    1. 列表页已经能够可靠获得的数据，
       优先使用 list_item。

    2. company 的股票代码、股票名称，
       不再从整个详情页全局搜索，
       防止误抓页面下方“其他股票分析报告”。

    3. company 的目标价、投资意见，
       按 Naver 当前真实 DOM 精确解析：

           em.money
           em.coment

    4. crawl_time 为真正执行详情页解析的 UTC 时间。
    """

    # ========================================================
    # 1. 参数检查
    # ========================================================

    if report_type not in RESEARCH_CATEGORIES:

        raise ValueError(
            "无效报告类型：{}".format(
                report_type
            )
        )

    # ========================================================
    # 2. 解析 HTML
    # ========================================================

    soup = BeautifulSoup(
        html_text,
        "lxml",
    )

    # ========================================================
    # 3. 初始化字段
    # ========================================================

    title = ""

    securities_company = None
    analyst = None

    published_date = None
    views = None

    stock_code = None
    stock_name = None

    classification = None

    investment_opinion = None

    target_price = None
    target_price_text = None

    content = ""

    pdf_url = None

    list_url = None

    # ========================================================
    # 4. 首先使用列表页数据作为可靠基础
    # ========================================================

    if list_item is not None:

        title = (
            list_item.title
            or ""
        )

        securities_company = (
            list_item.securities_company
        )

        published_date = (
            list_item.published_date
        )

        views = (
            list_item.views
        )

        stock_code = (
            list_item.stock_code
        )

        stock_name = (
            list_item.stock_name
        )

        classification = (
            list_item.classification
        )

        list_url = (
            list_item.list_url
        )

    # ========================================================
    # 5. 标题
    # ========================================================
    #
    # 普通报告：
    #
    #     th.view_sbj
    #
    # 中通常包含：
    #
    #     标题
    #     source
    #
    # company 比较特殊：
    #
    #     详情标题区域可能同时出现
    #     股票名称 + 报告标题
    #
    # 所以：
    #
    # company：
    #     优先使用列表页已经解析正确的 title。
    #
    # 其他类型：
    #     尝试从详情页提取纯标题。
    #
    # ========================================================

    title_node = soup.select_one(
        "th.view_sbj"
    )

    if title_node is None:

        title_node = soup.select_one(
            ".view_sbj"
        )

    if (
        report_type != "company"
        and title_node is not None
    ):

        # 复制节点，避免破坏原 soup
        temp_soup = BeautifulSoup(
            str(title_node),
            "lxml",
        )

        temp_title = (
            temp_soup.select_one(
                "th.view_sbj"
            )
            or
            temp_soup.select_one(
                ".view_sbj"
            )
        )

        if temp_title is not None:

            # 去掉证券公司 / 日期 / 浏览量等信息
            for source_node in temp_title.select(
                "p.source, "
                ".source, "
                ".view_report"
            ):

                source_node.decompose()

            parsed_title = clean_text(
                temp_title.get_text(
                    " ",
                    strip=True,
                )
            )

            if parsed_title:

                title = parsed_title

    # --------------------------------------------------------
    # company：
    # 如果极端情况下 list_item 没有 title，
    # 才使用详情页标题作为 fallback。
    # --------------------------------------------------------

    if (
        report_type == "company"
        and not title
        and title_node is not None
    ):

        temp_soup = BeautifulSoup(
            str(title_node),
            "lxml",
        )

        temp_title = (
            temp_soup.select_one(
                "th.view_sbj"
            )
            or
            temp_soup.select_one(
                ".view_sbj"
            )
        )

        if temp_title is not None:

            for source_node in temp_title.select(
                "p.source, "
                ".source, "
                ".view_report"
            ):

                source_node.decompose()

            title = clean_text(
                temp_title.get_text(
                    " ",
                    strip=True,
                )
            )

    # ========================================================
    # 6. source
    #
    # 证券公司 / 日期 / 浏览量
    # ========================================================

    source_node = soup.select_one(
        "p.source"
    )

    if source_node is None:

        source_node = soup.select_one(
            ".source"
        )

    source_text = ""

    if source_node is not None:

        source_text = clean_text(
            source_node.get_text(
                " ",
                strip=True,
            )
        )

    # ========================================================
    # 7. 证券公司
    # ========================================================

    if source_text:

        parts = [

            clean_text(
                part
            )

            for part in re.split(
                r"\s*[|｜]\s*",
                source_text,
            )

            if clean_text(
                part
            )
        ]

        if parts:

            first_part = parts[0]

            if first_part:

                securities_company = (
                    first_part
                )

    # ========================================================
    # 8. 日期
    # ========================================================

    if source_text:

        parsed_source_date = (
            normalize_research_date(
                source_text
            )
        )

        if parsed_source_date:

            published_date = (
                parsed_source_date
            )

    # ========================================================
    # 9. 浏览量
    # ========================================================

    if source_text:

        view_match = re.search(
            r"(?:조회(?:수)?|조회)\s*"
            r"[:：]?\s*"
            r"([\d,]+)",
            source_text,
            re.IGNORECASE,
        )

        if view_match:

            views = parse_integer(
                view_match.group(1)
            )

    # ========================================================
    # 10. 分析师
    # ========================================================
    #
    # 当前你测试的 company 页面没有：
    #
    #     애널리스트
    #
    # 因此允许 analyst=None。
    #
    # 但兼容其他页面可能出现的字段。
    # ========================================================

    analyst_selectors = (

        ".view_info .analyst",

        ".analyst",

        "span.analyst",

        "td.analyst",

        ".researcher",
    )

    for selector in analyst_selectors:

        node = soup.select_one(
            selector
        )

        if node is None:
            continue

        value = clean_text(
            node.get_text(
                " ",
                strip=True,
            )
        )

        if value:

            analyst = value
            break

    # --------------------------------------------------------
    # class selector 没找到，
    # 再尝试韩国文字标签。
    # --------------------------------------------------------

    if not analyst:

        analyst = find_research_field_value(
            soup,
            (
                "애널리스트",
                "연구원",
                "작성자",
                "담당자",
                "담당",
            ),
        )

    # ========================================================
    # 11. COMPANY 专用解析
    # ========================================================

    if report_type == "company":

        # ====================================================
        # 11.1 股票代码 / 股票名称
        # ====================================================
        #
        # 非常重要：
        #
        # 不允许再执行：
        #
        #     soup.find(
        #         "a",
        #         href=...股票代码...
        #     )
        #
        # 因为页面下面还有：
        #
        #     股票分析报告 查看全部
        #
        # 会出现其他公司的股票链接。
        #
        # 所以这里只使用列表页 list_item。
        # ====================================================

        if list_item is not None:

            if list_item.stock_code:

                stock_code = clean_text(
                    list_item.stock_code
                )

            if list_item.stock_name:

                stock_name = clean_text(
                    list_item.stock_name
                )

        # ====================================================
        # 11.2 目标价
        # ====================================================
        #
        # 你当前真实 HTML：
        #
        # 목표가
        # <em class="money">
        #     <strong>200,000</strong>
        # </em>
        #
        # ====================================================

        money_node = soup.select_one(
            ".view_info em.money"
        )

        if money_node is None:

            money_node = soup.select_one(
                "em.money"
            )

        if money_node is not None:

            raw_target_price = clean_text(
                money_node.get_text(
                    " ",
                    strip=True,
                )
            )

            if raw_target_price:

                target_price_text = (
                    raw_target_price
                )

                target_match = re.search(
                    r"[\d,]+",
                    raw_target_price,
                )

                if target_match:

                    target_price = (
                        parse_integer(
                            target_match.group(
                                0
                            )
                        )
                    )

        # ----------------------------------------------------
        # fallback：
        # 如果未来 Naver 改 DOM，
        # 再用文字字段搜索。
        # ----------------------------------------------------

        if not target_price_text:

            fallback_target = (
                find_research_field_value(
                    soup,
                    (
                        "목표가",
                        "목표주가",
                        "목표 가격",
                    ),
                )
            )

            if fallback_target:

                target_price_text = (
                    clean_text(
                        fallback_target
                    )
                )

                target_match = re.search(
                    r"[\d,]+",
                    target_price_text,
                )

                if target_match:

                    target_price = (
                        parse_integer(
                            target_match.group(
                                0
                            )
                        )
                    )

        # ====================================================
        # 11.3 投资意见
        # ====================================================
        #
        # Naver 当前真实 HTML：
        #
        # 투자의견
        # <em class="coment">
        #     Buy
        # </em>
        #
        # 注意：
        #
        # class 名就是：
        #
        #     coment
        #
        # 不是 comment。
        #
        # ====================================================

        opinion_node = soup.select_one(
            ".view_info em.coment"
        )

        if opinion_node is None:

            opinion_node = soup.select_one(
                "em.coment"
            )

        if opinion_node is not None:

            parsed_opinion = clean_text(
                opinion_node.get_text(
                    " ",
                    strip=True,
                )
            )

            if parsed_opinion:

                investment_opinion = (
                    parsed_opinion
                )

        # ----------------------------------------------------
        # fallback
        # ----------------------------------------------------

        if not investment_opinion:

            fallback_opinion = (
                find_research_field_value(
                    soup,
                    (
                        "투자의견",
                        "투자 의견",
                    ),
                )
            )

            if fallback_opinion:

                investment_opinion = (
                    clean_text(
                        fallback_opinion
                    )
                )

    # ========================================================
    # 12. INDUSTRY 专用字段
    # ========================================================

    if report_type == "industry":

        # 首选列表页
        if (
            not classification
        ):

            classification = (
                find_research_field_value(
                    soup,
                    (
                        "업종",
                        "산업",
                        "분류",
                    ),
                )
            )

    # ========================================================
    # 13. 正文
    # ========================================================
    #
    # Naver Research 当前主要正文位置：
    #
    #     td.view_cnt
    #
    # ========================================================

    content_node = soup.select_one(
        "td.view_cnt"
    )

    if content_node is None:

        content_node = soup.select_one(
            ".view_cnt"
        )

    if content_node is not None:

        # ----------------------------------------------------
        # 复制DOM，避免修改原 soup
        # ----------------------------------------------------

        content_soup = BeautifulSoup(
            str(content_node),
            "lxml",
        )

        copied_content = (
            content_soup.select_one(
                "td.view_cnt"
            )
            or
            content_soup.select_one(
                ".view_cnt"
            )
        )

        if copied_content is not None:

            # ------------------------------------------------
            # 去掉 script/style
            # ------------------------------------------------

            for node in copied_content.select(
                "script, style"
            ):

                node.decompose()

            # ------------------------------------------------
            # br -> 换行
            # ------------------------------------------------

            for br in copied_content.find_all(
                "br"
            ):

                br.replace_with(
                    "\n"
                )

            # ------------------------------------------------
            # 块级元素增加换行
            # ------------------------------------------------

            for tag_name in (
                "p",
                "div",
                "li",
                "tr",
            ):

                for node in copied_content.find_all(
                    tag_name
                ):

                    node.append(
                        "\n"
                    )

            raw_content = (
                copied_content.get_text(
                    "\n"
                )
            )

            # ------------------------------------------------
            # 清理正文
            # ------------------------------------------------

            lines = []

            previous_line = None

            for line in (
                raw_content.splitlines()
            ):

                line = clean_text(
                    line
                )

                if not line:
                    continue

                # 避免HTML嵌套造成完全相同的连续行
                if (
                    previous_line is not None
                    and line == previous_line
                ):
                    continue

                lines.append(
                    line
                )

                previous_line = line

            content = "\n\n".join(
                lines
            )

    # ========================================================
    # 14. PDF
    # ========================================================

    pdf_node = soup.select_one(
        "th.view_report a[href]"
    )

    if pdf_node is None:

        pdf_node = soup.select_one(
            ".view_report a[href]"
        )

    # --------------------------------------------------------
    # 某些页面PDF链接直接在正文区域末尾，
    # 所以增加 stock-research 优先 fallback。
    # --------------------------------------------------------

    if pdf_node is None:

        pdf_node = soup.find(
            "a",
            href=re.compile(
                r"stock-research.*\.pdf",
                re.IGNORECASE,
            ),
        )

    # --------------------------------------------------------
    # 最后才搜索任意PDF
    # --------------------------------------------------------

    if pdf_node is None:

        pdf_node = soup.find(
            "a",
            href=re.compile(
                r"\.pdf(?:$|\?)",
                re.IGNORECASE,
            ),
        )

    if pdf_node is not None:

        pdf_href = str(
            pdf_node.get(
                "href",
                ""
            )
        ).strip()

        if pdf_href:

            pdf_url = urljoin(
                detail_url,
                pdf_href,
            )

    # ========================================================
    # 15. 最终字段标准化
    # ========================================================

    title = clean_text(
        title
    )

    if securities_company:

        securities_company = (
            clean_text(
                securities_company
            )
        )

    if analyst:

        analyst = clean_text(
            analyst
        )

    if stock_code:

        stock_code = clean_text(
            stock_code
        )

    if stock_name:

        stock_name = clean_text(
            stock_name
        )

    if classification:

        classification = (
            clean_text(
                classification
            )
        )

    if investment_opinion:

        investment_opinion = (
            clean_text(
                investment_opinion
            )
        )

    if target_price_text:

        target_price_text = (
            clean_text(
                target_price_text
            )
        )

    # ========================================================
    # 16. crawl_time
    # ========================================================

    crawl_time = get_crawl_time()

    # ========================================================
    # 17. 返回标准 ResearchDetail
    # ========================================================

    return ResearchDetail(

        report_type=report_type,

        report_id=str(
            report_id
        ),

        title=title,

        securities_company=(
            securities_company
        ),

        analyst=analyst,

        published_date=(
            published_date
        ),

        views=views,

        stock_code=(
            stock_code
        ),

        stock_name=(
            stock_name
        ),

        classification=(
            classification
        ),

        investment_opinion=(
            investment_opinion
        ),

        target_price=(
            target_price
        ),

        target_price_text=(
            target_price_text
        ),

        content=content,

        list_url=(
            list_url
        ),

        detail_url=(
            detail_url
        ),

        pdf_url=(
            pdf_url
        ),

        crawl_time=(
            crawl_time
        ),
    )

# ============================================================
# 七、JSON保存
# ============================================================

def is_valid_json_file(
    path: Path,
) -> bool:
    """
    检查JSON文件是否存在且可以正常解析。
    """

    if not path.is_file():
        return False

    if path.stat().st_size <= 2:
        return False

    try:
        with path.open(
            "r",
            encoding="utf-8",
        ) as file:
            value = json.load(
                file
            )

        return isinstance(
            value,
            dict,
        )

    except (
        OSError,
        UnicodeDecodeError,
        json.JSONDecodeError,
    ):
        return False


def get_json_path(
    detail: ResearchDetail,
) -> Path:
    """
    获取报告 JSON 文件路径。
    """

    year, month, day = date_parts(
        detail.published_date
    )

    directory = get_report_json_directory(
        detail.report_type,
        year,
        month,
        day,
    )

    directory.mkdir(
        parents=True,
        exist_ok=True,
    )

    return directory / (
        "{}.json".format(
            safe_filename(
                detail.report_id,
                max_length=80,
            )
        )
    )


def save_research_json(
    detail: ResearchDetail,
) -> tuple[Path, bool]:
    """
    原子保存研究报告 JSON。

    返回：
        (文件路径, 是否本次新写入)
    """

    json_path = get_json_path(
        detail
    )

    if (
        SKIP_EXISTING_JSON
        and is_valid_json_file(
            json_path
        )
    ):
        return (
            json_path,
            False,
        )

    payload = asdict(
        detail
    )

    payload["json_path"] = str(
        json_path
    )

    payload["saved_at"] = utc_now_iso()

    temp_path = TEMP_ROOT / (
        "{}.{}.{}.tmp".format(
            detail.report_type,
            detail.report_id,
            os.getpid(),
        )
    )

    TEMP_ROOT.mkdir(
        parents=True,
        exist_ok=True,
    )

    try:

        with temp_path.open(
            "w",
            encoding="utf-8",
        ) as file:

            json.dump(
                payload,
                file,
                ensure_ascii=JSON_ENSURE_ASCII,
                indent=JSON_INDENT,
            )

            file.flush()
            os.fsync(
                file.fileno()
            )

        os.replace(
            temp_path,
            json_path,
        )

    finally:

        if temp_path.exists():

            try:
                temp_path.unlink()

            except OSError:
                pass

    return (
        json_path,
        True,
    )


# ============================================================
# 八、PDF下载
# ============================================================

def get_pdf_path(
    detail: ResearchDetail,
) -> Path:
    """
    获取PDF保存路径。
    """

    year, month, day = date_parts(
        detail.published_date
    )

    directory = get_report_pdf_directory(
        detail.report_type,
        year,
        month,
        day,
    )

    directory.mkdir(
        parents=True,
        exist_ok=True,
    )

    return directory / (
        "{}.pdf".format(
            safe_filename(
                detail.report_id,
                max_length=80,
            )
        )
    )


def is_valid_pdf_file(
    path: Path,
) -> bool:
    """
    检查PDF文件头。
    """

    if not path.is_file():
        return False

    if path.stat().st_size < 5:
        return False

    try:
        with path.open(
            "rb"
        ) as file:
            header = file.read(
                len(PDF_MAGIC_HEADER)
            )

        return header == PDF_MAGIC_HEADER

    except OSError:
        return False


def download_research_pdf(
    session: Session,
    detail: ResearchDetail,
) -> tuple[Path | None, bool]:
    """
    下载研究报告PDF。

    返回：
        (PDF路径, 是否本次新下载)
    """

    if not detail.pdf_url:
        return (
            None,
            False,
        )

    pdf_path = get_pdf_path(
        detail
    )

    if (
        SKIP_EXISTING_PDF
        and is_valid_pdf_file(
            pdf_path
        )
    ):
        return (
            pdf_path,
            False,
        )

    temp_path = TEMP_ROOT / (
        "{}.{}.{}.pdf.part".format(
            detail.report_type,
            detail.report_id,
            os.getpid(),
        )
    )

    TEMP_ROOT.mkdir(
        parents=True,
        exist_ok=True,
    )

    last_error: Exception | None = None

    with _PDF_DOWNLOAD_SEMAPHORE:

        for attempt in range(
            1,
            _PDF_DOWNLOAD_RETRIES + 1,
        ):

            response: Response | None = None

            try:

                if temp_path.exists():

                    try:
                        temp_path.unlink()

                    except OSError:
                        pass

                response = session.get(
                    detail.pdf_url,
                    headers={
                        "Referer": detail.detail_url,
                        "Connection": "close",
                    },
                    timeout=PDF_TIMEOUT_SECONDS,
                    stream=True,
                )

                response.raise_for_status()

                content_length = parse_integer(
                    response.headers.get(
                        "Content-Length"
                    )
                )

                if (
                    content_length is not None
                    and content_length >
                    MAX_PDF_SIZE_BYTES
                ):
                    raise ValueError(
                        "PDF文件过大：{} bytes，超过限制：{} bytes".format(
                            content_length,
                            MAX_PDF_SIZE_BYTES,
                        )
                    )

                downloaded_size = 0
                first_chunk = True

                with temp_path.open(
                    "wb"
                ) as file:

                    for chunk in response.iter_content(
                        chunk_size=PDF_CHUNK_SIZE_BYTES
                    ):

                        if not chunk:
                            continue

                        if first_chunk:

                            if not chunk.startswith(
                                PDF_MAGIC_HEADER
                            ):
                                raise ValueError(
                                    "下载内容不是有效PDF，URL：{}".format(
                                        detail.pdf_url
                                    )
                                )

                            first_chunk = False

                        downloaded_size += len(
                            chunk
                        )

                        if (
                            downloaded_size >
                            MAX_PDF_SIZE_BYTES
                        ):
                            raise ValueError(
                                "PDF下载大小超过限制：{} bytes".format(
                                    MAX_PDF_SIZE_BYTES
                                )
                            )

                        file.write(
                            chunk
                        )

                    file.flush()
                    os.fsync(
                        file.fileno()
                    )

                if first_chunk:
                    raise ValueError(
                        "PDF响应内容为空"
                    )

                if (
                    content_length is not None
                    and downloaded_size != content_length
                ):
                    raise IOError(
                        "PDF下载不完整：downloaded={} expected={}".format(
                            downloaded_size,
                            content_length,
                        )
                    )

                os.replace(
                    temp_path,
                    pdf_path,
                )

                return (
                    pdf_path,
                    True,
                )

            except Exception as exc:

                last_error = exc

                LOGGER.warning(
                    "PDF下载第%s/%s次失败 [%s/%s]：%s",
                    attempt,
                    _PDF_DOWNLOAD_RETRIES,
                    detail.report_type,
                    detail.report_id,
                    exc,
                )

                if response is not None:
                    response.close()

                if temp_path.exists():

                    try:
                        temp_path.unlink()

                    except OSError:
                        pass

                if attempt < _PDF_DOWNLOAD_RETRIES:

                    random_sleep(
                        RETRY_BACKOFF_SECONDS * attempt,
                        RETRY_BACKOFF_SECONDS * (attempt + 1),
                    )

            finally:

                if response is not None:
                    response.close()

    if last_error is not None:
        raise last_error

    raise RuntimeError(
        "PDF下载失败，但没有捕获到具体异常"
    )


# ============================================================
# 九、失败HTML保存
# ============================================================

def cleanup_failed_html_files() -> None:
    """
    限制失败HTML文件数量。
    """

    if not FAILED_ROOT.is_dir():
        return

    files = sorted(
        FAILED_ROOT.glob(
            "*.html"
        ),
        key=lambda path: path.stat().st_mtime,
        reverse=True,
    )

    for path in files[
        MAX_FAILED_HTML_FILES:
    ]:

        try:
            path.unlink()

        except OSError:
            pass


def save_failed_html(
    *,
    report_type: str,
    stage: str,
    html_text: str,
    report_id: str | None = None,
    page: int | None = None,
) -> Path | None:
    """
    保存解析失败的HTML。
    """

    if not SAVE_FAILED_HTML:
        return None

    FAILED_ROOT.mkdir(
        parents=True,
        exist_ok=True,
    )

    timestamp = datetime.now().strftime(
        "%Y%m%dT%H%M%S%f"
    )

    identifier = (
        report_id
        or "page-{}".format(
            page if page is not None else "unknown"
        )
    )

    filename = "{}-{}-{}-{}.html".format(
        safe_filename(report_type),
        safe_filename(stage),
        safe_filename(identifier),
        timestamp,
    )

    path = FAILED_ROOT / filename

    path.write_text(
        html_text,
        encoding="utf-8",
    )

    cleanup_failed_html_files()

    return path


# ============================================================
# 十、单份报告处理
# ============================================================

def process_research_item(
    session: Session,
    item: ResearchListItem,
    *,
    force: bool = False,
    download_pdf: bool = DOWNLOAD_PDF,
) -> dict[str, Any]:
    """
    抓取并保存一份研究报告。
    """

    result: dict[str, Any] = {
        "report_type": item.report_type,
        "report_id": item.report_id,
        "title": item.title,

        "status": "pending",

        "json_path": None,
        "pdf_path": None,

        "json_created": False,
        "pdf_created": False,
    }

    # ========================================================
    # 1. 先把列表页发现的数据写入缓存
    # ========================================================

    upsert_discovered_report(
        item.report_type,
        item.report_id,

        title=item.title,

        securities_company=(
            item.securities_company
        ),

        stock_code=item.stock_code,
        stock_name=item.stock_name,

        published_date=(
            item.published_date
        ),

        views=item.views,

        list_url=item.list_url,
        detail_url=item.detail_url,
    )

    # ========================================================
    # 2. 已存在判断
    # ========================================================

    if (
        not force
        and report_exists(
            item.report_type,
            item.report_id,
            require_content_saved=True,
        )
    ):

        record = get_report_record(
            item.report_type,
            item.report_id,
        )

        pdf_available = bool(
            record
            and record.get(
                "pdf_available"
            )
        )

        pdf_saved = bool(
            record
            and record.get(
                "pdf_saved"
            )
        )

        # 没有PDF，或者PDF已保存完整：
        # 直接跳过
        if (
            not download_pdf
            or not pdf_available
            or pdf_saved
        ):

            result["status"] = "existing"

            return result

        LOGGER.info(
            "[%s/%s] 正文已存在，但PDF缺失，执行补下载",
            item.report_type,
            item.report_id,
        )

    # ========================================================
    # 3. 请求详情页
    # ========================================================

    detail_html = ""

    try:

        detail_html = request_html(
            session,
            item.detail_url,
            referer=item.list_url,
        )

        # if item.report_type=="company":

        #     from pathlib import Path

        #     debug_file=Path(
        #         f"debug_company_{item.report_id}.html"
        #     )

        #     debug_file.write_text(
        #         detail_html,
        #         encoding="utf-8"
        #     )

        #     print(
        #         "保存调试HTML:",
        #         debug_file
        #     )

    except Exception as exc:

        mark_report_failed(
            item.report_type,
            item.report_id,

            error=exc,
            stage="detail_request",

            url=item.detail_url,
            page=item.list_page,
        )

        result["status"] = "failed"

        raise

    # ========================================================
    # 4. 解析详情页
    # ========================================================

    try:

        detail = parse_research_detail(
            item.report_type,
            item.report_id,
            detail_html,

            detail_url=item.detail_url,
            list_item=item,
        )

    except Exception as exc:

        save_failed_html(
            report_type=item.report_type,
            stage="detail_parse",

            html_text=detail_html,

            report_id=item.report_id,
            page=item.list_page,
        )

        mark_report_failed(
            item.report_type,
            item.report_id,

            error=exc,
            stage="detail_parse",

            url=item.detail_url,
            page=item.list_page,
        )

        result["status"] = "failed"

        raise

    # ========================================================
    # 5. 第一次保存JSON
    # ========================================================

    try:

        json_path, json_created = (
            save_research_json(
                detail
            )
        )

        result[
            "json_path"
        ] = str(
            json_path
        )

        result[
            "json_created"
        ] = (
            json_created
        )

    except Exception as exc:

        mark_report_failed(
            item.report_type,
            item.report_id,

            error=exc,
            stage="json_save",

            url=item.detail_url,
            page=item.list_page,
        )

        result["status"] = "failed"

        raise

    # ========================================================
    # 6. PDF处理
    # ========================================================

    detail.pdf_path = None

    if detail.pdf_url:

        if download_pdf:

            try:

                pdf_path, pdf_created = (
                    download_research_pdf(
                        session,
                        detail,
                    )
                )

                if pdf_path is not None:

                    detail.pdf_path = str(
                        pdf_path
                    )

                    result[
                        "pdf_path"
                    ] = str(
                        pdf_path
                    )

                    result[
                        "pdf_created"
                    ] = (
                        pdf_created
                    )

                    mark_pdf_saved(
                        item.report_type,
                        item.report_id,

                        pdf_path=pdf_path,
                        pdf_url=detail.pdf_url,
                    )

            except Exception as exc:

                LOGGER.exception(
                    "PDF下载失败 [%s/%s] %s",
                    item.report_type,
                    item.report_id,
                    item.title,
                )

                mark_report_failed(
                    item.report_type,
                    item.report_id,

                    error=exc,
                    stage="pdf_download",

                    url=detail.pdf_url,
                    page=item.list_page,
                )

        else:

            LOGGER.info(
                "检测到PDF但当前未启用下载：%s",
                detail.pdf_url,
            )

    else:

        mark_pdf_unavailable(
            item.report_type,
            item.report_id,
        )

    # ========================================================
    # 7. PDF下载成功后重新保存JSON
    # ========================================================

    if detail.pdf_path:

        try:

            json_path, _ = (
                save_research_json_force(
                    detail
                )
            )

            result[
                "json_path"
            ] = str(
                json_path
            )

        except Exception:

            LOGGER.exception(
                "更新JSON中的PDF路径失败 [%s/%s]",
                item.report_type,
                item.report_id,
            )

    # ========================================================
    # 8. 更新缓存：正文保存成功
    #
    # 注意：
    # 这里不再读取：
    #
    #     detail.published_at
    #
    # 因为新版ResearchDetail已经改成：
    #
    #     published_date
    #     crawl_time
    #
    # ========================================================

    mark_content_saved(
        item.report_type,
        item.report_id,

        json_path=result[
            "json_path"
        ],

        title=detail.title,

        securities_company=(
            detail.securities_company
        ),

        stock_code=(
            detail.stock_code
        ),

        stock_name=(
            detail.stock_name
        ),

        published_date=(
            detail.published_date
        ),

        views=detail.views,

        detail_url=(
            detail.detail_url
        ),

        pdf_url=(
            detail.pdf_url
        ),

        pdf_available=bool(
            detail.pdf_url
        ),

        schema_version=(
            getattr(
                detail,
                "schema_version",
                RESEARCH_SCHEMA_VERSION,
            )
        ),
    )

    # ========================================================
    # 9. 成功
    # ========================================================

    result[
        "status"
    ] = "saved"

    return result


def process_research_item_with_thread_session(
    item: ResearchListItem,
    *,
    force: bool = False,
    download_pdf: bool = DOWNLOAD_PDF,
    pool_size: int = 1,
) -> dict[str, Any]:
    """
    使用当前线程专用 Session 处理一份研究报告。
    """

    session = get_thread_session(
        pool_size=pool_size,
    )

    try:

        return process_research_item(
            session,
            item,

            force=force,
            download_pdf=download_pdf,
        )

    finally:

        random_sleep(
            REQUEST_SLEEP_MIN_SECONDS,
            REQUEST_SLEEP_MAX_SECONDS,
        )


def process_research_items(
    session: Session,
    items: list[ResearchListItem],
    *,
    force: bool = False,
    download_pdf: bool = DOWNLOAD_PDF,
    detail_workers: int = DEFAULT_DETAIL_WORKERS,
) -> list[tuple[ResearchListItem, dict[str, Any] | None, Exception | None]]:
    """
    处理当前列表页中的报告。

    detail_workers=1 时保持原来的串行行为；
    大于1时并发请求详情页并下载PDF。
    """

    safe_workers = max(
        1,
        detail_workers,
    )

    if safe_workers == 1 or len(items) <= 1:

        serial_results = []

        for item in items:

            try:

                result = process_research_item(
                    session,
                    item,

                    force=force,
                    download_pdf=download_pdf,
                )

                serial_results.append(
                    (
                        item,
                        result,
                        None,
                    )
                )

            except Exception as exc:

                serial_results.append(
                    (
                        item,
                        None,
                        exc,
                    )
                )

            random_sleep(
                REQUEST_SLEEP_MIN_SECONDS,
                REQUEST_SLEEP_MAX_SECONDS,
            )

        return serial_results

    max_workers = min(
        safe_workers,
        len(items),
    )

    LOGGER.info(
        "并发处理当前页报告：items=%s workers=%s",
        len(items),
        max_workers,
    )

    concurrent_results = []

    with ThreadPoolExecutor(
        max_workers=max_workers,
        thread_name_prefix="naver-detail",
    ) as executor:

        futures = {
            executor.submit(
                process_research_item_with_thread_session,
                item,

                force=force,
                download_pdf=download_pdf,
                pool_size=1,
            ): item
            for item in items
        }

        for future in as_completed(
            futures
        ):

            item = futures[
                future
            ]

            try:

                result = future.result()

                concurrent_results.append(
                    (
                        item,
                        result,
                        None,
                    )
                )

            except Exception as exc:

                concurrent_results.append(
                    (
                        item,
                        None,
                        exc,
                    )
                )

    return concurrent_results

def save_research_json_force(
    detail: ResearchDetail,
) -> tuple[Path, bool]:
    """
    强制覆盖保存JSON。

    用于PDF下载成功后更新 pdf_path。
    """

    json_path = get_json_path(
        detail
    )

    payload = asdict(
        detail
    )

    payload["json_path"] = str(
        json_path
    )

    payload["saved_at"] = utc_now_iso()

    temp_path = TEMP_ROOT / (
        "{}.{}.{}.force.tmp".format(
            detail.report_type,
            detail.report_id,
            os.getpid(),
        )
    )

    try:

        with temp_path.open(
            "w",
            encoding="utf-8",
        ) as file:

            json.dump(
                payload,
                file,
                ensure_ascii=JSON_ENSURE_ASCII,
                indent=JSON_INDENT,
            )

            file.flush()
            os.fsync(
                file.fileno()
            )

        os.replace(
            temp_path,
            json_path,
        )

    finally:

        if temp_path.exists():

            try:
                temp_path.unlink()

            except OSError:
                pass

    return (
        json_path,
        True,
    )


# ============================================================
# 十一、单类报告爬取
# ============================================================

def crawl_research_category(
    report_type: str,
    *,
    start_page: int = 1,
    max_pages: int | None = None,
    mode: str = "incremental",
    force: bool = False,
    download_pdf: bool = DOWNLOAD_PDF,
    detail_workers: int = DEFAULT_DETAIL_WORKERS,
    list_page_batch_size: int = 1,
    session: Session | None = None,
) -> dict[str, Any]:
    """
    爬取一种 Naver Research 研究报告。

    参数
    ----------
    report_type:
        market
        invest
        company
        industry
        economy
        debenture

    start_page:
        从第几页开始。

    max_pages:
        本次最多成功扫描多少个列表页。

        例如：
            start_page=1
            max_pages=3

        实际扫描：
            page=1
            page=2
            page=3

        如果为 None：
            不限制页数，
            由空页或增量停止条件决定何时结束。

    mode:
        incremental:
            增量模式。
            连续若干页全部已经存在后自动停止。

        full:
            全量模式。
            不因“全部已存在”而提前停止，
            一直爬到空页或 max_pages。

    force:
        True 时重新抓取已经存在的报告。

    download_pdf:
        是否下载 PDF。

    detail_workers:
        详情页和PDF下载并发 worker 数。
    """

    # ========================================================
    # 1. 参数检查
    # ========================================================

    if report_type not in RESEARCH_CATEGORIES:
        raise ValueError(
            "无效报告类型：{}".format(
                report_type
            )
        )

    if start_page < 1:
        raise ValueError(
            "start_page 必须大于或等于1"
        )

    if (
        max_pages is not None
        and max_pages < 1
    ):
        raise ValueError(
            "max_pages 必须大于或等于1，"
            "或者设置为 None"
        )

    if mode not in (
        "incremental",
        "full",
    ):
        raise ValueError(
            "mode 只能是 incremental 或 full"
        )

    if detail_workers < 1:
        raise ValueError(
            "detail_workers 必须大于或等于1"
        )

    if list_page_batch_size < 1:
        raise ValueError(
            "list_page_batch_size 必须大于或等于1"
        )

    # ========================================================
    # 2. Session
    # ========================================================

    own_session = (
        session is None
    )

    if session is None:
        session = create_session()

    # ========================================================
    # 3. 统计信息
    # ========================================================

    statistics: dict[str, Any] = {

        "report_type":
            report_type,

        "pages":
            0,

        "discovered":
            0,

        "saved":
            0,

        "existing":
            0,

        "failed":
            0,

        "pdf_saved":
            0,
    }

    # 连续空页数量
    consecutive_empty_pages = 0

    # 连续全部已存在页面数量
    consecutive_existing_pages = 0

    # 当前页面
    page = start_page

    # 防御性保护：
    # 理论上不会重复，但防止未来逻辑修改造成死循环。
    visited_pages: set[int] = set()

    # 防止超过真实末页后，Naver 持续返回同一页内容。
    seen_page_signatures: dict[tuple[str, ...], int] = {}

    try:

        # ====================================================
        # 4. 分页主循环
        # ====================================================

        while True:

            # ------------------------------------------------
            # max_pages 限制
            #
            # statistics["pages"] 表示已经成功解析的页面数。
            # ------------------------------------------------

            if (
                max_pages is not None
                and statistics["pages"] >= max_pages
            ):

                LOGGER.info(
                    "[%s] 已达到本次最大扫描页数 %s，停止",
                    report_type,
                    max_pages,
                )

                break

            # ------------------------------------------------
            # 防止重复页
            # ------------------------------------------------

            if page in visited_pages:

                LOGGER.warning(
                    "[%s] 检测到重复页面 page=%s，停止",
                    report_type,
                    page,
                )

                break

            visited_pages.add(
                page
            )

            # ------------------------------------------------
            # 构造当前列表页 URL
            # ------------------------------------------------

            list_url = get_research_list_url(
                report_type,
                page,
            )

            LOGGER.info(
                "[%s] 开始列表页 %s：%s",
                report_type,
                page,
                list_url,
            )

            list_html = ""

            # =================================================
            # 5. 请求列表页
            # =================================================

            try:

                list_html = request_html(
                    session,
                    list_url,
                )

            except KeyboardInterrupt:
                raise

            except Exception as exc:

                LOGGER.exception(
                    "[%s] 第%s页请求失败",
                    report_type,
                    page,
                )

                record_page_failure(
                    report_type,

                    page=page,
                    url=list_url,

                    stage="list_request",
                    error=exc,
                )

                statistics[
                    "failed"
                ] += 1

                update_page_progress(
                    report_type,

                    page=page,
                    success=False,

                    run_mode=mode,
                )

                # 请求失败不阻塞整个任务，
                # 继续尝试下一页。
                page += 1

                random_sleep(
                    PAGE_SLEEP_MIN_SECONDS,
                    PAGE_SLEEP_MAX_SECONDS,
                )

                continue

            # =================================================
            # 6. 解析列表页
            # =================================================

            try:

                items = parse_research_list(
                    report_type,
                    list_html,

                    list_url=list_url,
                    page=page,
                )

            except KeyboardInterrupt:
                raise

            except Exception as exc:

                LOGGER.exception(
                    "[%s] 第%s页解析失败",
                    report_type,
                    page,
                )

                save_failed_html(
                    report_type=report_type,

                    stage="list_parse",

                    html_text=list_html,

                    page=page,
                )

                record_page_failure(
                    report_type,

                    page=page,
                    url=list_url,

                    stage="list_parse",
                    error=exc,
                )

                statistics[
                    "failed"
                ] += 1

                update_page_progress(
                    report_type,

                    page=page,
                    success=False,

                    run_mode=mode,
                )

                page += 1

                random_sleep(
                    PAGE_SLEEP_MIN_SECONDS,
                    PAGE_SLEEP_MAX_SECONDS,
                )

                continue

            # =================================================
            # 7.1. 重复内容页处理
            #
            # Naver 在请求超过末页的 page 时，可能不是返回空页，
            # 而是继续返回最后一页。此时 page 数字不同，但报告 ID
            # 列表完全相同；如果不停止，全量模式会一直重复扫描。
            # =================================================

            page_signature = build_research_list_signature(
                items
            )

            if page_signature:

                first_seen_page = seen_page_signatures.get(
                    page_signature
                )

                if first_seen_page is not None:

                    LOGGER.warning(
                        "[%s] 检测到重复列表内容：page=%s 与 page=%s "
                        "report_ids=%s；判断已到达真实末页，停止",
                        report_type,
                        page,
                        first_seen_page,
                        ",".join(
                            page_signature
                        ),
                    )

                    break

                seen_page_signatures[
                    page_signature
                ] = page

            # =================================================
            # 7. 当前页解析成功
            # =================================================

            statistics[
                "pages"
            ] += 1

            statistics[
                "discovered"
            ] += len(
                items
            )

            LOGGER.info(
                "[%s] 第%s页发现报告%s份",
                report_type,
                page,
                len(items),
            )

            # =================================================
            # 8. 空页处理
            # =================================================

            if not items:

                consecutive_empty_pages += 1

                consecutive_existing_pages = 0

                update_page_progress(
                    report_type,

                    page=page,
                    success=True,

                    empty_page=True,
                    all_existing=False,

                    run_mode=mode,
                )

                LOGGER.info(
                    "[%s] 第%s页为空；"
                    "连续空页=%s/%s",
                    report_type,
                    page,
                    consecutive_empty_pages,
                    MAX_CONSECUTIVE_EMPTY_PAGES,
                )

                if (
                    consecutive_empty_pages
                    >=
                    MAX_CONSECUTIVE_EMPTY_PAGES
                ):

                    LOGGER.info(
                        "[%s] 连续%s个空页，"
                        "判断已经到达列表末尾，停止",
                        report_type,
                        consecutive_empty_pages,
                    )

                    break

                # 继续下一页
                page += 1

                random_sleep(
                    PAGE_SLEEP_MIN_SECONDS,
                    PAGE_SLEEP_MAX_SECONDS,
                )

                continue

            # 当前页有报告
            consecutive_empty_pages = 0

            batch_items = list(
                items
            )

            batch_pages = [
                page
            ]

            page_item_counts: dict[int, int] = {
                page: len(
                    items
                )
            }

            stop_after_batch = False

            while (
                list_page_batch_size > 1
                and
                len(batch_pages) < list_page_batch_size
            ):

                if (
                    max_pages is not None
                    and statistics["pages"] >= max_pages
                ):
                    break

                extra_page = page + 1

                if extra_page in visited_pages:

                    LOGGER.warning(
                        "[%s] 检测到重复页面 page=%s，停止",
                        report_type,
                        extra_page,
                    )

                    stop_after_batch = True

                    break

                visited_pages.add(
                    extra_page
                )

                extra_list_url = get_research_list_url(
                    report_type,
                    extra_page,
                )

                LOGGER.info(
                    "[%s] 批量预取列表页 %s：%s",
                    report_type,
                    extra_page,
                    extra_list_url,
                )

                try:

                    extra_list_html = request_html(
                        session,
                        extra_list_url,
                    )

                except KeyboardInterrupt:
                    raise

                except Exception as exc:

                    LOGGER.exception(
                        "[%s] 第%s页请求失败",
                        report_type,
                        extra_page,
                    )

                    record_page_failure(
                        report_type,

                        page=extra_page,
                        url=extra_list_url,

                        stage="list_request",
                        error=exc,
                    )

                    statistics[
                        "failed"
                    ] += 1

                    update_page_progress(
                        report_type,

                        page=extra_page,
                        success=False,

                        run_mode=mode,
                    )

                    page = extra_page

                    random_sleep(
                        PAGE_SLEEP_MIN_SECONDS,
                        PAGE_SLEEP_MAX_SECONDS,
                    )

                    continue

                try:

                    extra_items = parse_research_list(
                        report_type,
                        extra_list_html,

                        list_url=extra_list_url,
                        page=extra_page,
                    )

                except KeyboardInterrupt:
                    raise

                except Exception as exc:

                    LOGGER.exception(
                        "[%s] 第%s页解析失败",
                        report_type,
                        extra_page,
                    )

                    save_failed_html(
                        report_type=report_type,

                        stage="list_parse",

                        html_text=extra_list_html,

                        page=extra_page,
                    )

                    record_page_failure(
                        report_type,

                        page=extra_page,
                        url=extra_list_url,

                        stage="list_parse",
                        error=exc,
                    )

                    statistics[
                        "failed"
                    ] += 1

                    update_page_progress(
                        report_type,

                        page=extra_page,
                        success=False,

                        run_mode=mode,
                    )

                    page = extra_page

                    random_sleep(
                        PAGE_SLEEP_MIN_SECONDS,
                        PAGE_SLEEP_MAX_SECONDS,
                    )

                    continue

                extra_page_signature = build_research_list_signature(
                    extra_items
                )

                if extra_page_signature:

                    first_seen_page = seen_page_signatures.get(
                        extra_page_signature
                    )

                    if first_seen_page is not None:

                        LOGGER.warning(
                            "[%s] 检测到重复列表内容：page=%s 与 page=%s "
                            "report_ids=%s；判断已到达真实末页，停止",
                            report_type,
                            extra_page,
                            first_seen_page,
                            ",".join(
                                extra_page_signature
                            ),
                        )

                        stop_after_batch = True

                        break

                    seen_page_signatures[
                        extra_page_signature
                    ] = extra_page

                statistics[
                    "pages"
                ] += 1

                statistics[
                    "discovered"
                ] += len(
                    extra_items
                )

                LOGGER.info(
                    "[%s] 第%s页发现报告%s份",
                    report_type,
                    extra_page,
                    len(extra_items),
                )

                if not extra_items:

                    consecutive_empty_pages += 1

                    consecutive_existing_pages = 0

                    update_page_progress(
                        report_type,

                        page=extra_page,
                        success=True,

                        empty_page=True,
                        all_existing=False,

                        run_mode=mode,
                    )

                    LOGGER.info(
                        "[%s] 第%s页为空；连续空页=%s/%s",
                        report_type,
                        extra_page,
                        consecutive_empty_pages,
                        MAX_CONSECUTIVE_EMPTY_PAGES,
                    )

                    page = extra_page

                    if (
                        consecutive_empty_pages
                        >=
                        MAX_CONSECUTIVE_EMPTY_PAGES
                    ):

                        stop_after_batch = True

                        break

                    continue

                consecutive_empty_pages = 0

                batch_items.extend(
                    extra_items
                )

                batch_pages.append(
                    extra_page
                )

                page_item_counts[
                    extra_page
                ] = len(
                    extra_items
                )

                page = extra_page

                random_sleep(
                    PAGE_SLEEP_MIN_SECONDS,
                    PAGE_SLEEP_MAX_SECONDS,
                )

            if len(batch_pages) > 1:

                LOGGER.info(
                    "[%s] 跨页合批处理：pages=%s items=%s workers=%s",
                    report_type,
                    ",".join(
                        str(
                            batch_page
                        )
                        for batch_page in batch_pages
                    ),
                    len(
                        batch_items
                    ),
                    detail_workers,
                )

            # =================================================
            # 9. 处理当前页所有报告
            # =================================================

            page_existing_counts: dict[int, int] = {
                batch_page: 0
                for batch_page in batch_pages
            }

            page_last_report_ids: dict[int, str | None] = {
                batch_page: None
                for batch_page in batch_pages
            }

            item_results = process_research_items(
                session,
                batch_items,

                force=force,
                download_pdf=download_pdf,
                detail_workers=detail_workers,
            )

            for item, result, error in item_results:

                page_last_report_ids[
                    item.list_page
                ] = item.report_id

                if error is not None:

                    statistics[
                        "failed"
                    ] += 1

                    LOGGER.error(
                        "[%s/%s] 处理失败：%s；%s",
                        report_type,
                        item.report_id,
                        item.title,
                        error,
                    )

                    if DEBUG:
                        traceback.print_exception(
                            type(error),
                            error,
                            error.__traceback__,
                        )

                    continue

                if result is None:
                    continue

                status = result[
                    "status"
                ]

                # ---------------------------------------------
                # 已存在
                # ---------------------------------------------

                if status == "existing":

                    statistics[
                        "existing"
                    ] += 1

                    page_existing_counts[
                        item.list_page
                    ] = (
                        page_existing_counts.get(
                            item.list_page,
                            0,
                        )
                        + 1
                    )

                    LOGGER.info(
                        "[%s/%s] 已存在，跳过：%s",
                        report_type,
                        item.report_id,
                        item.title,
                    )

                # ---------------------------------------------
                # 新保存
                # ---------------------------------------------

                elif status == "saved":

                    statistics[
                        "saved"
                    ] += 1

                    if result.get(
                        "pdf_created",
                        False,
                    ):

                        statistics[
                            "pdf_saved"
                        ] += 1

                    LOGGER.info(
                        "[%s/%s] 保存成功：%s",
                        report_type,
                        item.report_id,
                        item.title,
                    )

                # ---------------------------------------------
                # 未知状态
                # ---------------------------------------------

                else:

                    LOGGER.warning(
                        "[%s/%s] 未知处理状态：%s",
                        report_type,
                        item.report_id,
                        status,
                    )

            # =================================================
            # 10. 当前页是否全部已经存在
            # =================================================

            batch_all_existing = True

            for batch_page in batch_pages:

                all_existing = (
                    page_item_counts.get(
                        batch_page,
                        0,
                    ) > 0
                    and
                    page_existing_counts.get(
                        batch_page,
                        0,
                    )
                    ==
                    page_item_counts.get(
                        batch_page,
                        0,
                    )
                )

                if all_existing:

                    consecutive_existing_pages += 1

                else:

                    consecutive_existing_pages = 0
                    batch_all_existing = False

                update_page_progress(
                    report_type,

                    page=batch_page,
                    success=True,

                    empty_page=False,

                    all_existing=(
                        all_existing
                    ),

                    last_report_id=(
                        page_last_report_ids.get(
                            batch_page
                        )
                    ),

                    run_mode=mode,
                )

            all_existing = batch_all_existing

            # =================================================
            # 11. 增量模式停止条件
            # =================================================

            if (
                mode == "incremental"
                and
                consecutive_existing_pages
                >=
                INCREMENTAL_STOP_EXISTING_PAGES
            ):

                LOGGER.info(
                    "[%s] 连续%s页全部已存在，"
                    "增量模式停止",
                    report_type,
                    consecutive_existing_pages,
                )

                break

            if stop_after_batch:

                LOGGER.info(
                    "[%s] 跨页批次触发停止条件，当前批次处理完成后停止",
                    report_type,
                )

                break

            # =================================================
            # 12. 翻到下一页
            # =================================================

            next_page = (
                page + 1
            )

            LOGGER.info(
                "[%s] 第%s页处理完成，"
                "准备进入第%s页",
                report_type,
                page,
                next_page,
            )

            page = next_page

            random_sleep(
                PAGE_SLEEP_MIN_SECONDS,
                PAGE_SLEEP_MAX_SECONDS,
            )

    finally:

        if own_session:
            session.close()

    return statistics
