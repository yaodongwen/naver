# -*- coding: utf-8 -*-

"""
Naver Research 爬虫缓存模块。

主要功能：

1. 使用本地 SQLite 保存报告抓取状态；
2. 按 report_type + report_id 唯一识别报告；
3. 保存 JSON 文件状态；
4. 保存 PDF 下载状态；
5. 保存失败次数和错误信息；
6. 支持增量抓取和断点续爬；
7. 不把 SQLite 放到 SSHFS/macFUSE 网络挂载目录。

注意：

SQLite 只保存抓取状态和元数据，不保存大段正文。
正文保存在分类目录下的 JSON 文件中；
PDF 保存在分类目录下的 PDF 文件中。
"""

from __future__ import annotations

import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

from naver_research_config import (
    RESEARCH_CACHE_DB,
    RESEARCH_CATEGORIES,
    SQLITE_TIMEOUT_SECONDS,
)


# ============================================================
# 一、线程锁
# ============================================================

# 即使当前爬虫暂时单线程，也提前兼容后续并发。
_DB_LOCK = threading.RLock()


# ============================================================
# 二、时间工具
# ============================================================

def utc_now_iso() -> str:
    """
    返回 UTC ISO 8601 时间字符串。

    示例：
        2026-08-07T03:20:00.123456+00:00
    """

    return datetime.now(
        timezone.utc
    ).isoformat()


# ============================================================
# 三、数据库连接
# ============================================================

def ensure_cache_parent_directory() -> None:
    """
    确保 SQLite 数据库父目录存在。

    注意：
    这个目录必须是 Mac 本地普通目录，
    不应位于 SSHFS/macFUSE 挂载路径中。
    """

    parent = RESEARCH_CACHE_DB.parent

    parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    if not parent.is_dir():
        raise RuntimeError(
            "Research 缓存路径不是目录：{}".format(
                parent
            )
        )


def get_connection() -> sqlite3.Connection:
    """
    创建 SQLite 连接。
    """

    ensure_cache_parent_directory()

    conn = sqlite3.connect(
        str(RESEARCH_CACHE_DB),
        timeout=SQLITE_TIMEOUT_SECONDS,
        check_same_thread=False,
    )

    conn.row_factory = sqlite3.Row

    # WAL 对本地 SQLite 更适合读写并发。
    conn.execute(
        "PRAGMA journal_mode=WAL"
    )

    conn.execute(
        "PRAGMA synchronous=NORMAL"
    )

    conn.execute(
        "PRAGMA foreign_keys=ON"
    )

    conn.execute(
        "PRAGMA busy_timeout={}".format(
            int(SQLITE_TIMEOUT_SECONDS * 1000)
        )
    )

    return conn


@contextmanager
def database_connection() -> Iterator[sqlite3.Connection]:
    """
    SQLite 连接上下文。

    成功时自动 commit；
    异常时自动 rollback。
    """

    conn = get_connection()

    try:
        yield conn
        conn.commit()

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()


# ============================================================
# 四、初始化表结构
# ============================================================

def initialize_research_cache() -> None:
    """
    初始化 Research 缓存数据库。
    """

    with _DB_LOCK:
        with database_connection() as conn:

            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS research_reports
                (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,

                    report_type TEXT NOT NULL,
                    report_id TEXT NOT NULL,

                    title TEXT,
                    securities_company TEXT,

                    stock_code TEXT,
                    stock_name TEXT,

                    published_date TEXT,
                    published_at TEXT,

                    views INTEGER,

                    list_url TEXT,
                    detail_url TEXT,

                    pdf_url TEXT,

                    json_path TEXT,
                    pdf_path TEXT,

                    content_saved INTEGER NOT NULL DEFAULT 0,
                    pdf_available INTEGER NOT NULL DEFAULT 0,
                    pdf_saved INTEGER NOT NULL DEFAULT 0,

                    crawl_status TEXT NOT NULL DEFAULT 'pending',

                    first_seen_at TEXT NOT NULL,
                    last_seen_at TEXT NOT NULL,
                    crawled_at TEXT,
                    updated_at TEXT NOT NULL,

                    retry_count INTEGER NOT NULL DEFAULT 0,
                    last_error TEXT,

                    schema_version INTEGER NOT NULL DEFAULT 1,

                    UNIQUE (
                        report_type,
                        report_id
                    )
                )
                """
            )

            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS
                idx_research_reports_type_date
                ON research_reports
                (
                    report_type,
                    published_date
                )
                """
            )

            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS
                idx_research_reports_status
                ON research_reports
                (
                    crawl_status
                )
                """
            )

            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS
                idx_research_reports_company
                ON research_reports
                (
                    securities_company
                )
                """
            )

            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS
                idx_research_reports_stock
                ON research_reports
                (
                    stock_code,
                    published_date
                )
                """
            )

            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS
                idx_research_reports_pdf_status
                ON research_reports
                (
                    pdf_available,
                    pdf_saved
                )
                """
            )

            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS research_page_progress
                (
                    report_type TEXT PRIMARY KEY,

                    last_scanned_page INTEGER NOT NULL DEFAULT 0,

                    last_success_page INTEGER NOT NULL DEFAULT 0,

                    consecutive_existing_pages INTEGER
                        NOT NULL DEFAULT 0,

                    consecutive_empty_pages INTEGER
                        NOT NULL DEFAULT 0,

                    last_report_id TEXT,

                    last_run_mode TEXT,

                    updated_at TEXT NOT NULL
                )
                """
            )

            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS research_failures
                (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,

                    report_type TEXT NOT NULL,
                    report_id TEXT,

                    page INTEGER,

                    url TEXT,

                    stage TEXT NOT NULL,

                    error_type TEXT,
                    error_message TEXT,

                    failed_at TEXT NOT NULL,

                    resolved INTEGER NOT NULL DEFAULT 0,
                    resolved_at TEXT
                )
                """
            )

            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS
                idx_research_failures_unresolved
                ON research_failures
                (
                    resolved,
                    report_type,
                    stage
                )
                """
            )


# ============================================================
# 五、参数校验
# ============================================================

def validate_report_type(
    report_type: str,
) -> None:
    """
    检查报告类型是否合法。
    """

    if report_type not in RESEARCH_CATEGORIES:
        raise ValueError(
            "无效的报告类型：{}；可选值：{}".format(
                report_type,
                ", ".join(
                    RESEARCH_CATEGORIES.keys()
                ),
            )
        )


def normalize_report_id(
    report_id: Any,
) -> str:
    """
    统一报告ID格式。
    """

    value = str(
        report_id or ""
    ).strip()

    if not value:
        raise ValueError(
            "report_id 不能为空"
        )

    return value


# ============================================================
# 六、查询报告是否存在
# ============================================================

def report_exists(
    report_type: str,
    report_id: Any,
    require_content_saved: bool = True,
) -> bool:
    """
    判断报告是否已经抓取。

    参数：
        report_type:
            market、invest、company、industry、
            economy、debenture。

        report_id:
            Naver 详情页中的 nid。

        require_content_saved:
            True：
            只有正文 JSON 已成功保存才返回 True。

            False：
            只要数据库中存在记录就返回 True。
    """

    validate_report_type(
        report_type
    )

    normalized_id = normalize_report_id(
        report_id
    )

    sql = """
        SELECT
            content_saved
        FROM research_reports
        WHERE report_type = ?
          AND report_id = ?
        LIMIT 1
    """

    with database_connection() as conn:
        row = conn.execute(
            sql,
            (
                report_type,
                normalized_id,
            ),
        ).fetchone()

    if row is None:
        return False

    if not require_content_saved:
        return True

    return bool(
        row["content_saved"]
    )


def report_pdf_saved(
    report_type: str,
    report_id: Any,
) -> bool:
    """
    判断报告 PDF 是否已成功保存。
    """

    validate_report_type(
        report_type
    )

    normalized_id = normalize_report_id(
        report_id
    )

    with database_connection() as conn:
        row = conn.execute(
            """
            SELECT
                pdf_saved
            FROM research_reports
            WHERE report_type = ?
              AND report_id = ?
            LIMIT 1
            """,
            (
                report_type,
                normalized_id,
            ),
        ).fetchone()

    if row is None:
        return False

    return bool(
        row["pdf_saved"]
    )


# ============================================================
# 七、登记列表页发现的报告
# ============================================================

def upsert_discovered_report(
    report_type: str,
    report_id: Any,
    *,
    title: str | None = None,
    securities_company: str | None = None,
    stock_code: str | None = None,
    stock_name: str | None = None,
    published_date: str | None = None,
    views: int | None = None,
    list_url: str | None = None,
    detail_url: str | None = None,
) -> None:
    """
    登记列表页发现的报告。

    如果报告第一次出现，创建 pending 记录；
    如果已经存在，更新标题、浏览量、最后发现时间等。
    """

    validate_report_type(
        report_type
    )

    normalized_id = normalize_report_id(
        report_id
    )

    now = utc_now_iso()

    with _DB_LOCK:
        with database_connection() as conn:

            conn.execute(
                """
                INSERT INTO research_reports
                (
                    report_type,
                    report_id,

                    title,
                    securities_company,

                    stock_code,
                    stock_name,

                    published_date,
                    views,

                    list_url,
                    detail_url,

                    first_seen_at,
                    last_seen_at,
                    updated_at
                )
                VALUES
                (
                    ?, ?,
                    ?, ?,
                    ?, ?,
                    ?, ?,
                    ?, ?,
                    ?, ?, ?
                )

                ON CONFLICT (
                    report_type,
                    report_id
                )
                DO UPDATE SET

                    title = COALESCE(
                        excluded.title,
                        research_reports.title
                    ),

                    securities_company = COALESCE(
                        excluded.securities_company,
                        research_reports.securities_company
                    ),

                    stock_code = COALESCE(
                        excluded.stock_code,
                        research_reports.stock_code
                    ),

                    stock_name = COALESCE(
                        excluded.stock_name,
                        research_reports.stock_name
                    ),

                    published_date = COALESCE(
                        excluded.published_date,
                        research_reports.published_date
                    ),

                    views = COALESCE(
                        excluded.views,
                        research_reports.views
                    ),

                    list_url = COALESCE(
                        excluded.list_url,
                        research_reports.list_url
                    ),

                    detail_url = COALESCE(
                        excluded.detail_url,
                        research_reports.detail_url
                    ),

                    last_seen_at = excluded.last_seen_at,

                    updated_at = excluded.updated_at
                """,
                (
                    report_type,
                    normalized_id,

                    title,
                    securities_company,

                    stock_code,
                    stock_name,

                    published_date,
                    views,

                    list_url,
                    detail_url,

                    now,
                    now,
                    now,
                ),
            )


# ============================================================
# 八、标记正文保存成功
# ============================================================

def mark_content_saved(
    report_type: str,
    report_id: Any,
    *,
    json_path: str | Path,
    title: str | None = None,
    securities_company: str | None = None,
    stock_code: str | None = None,
    stock_name: str | None = None,
    published_date: str | None = None,
    published_at: str | None = None,
    views: int | None = None,
    detail_url: str | None = None,
    pdf_url: str | None = None,
    pdf_available: bool = False,
    schema_version: int = 1,
) -> None:
    """
    标记正文 JSON 已成功保存。
    """

    validate_report_type(
        report_type
    )

    normalized_id = normalize_report_id(
        report_id
    )

    now = utc_now_iso()

    path_value = str(
        Path(json_path)
    )

    with _DB_LOCK:
        with database_connection() as conn:

            conn.execute(
                """
                INSERT INTO research_reports
                (
                    report_type,
                    report_id,

                    title,
                    securities_company,

                    stock_code,
                    stock_name,

                    published_date,
                    published_at,

                    views,
                    detail_url,

                    pdf_url,
                    json_path,

                    content_saved,
                    pdf_available,

                    crawl_status,

                    first_seen_at,
                    last_seen_at,
                    crawled_at,
                    updated_at,

                    retry_count,
                    last_error,

                    schema_version
                )
                VALUES
                (
                    ?, ?,
                    ?, ?,
                    ?, ?,
                    ?, ?,
                    ?, ?,
                    ?, ?,
                    1, ?,
                    'success',
                    ?, ?, ?, ?,
                    0, NULL,
                    ?
                )

                ON CONFLICT (
                    report_type,
                    report_id
                )
                DO UPDATE SET

                    title = COALESCE(
                        excluded.title,
                        research_reports.title
                    ),

                    securities_company = COALESCE(
                        excluded.securities_company,
                        research_reports.securities_company
                    ),

                    stock_code = COALESCE(
                        excluded.stock_code,
                        research_reports.stock_code
                    ),

                    stock_name = COALESCE(
                        excluded.stock_name,
                        research_reports.stock_name
                    ),

                    published_date = COALESCE(
                        excluded.published_date,
                        research_reports.published_date
                    ),

                    published_at = COALESCE(
                        excluded.published_at,
                        research_reports.published_at
                    ),

                    views = COALESCE(
                        excluded.views,
                        research_reports.views
                    ),

                    detail_url = COALESCE(
                        excluded.detail_url,
                        research_reports.detail_url
                    ),

                    pdf_url = COALESCE(
                        excluded.pdf_url,
                        research_reports.pdf_url
                    ),

                    json_path = excluded.json_path,

                    content_saved = 1,

                    pdf_available = excluded.pdf_available,

                    crawl_status = 'success',

                    crawled_at = excluded.crawled_at,

                    updated_at = excluded.updated_at,

                    retry_count = 0,

                    last_error = NULL,

                    schema_version = excluded.schema_version
                """,
                (
                    report_type,
                    normalized_id,

                    title,
                    securities_company,

                    stock_code,
                    stock_name,

                    published_date,
                    published_at,

                    views,
                    detail_url,

                    pdf_url,
                    path_value,

                    int(pdf_available),

                    now,
                    now,
                    now,
                    now,

                    schema_version,
                ),
            )


# ============================================================
# 九、标记 PDF 保存状态
# ============================================================

def mark_pdf_saved(
    report_type: str,
    report_id: Any,
    *,
    pdf_path: str | Path,
    pdf_url: str | None = None,
) -> None:
    """
    标记 PDF 已成功下载。
    """

    validate_report_type(
        report_type
    )

    normalized_id = normalize_report_id(
        report_id
    )

    now = utc_now_iso()

    with _DB_LOCK:
        with database_connection() as conn:

            conn.execute(
                """
                UPDATE research_reports

                SET
                    pdf_available = 1,
                    pdf_saved = 1,
                    pdf_path = ?,
                    pdf_url = COALESCE(
                        ?,
                        pdf_url
                    ),
                    updated_at = ?,
                    last_error = NULL

                WHERE report_type = ?
                  AND report_id = ?
                """,
                (
                    str(Path(pdf_path)),
                    pdf_url,
                    now,
                    report_type,
                    normalized_id,
                ),
            )


def mark_pdf_unavailable(
    report_type: str,
    report_id: Any,
) -> None:
    """
    标记该报告没有 PDF。
    """

    validate_report_type(
        report_type
    )

    normalized_id = normalize_report_id(
        report_id
    )

    now = utc_now_iso()

    with _DB_LOCK:
        with database_connection() as conn:

            conn.execute(
                """
                UPDATE research_reports

                SET
                    pdf_available = 0,
                    pdf_saved = 0,
                    pdf_url = NULL,
                    pdf_path = NULL,
                    updated_at = ?

                WHERE report_type = ?
                  AND report_id = ?
                """,
                (
                    now,
                    report_type,
                    normalized_id,
                ),
            )


# ============================================================
# 十、失败记录
# ============================================================

def mark_report_failed(
    report_type: str,
    report_id: Any,
    *,
    error: Exception | str,
    stage: str,
    url: str | None = None,
    page: int | None = None,
) -> None:
    """
    标记某份报告处理失败。

    stage 示例：
        list_parse
        detail_request
        detail_parse
        json_save
        pdf_download
    """

    validate_report_type(
        report_type
    )

    normalized_id = normalize_report_id(
        report_id
    )

    now = utc_now_iso()

    error_type = (
        type(error).__name__
        if isinstance(error, Exception)
        else "Error"
    )

    error_message = str(
        error
    )[:4000]

    with _DB_LOCK:
        with database_connection() as conn:

            conn.execute(
                """
                UPDATE research_reports

                SET
                    crawl_status = 'failed',
                    retry_count = retry_count + 1,
                    last_error = ?,
                    updated_at = ?

                WHERE report_type = ?
                  AND report_id = ?
                """,
                (
                    error_message,
                    now,
                    report_type,
                    normalized_id,
                ),
            )

            conn.execute(
                """
                INSERT INTO research_failures
                (
                    report_type,
                    report_id,

                    page,
                    url,

                    stage,

                    error_type,
                    error_message,

                    failed_at
                )
                VALUES
                (
                    ?, ?,
                    ?, ?,
                    ?,
                    ?, ?,
                    ?
                )
                """,
                (
                    report_type,
                    normalized_id,

                    page,
                    url,

                    stage,

                    error_type,
                    error_message,

                    now,
                ),
            )


def record_page_failure(
    report_type: str,
    *,
    page: int,
    url: str,
    stage: str,
    error: Exception | str,
) -> None:
    """
    记录列表页级别失败。

    列表页失败时可能还没有 report_id。
    """

    validate_report_type(
        report_type
    )

    now = utc_now_iso()

    error_type = (
        type(error).__name__
        if isinstance(error, Exception)
        else "Error"
    )

    error_message = str(
        error
    )[:4000]

    with _DB_LOCK:
        with database_connection() as conn:

            conn.execute(
                """
                INSERT INTO research_failures
                (
                    report_type,
                    report_id,

                    page,
                    url,

                    stage,

                    error_type,
                    error_message,

                    failed_at
                )
                VALUES
                (
                    ?, NULL,
                    ?, ?,
                    ?,
                    ?, ?,
                    ?
                )
                """,
                (
                    report_type,

                    page,
                    url,

                    stage,

                    error_type,
                    error_message,

                    now,
                ),
            )


# ============================================================
# 十一、分页进度
# ============================================================

def update_page_progress(
    report_type: str,
    *,
    page: int,
    success: bool,
    empty_page: bool = False,
    all_existing: bool = False,
    last_report_id: str | None = None,
    run_mode: str | None = None,
) -> None:
    """
    更新某类报告的分页抓取进度。
    """

    validate_report_type(
        report_type
    )

    now = utc_now_iso()

    with _DB_LOCK:
        with database_connection() as conn:

            current = conn.execute(
                """
                SELECT
                    consecutive_existing_pages,
                    consecutive_empty_pages,
                    last_success_page
                FROM research_page_progress
                WHERE report_type = ?
                """,
                (
                    report_type,
                ),
            ).fetchone()

            old_existing = (
                int(
                    current[
                        "consecutive_existing_pages"
                    ]
                )
                if current is not None
                else 0
            )

            old_empty = (
                int(
                    current[
                        "consecutive_empty_pages"
                    ]
                )
                if current is not None
                else 0
            )

            old_success_page = (
                int(
                    current[
                        "last_success_page"
                    ]
                )
                if current is not None
                else 0
            )

            new_existing = (
                old_existing + 1
                if all_existing
                else 0
            )

            new_empty = (
                old_empty + 1
                if empty_page
                else 0
            )

            new_success_page = (
                max(
                    old_success_page,
                    page,
                )
                if success
                else old_success_page
            )

            conn.execute(
                """
                INSERT INTO research_page_progress
                (
                    report_type,

                    last_scanned_page,
                    last_success_page,

                    consecutive_existing_pages,
                    consecutive_empty_pages,

                    last_report_id,
                    last_run_mode,

                    updated_at
                )
                VALUES
                (
                    ?,
                    ?, ?,
                    ?, ?,
                    ?, ?,
                    ?
                )

                ON CONFLICT (
                    report_type
                )
                DO UPDATE SET

                    last_scanned_page =
                        excluded.last_scanned_page,

                    last_success_page =
                        excluded.last_success_page,

                    consecutive_existing_pages =
                        excluded.consecutive_existing_pages,

                    consecutive_empty_pages =
                        excluded.consecutive_empty_pages,

                    last_report_id =
                        COALESCE(
                            excluded.last_report_id,
                            research_page_progress.last_report_id
                        ),

                    last_run_mode =
                        COALESCE(
                            excluded.last_run_mode,
                            research_page_progress.last_run_mode
                        ),

                    updated_at =
                        excluded.updated_at
                """,
                (
                    report_type,

                    page,
                    new_success_page,

                    new_existing,
                    new_empty,

                    last_report_id,
                    run_mode,

                    now,
                ),
            )


def get_page_progress(
    report_type: str,
) -> dict[str, Any]:
    """
    获取某类报告的抓取进度。
    """

    validate_report_type(
        report_type
    )

    with database_connection() as conn:
        row = conn.execute(
            """
            SELECT *
            FROM research_page_progress
            WHERE report_type = ?
            """,
            (
                report_type,
            ),
        ).fetchone()

    if row is None:
        return {
            "report_type": report_type,
            "last_scanned_page": 0,
            "last_success_page": 0,
            "consecutive_existing_pages": 0,
            "consecutive_empty_pages": 0,
            "last_report_id": None,
            "last_run_mode": None,
            "updated_at": None,
        }

    return dict(row)


# ============================================================
# 十二、读取报告记录
# ============================================================

def get_report_record(
    report_type: str,
    report_id: Any,
) -> dict[str, Any] | None:
    """
    获取一条报告缓存记录。
    """

    validate_report_type(
        report_type
    )

    normalized_id = normalize_report_id(
        report_id
    )

    with database_connection() as conn:
        row = conn.execute(
            """
            SELECT *
            FROM research_reports
            WHERE report_type = ?
              AND report_id = ?
            LIMIT 1
            """,
            (
                report_type,
                normalized_id,
            ),
        ).fetchone()

    if row is None:
        return None

    return dict(row)


def list_failed_reports(
    report_type: str | None = None,
    limit: int = 100,
) -> list[dict[str, Any]]:
    """
    查询抓取失败的报告。
    """

    if report_type is not None:
        validate_report_type(
            report_type
        )

    if limit < 1:
        raise ValueError(
            "limit 必须大于或等于1"
        )

    with database_connection() as conn:

        if report_type is None:
            rows = conn.execute(
                """
                SELECT *
                FROM research_reports
                WHERE crawl_status = 'failed'
                ORDER BY updated_at DESC
                LIMIT ?
                """,
                (
                    limit,
                ),
            ).fetchall()

        else:
            rows = conn.execute(
                """
                SELECT *
                FROM research_reports
                WHERE crawl_status = 'failed'
                  AND report_type = ?
                ORDER BY updated_at DESC
                LIMIT ?
                """,
                (
                    report_type,
                    limit,
                ),
            ).fetchall()

    return [
        dict(row)
        for row in rows
    ]


# ============================================================
# 十三、统计
# ============================================================

def get_research_statistics() -> dict[str, dict[str, int]]:
    """
    按报告类型统计缓存状态。
    """

    result: dict[str, dict[str, int]] = {}

    with database_connection() as conn:

        rows = conn.execute(
            """
            SELECT
                report_type,

                COUNT(*) AS total_count,

                SUM(
                    CASE
                        WHEN content_saved = 1
                        THEN 1
                        ELSE 0
                    END
                ) AS content_saved_count,

                SUM(
                    CASE
                        WHEN pdf_available = 1
                        THEN 1
                        ELSE 0
                    END
                ) AS pdf_available_count,

                SUM(
                    CASE
                        WHEN pdf_saved = 1
                        THEN 1
                        ELSE 0
                    END
                ) AS pdf_saved_count,

                SUM(
                    CASE
                        WHEN crawl_status = 'failed'
                        THEN 1
                        ELSE 0
                    END
                ) AS failed_count

            FROM research_reports

            GROUP BY report_type
            """
        ).fetchall()

    for row in rows:
        report_type = str(
            row["report_type"]
        )

        result[report_type] = {
            "total_count": int(
                row["total_count"] or 0
            ),

            "content_saved_count": int(
                row["content_saved_count"] or 0
            ),

            "pdf_available_count": int(
                row["pdf_available_count"] or 0
            ),

            "pdf_saved_count": int(
                row["pdf_saved_count"] or 0
            ),

            "failed_count": int(
                row["failed_count"] or 0
            ),
        }

    # 即使某个类型还没有数据，也补一个零值。
    for report_type in RESEARCH_CATEGORIES:

        result.setdefault(
            report_type,
            {
                "total_count": 0,
                "content_saved_count": 0,
                "pdf_available_count": 0,
                "pdf_saved_count": 0,
                "failed_count": 0,
            },
        )

    return result


# ============================================================
# 十四、独立测试
# ============================================================

def main() -> None:
    """
    单独运行本文件时，初始化数据库并打印统计。
    """

    initialize_research_cache()

    print(
        "Research 缓存数据库：{}".format(
            RESEARCH_CACHE_DB
        )
    )

    statistics = get_research_statistics()

    for report_type, values in statistics.items():

        display_name = str(
            RESEARCH_CATEGORIES[
                report_type
            ]["display_name"]
        )

        print(
            "{} ({})：总数={}，正文={}，有PDF={}，PDF已下载={}，失败={}".format(
                display_name,
                report_type,
                values["total_count"],
                values["content_saved_count"],
                values["pdf_available_count"],
                values["pdf_saved_count"],
                values["failed_count"],
            )
        )


if __name__ == "__main__":
    main()