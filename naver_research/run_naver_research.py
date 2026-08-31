# -*- coding: utf-8 -*-

"""
Naver Finance Research 爬虫运行入口。

支持六类报告：

market
    市场信息报告

invest
    投资信息报告

company
    股票分析报告

industry
    行业分析报告

economy
    经济分析报告

debenture
    债券分析报告


常用命令：

1. 测试市场信息报告第1页：

    python run_naver_research.py \
        --category market \
        --max-pages 1

2. 增量抓取市场信息报告：

    python run_naver_research.py \
        --category market \
        --mode incremental

3. 全量抓取市场信息报告：

    python run_naver_research.py \
        --category market \
        --mode full

4. 抓取全部六类报告：

    python run_naver_research.py \
        --category all \
        --mode incremental

5. 测试全部六类，每类只抓1页：

    python run_naver_research.py \
        --category all \
        --max-pages 1

6. 不下载PDF：

    python run_naver_research.py \
        --category market \
        --max-pages 1 \
        --no-pdf

7. 强制重新抓取：

    python run_naver_research.py \
        --category market \
        --max-pages 1 \
        --force
"""

from __future__ import annotations

import argparse
import logging
import signal
import sys
import traceback

from pathlib import Path
from typing import Any

from naver_research_config import (
    DEFAULT_CATEGORIES,
    DEFAULT_CRAWL_MODE,
    DEFAULT_DETAIL_WORKERS,
    DEFAULT_MAX_PAGES,
    DEFAULT_START_PAGE,
    DOWNLOAD_PDF,
    LOG_LEVEL,
    RESEARCH_CATEGORIES,
    RESEARCH_LOG_FILE,
    VALID_CRAWL_MODES,
    initialize_research_config,
)

from naver_research_cache import (
    get_page_progress,
    get_research_statistics,
    initialize_research_cache,
    list_failed_reports,
)

from naver_research_core import (
    ResearchListItem,
    configure_pdf_download_limits,
    crawl_research_category,
    create_session,
    process_research_items,
)


LOGGER = logging.getLogger(
    "naver_research"
)


# ============================================================
# 一、退出控制
# ============================================================

_STOP_REQUESTED = False


def handle_stop_signal(
    signum: int,
    frame: Any,
) -> None:
    """
    处理 Ctrl+C 或终止信号。

    第一次收到信号时设置停止标记；
    爬虫会在当前请求或当前报告结束后退出。
    """

    global _STOP_REQUESTED

    _STOP_REQUESTED = True

    LOGGER.warning(
        "收到停止信号 %s，准备结束当前任务……",
        signum,
    )


# ============================================================
# 二、日志
# ============================================================

def get_log_level() -> int:
    """
    根据配置字符串获取 logging 日志级别。
    """

    return getattr(
        logging,
        str(LOG_LEVEL).upper(),
        logging.INFO,
    )


def initialize_logger() -> None:
    """
    初始化控制台和文件日志。

    日志文件：

        research_spool/logs/naver_research.log
    """

    log_path = Path(
        RESEARCH_LOG_FILE
    )

    log_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    LOGGER.setLevel(
        get_log_level()
    )

    LOGGER.propagate = False

    # 防止重复调用时重复添加 Handler。
    for handler in list(
        LOGGER.handlers
    ):
        LOGGER.removeHandler(
            handler
        )

        try:
            handler.close()
        except Exception:
            pass

    formatter = logging.Formatter(
        fmt=(
            "%(asctime)s | "
            "%(levelname)s | "
            "%(message)s"
        ),
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    console_handler = logging.StreamHandler(
        sys.stdout
    )

    console_handler.setLevel(
        get_log_level()
    )

    console_handler.setFormatter(
        formatter
    )

    file_handler = logging.FileHandler(
        str(log_path),
        mode="a",
        encoding="utf-8",
    )

    file_handler.setLevel(
        get_log_level()
    )

    file_handler.setFormatter(
        formatter
    )

    LOGGER.addHandler(
        console_handler
    )

    LOGGER.addHandler(
        file_handler
    )


# ============================================================
# 三、命令行参数
# ============================================================

def build_argument_parser() -> argparse.ArgumentParser:
    """
    创建命令行参数解析器。
    """

    category_choices = [
        "all",
        *RESEARCH_CATEGORIES.keys(),
    ]

    parser = argparse.ArgumentParser(
        description=(
            "Naver Finance Research "
            "研究报告爬虫"
        ),
        formatter_class=(
            argparse.RawTextHelpFormatter
        ),
    )

    parser.add_argument(
        "--category",
        nargs="+",
        choices=category_choices,
        default=["market"],
        help=(
            "报告类型，可填写一个或多个：\n"
            "  market      市场信息报告\n"
            "  invest      投资信息报告\n"
            "  company     股票分析报告\n"
            "  industry    行业分析报告\n"
            "  economy     经济分析报告\n"
            "  debenture   债券分析报告\n"
            "  all         全部六类报告\n\n"
            "示例：\n"
            "  --category market\n"
            "  --category market industry economy\n"
            "  --category all"
        ),
    )

    parser.add_argument(
        "--mode",
        choices=VALID_CRAWL_MODES,
        default=DEFAULT_CRAWL_MODE,
        help=(
            "抓取模式：\n"
            "  incremental  增量抓取\n"
            "  full         扫描全部历史页面\n\n"
            "默认：{}".format(
                DEFAULT_CRAWL_MODE
            )
        ),
    )

    parser.add_argument(
        "--start-page",
        type=int,
        default=DEFAULT_START_PAGE,
        help=(
            "开始页码，默认：{}".format(
                DEFAULT_START_PAGE
            )
        ),
    )

    parser.add_argument(
        "--resume",
        action="store_true",
        help=(
            "根据 SQLite 中已保存报告数估算中断页并自动续爬；"
            "会向前回退若干页，覆盖中断期间的新增报告。"
        ),
    )

    parser.add_argument(
        "--resume-overlap",
        type=int,
        default=20,
        help=(
            "--resume 时向前回退扫描的页数，默认：20"
        ),
    )

    parser.add_argument(
        "--resume-page-size",
        type=int,
        default=5,
        help=(
            "--resume 根据已保存报告数估算页码时使用的每页报告数，默认：5"
        ),
    )

    parser.add_argument(
        "--skip-category",
        nargs="+",
        choices=list(
            RESEARCH_CATEGORIES.keys()
        ),
        default=[],
        help=(
            "跳过一个或多个报告分类，例如：--skip-category market economy"
        ),
    )

    parser.add_argument(
        "--from-category",
        choices=list(
            RESEARCH_CATEGORIES.keys()
        ),
        default=None,
        help=(
            "从指定分类开始执行；适合 --category all 中断后从某一类继续。"
        ),
    )

    parser.add_argument(
        "--from-category-page",
        type=int,
        default=None,
        help=(
            "--from-category 所指定分类的起始页码。"
        ),
    )

    parser.add_argument(
        "--retry-failed",
        action="store_true",
        help=(
            "补爬 SQLite 中 crawl_status='failed' 的报告。"
        ),
    )

    parser.add_argument(
        "--retry-failed-only",
        action="store_true",
        help=(
            "只补爬失败报告，不继续扫描列表页。"
        ),
    )

    parser.add_argument(
        "--retry-failed-limit",
        type=int,
        default=100,
        help=(
            "--retry-failed 每个分类最多补爬多少条失败报告，默认：100"
        ),
    )

    parser.add_argument(
        "--max-pages",
        type=int,
        default=DEFAULT_MAX_PAGES,
        help=(
            "每个分类最多抓取多少页。\n"
            "不填写表示自动爬到结束。\n"
            "首次测试建议填写：--max-pages 1"
        ),
    )

    parser.add_argument(
        "--force",
        action="store_true",
        help=(
            "强制重新请求并保存已经存在的报告。"
        ),
    )

    parser.add_argument(
        "--no-pdf",
        action="store_true",
        help=(
            "只保存正文和PDF地址，不下载PDF文件。"
        ),
    )

    parser.add_argument(
        "--detail-workers",
        type=int,
        default=DEFAULT_DETAIL_WORKERS,
        help=(
            "详情页解析和PDF下载并发 worker 数，"
            "默认：{}。例如：--detail-workers 200".format(
                DEFAULT_DETAIL_WORKERS
            )
        ),
    )

    parser.add_argument(
        "--list-page-batch-size",
        type=int,
        default=1,
        help=(
            "一次合并多少个列表页后再并发处理详情；默认1。"
            "例如3表示一次约处理90篇。"
        ),
    )

    parser.add_argument(
        "--pdf-workers",
        type=int,
        default=None,
        help=(
            "PDF下载并发上限；默认使用配置或环境变量。"
        ),
    )

    parser.add_argument(
        "--pdf-retries",
        type=int,
        default=None,
        help=(
            "PDF整文件下载失败后的重试次数；默认使用配置或环境变量。"
        ),
    )

    parser.add_argument(
        "--stats-only",
        action="store_true",
        help=(
            "只显示当前缓存统计，不启动爬虫。"
        ),
    )

    parser.add_argument(
        "--debug",
        action="store_true",
        help=(
            "发生错误时输出完整 traceback。"
        ),
    )

    return parser


# ============================================================
# 四、参数处理
# ============================================================

def resolve_categories(
    values: list[str],
    *,
    skip_categories: list[str] | None = None,
    from_category: str | None = None,
) -> list[str]:
    """
    将命令行分类转换为最终待爬分类。

    如果包含 all，则返回全部六类。
    同时去除重复值并保持顺序。
    """

    if "all" in values:
        result = list(
            DEFAULT_CATEGORIES
        )
    else:
        result = []

        for value in values:

            if value not in result:
                result.append(
                    value
                )

    if from_category is not None:

        if from_category not in result:
            raise ValueError(
                "--from-category 必须包含在 --category 的最终分类列表中"
            )

        start_index = result.index(
            from_category
        )

        result = result[
            start_index:
        ]

    skip_set = set(
        skip_categories
        or []
    )

    if skip_set:
        result = [
            category
            for category in result
            if category not in skip_set
        ]

    if not result:
        raise ValueError(
            "最终没有需要爬取的分类，请检查 --category、--skip-category、--from-category"
        )

    return result


def validate_arguments(
    args: argparse.Namespace,
) -> None:
    """
    检查命令行参数。
    """

    if args.start_page < 1:
        raise ValueError(
            "--start-page 必须大于或等于1"
        )

    if (
        args.max_pages is not None
        and args.max_pages < 1
    ):
        raise ValueError(
            "--max-pages 必须大于或等于1"
        )

    if args.detail_workers < 1:
        raise ValueError(
            "--detail-workers 必须大于或等于1"
        )

    if args.list_page_batch_size < 1:
        raise ValueError(
            "--list-page-batch-size 必须大于或等于1"
        )

    if (
        args.pdf_workers is not None
        and args.pdf_workers < 1
    ):
        raise ValueError(
            "--pdf-workers 必须大于或等于1"
        )

    if (
        args.pdf_retries is not None
        and args.pdf_retries < 1
    ):
        raise ValueError(
            "--pdf-retries 必须大于或等于1"
        )

    if args.resume_overlap < 0:
        raise ValueError(
            "--resume-overlap 必须大于或等于0"
        )

    if args.resume_page_size < 1:
        raise ValueError(
            "--resume-page-size 必须大于或等于1"
        )

    if (
        args.from_category_page is not None
        and args.from_category_page < 1
    ):
        raise ValueError(
            "--from-category-page 必须大于或等于1"
        )

    if (
        args.from_category_page is not None
        and args.from_category is None
    ):
        raise ValueError(
            "--from-category-page 必须和 --from-category 一起使用"
        )

    if (
        args.from_category is not None
        and args.from_category in set(
            args.skip_category
        )
    ):
        raise ValueError(
            "--from-category 不能同时出现在 --skip-category 中"
        )

    if args.retry_failed_limit < 1:
        raise ValueError(
            "--retry-failed-limit 必须大于或等于1"
        )

    if args.retry_failed_only:
        args.retry_failed = True


# ============================================================
# 五、统计输出
# ============================================================

def get_category_display_name(
    report_type: str,
) -> str:
    """
    获取报告种类中文名称。
    """

    config = RESEARCH_CATEGORIES.get(
        report_type,
        {},
    )

    return str(
        config.get(
            "display_name",
            report_type,
        )
    )


def print_cache_statistics() -> None:
    """
    输出 SQLite 中的总体缓存统计。
    """

    statistics = get_research_statistics()

    LOGGER.info(
        "=" * 72
    )

    LOGGER.info(
        "Research 当前缓存统计"
    )

    LOGGER.info(
        "=" * 72
    )

    total_reports = 0
    total_content = 0
    total_pdf_available = 0
    total_pdf_saved = 0
    total_failed = 0

    for report_type in DEFAULT_CATEGORIES:

        values = statistics.get(
            report_type,
            {},
        )

        total_count = int(
            values.get(
                "total_count",
                0,
            )
        )

        content_saved_count = int(
            values.get(
                "content_saved_count",
                0,
            )
        )

        pdf_available_count = int(
            values.get(
                "pdf_available_count",
                0,
            )
        )

        pdf_saved_count = int(
            values.get(
                "pdf_saved_count",
                0,
            )
        )

        failed_count = int(
            values.get(
                "failed_count",
                0,
            )
        )

        total_reports += total_count
        total_content += content_saved_count
        total_pdf_available += pdf_available_count
        total_pdf_saved += pdf_saved_count
        total_failed += failed_count

        LOGGER.info(
            "%-10s %-12s "
            "总数=%-7s "
            "正文=%-7s "
            "有PDF=%-7s "
            "PDF已下载=%-7s "
            "失败=%s",
            report_type,
            get_category_display_name(
                report_type
            ),
            total_count,
            content_saved_count,
            pdf_available_count,
            pdf_saved_count,
            failed_count,
        )

    LOGGER.info(
        "-" * 72
    )

    LOGGER.info(
        "全部分类：总数=%s，正文=%s，"
        "有PDF=%s，PDF已下载=%s，失败=%s",
        total_reports,
        total_content,
        total_pdf_available,
        total_pdf_saved,
        total_failed,
    )

    LOGGER.info(
        "=" * 72
    )


def print_run_result(
    result: dict[str, Any],
) -> None:
    """
    输出某一分类本次运行结果。
    """

    report_type = str(
        result.get(
            "report_type",
            "",
        )
    )

    LOGGER.info(
        "-" * 72
    )

    LOGGER.info(
        "%s（%s）本次抓取完成",
        get_category_display_name(
            report_type
        ),
        report_type,
    )

    LOGGER.info(
        "扫描页数：%s",
        result.get(
            "pages",
            0,
        ),
    )

    LOGGER.info(
        "发现报告：%s",
        result.get(
            "discovered",
            0,
        ),
    )

    LOGGER.info(
        "新保存：%s",
        result.get(
            "saved",
            0,
        ),
    )

    LOGGER.info(
        "已存在：%s",
        result.get(
            "existing",
            0,
        ),
    )

    LOGGER.info(
        "PDF新下载：%s",
        result.get(
            "pdf_saved",
            0,
        ),
    )

    LOGGER.info(
        "失败：%s",
        result.get(
            "failed",
            0,
        ),
    )


def resolve_resume_start_page(
    report_type: str,
    *,
    requested_start_page: int,
    resume: bool,
    resume_overlap: int,
    resume_page_size: int,
) -> int:
    """
    Resolve the actual list page to start from for one category.
    """

    if not resume:
        return requested_start_page

    statistics = get_research_statistics()

    category_statistics = statistics.get(
        report_type,
        {},
    )

    content_saved_count = int(
        category_statistics.get(
            "content_saved_count",
            0,
        )
        or 0
    )

    if content_saved_count > 0:

        estimated_page = max(
            1,
            (
                content_saved_count
                + resume_page_size
                - 1
            )
            // resume_page_size,
        )

        start_page = max(
            1,
            estimated_page - resume_overlap,
        )

        LOGGER.info(
            "[%s] resume 启用：content_saved=%s，page_size=%s，"
            "estimated_page=%s，overlap=%s，实际从 page=%s 开始",
            report_type,
            content_saved_count,
            resume_page_size,
            estimated_page,
            resume_overlap,
            start_page,
        )

        return start_page

    progress = get_page_progress(
        report_type
    )

    last_success_page = int(
        progress.get(
            "last_success_page",
            0,
        )
        or 0
    )

    if last_success_page > 0:

        start_page = max(
            1,
            last_success_page - resume_overlap,
        )

        LOGGER.info(
            "[%s] resume 启用但没有已保存统计，使用分页进度："
            "last_success_page=%s，overlap=%s，实际从 page=%s 开始",
            report_type,
            last_success_page,
            resume_overlap,
            start_page,
        )

        return start_page

    LOGGER.info(
        "[%s] 未找到历史数据，resume 从 --start-page=%s 开始",
        report_type,
        requested_start_page,
    )

    return requested_start_page


def build_failed_research_item(
    record: dict[str, Any],
) -> ResearchListItem | None:
    """
    Convert one failed SQLite record back to a processable list item.
    """

    report_type = str(
        record.get(
            "report_type",
            "",
        )
    )

    report_id = str(
        record.get(
            "report_id",
            "",
        )
    )

    detail_url = str(
        record.get(
            "detail_url",
            "",
        )
        or ""
    )

    if (
        not report_type
        or not report_id
        or not detail_url
    ):
        return None

    list_url = str(
        record.get(
            "list_url",
            "",
        )
        or detail_url
    )

    return ResearchListItem(
        report_type=report_type,
        report_id=report_id,

        title=str(
            record.get(
                "title",
                "",
            )
            or ""
        ),

        securities_company=str(
            record.get(
                "securities_company",
                "",
            )
            or ""
        ),

        published_date=record.get(
            "published_date"
        ),

        views=record.get(
            "views"
        ),

        detail_url=detail_url,
        list_url=list_url,
        list_page=0,

        stock_code=record.get(
            "stock_code"
        ),
        stock_name=record.get(
            "stock_name"
        ),
    )


def retry_failed_reports(
    session: Any,
    report_type: str,
    *,
    limit: int,
    force: bool,
    download_pdf: bool,
    detail_workers: int,
) -> dict[str, Any]:
    """
    Retry reports whose last crawl status is failed.
    """

    failed_records = list_failed_reports(
        report_type,
        limit=limit,
    )

    items = [
        item
        for item in (
            build_failed_research_item(
                record
            )
            for record in failed_records
        )
        if item is not None
    ]

    result: dict[str, Any] = {
        "report_type": report_type,
        "pages": 0,
        "discovered": len(items),
        "saved": 0,
        "existing": 0,
        "failed": 0,
        "pdf_saved": 0,
    }

    if not items:
        LOGGER.info(
            "[%s] 没有可补爬的失败报告",
            report_type,
        )

        return result

    LOGGER.info(
        "[%s] 开始补爬失败报告：items=%s limit=%s",
        report_type,
        len(items),
        limit,
    )

    item_results = process_research_items(
        session,
        items,

        force=force,
        download_pdf=download_pdf,
        detail_workers=detail_workers,
    )

    for item, item_result, error in item_results:

        if error is not None:
            result[
                "failed"
            ] += 1

            LOGGER.error(
                "[%s/%s] 失败补爬仍失败：%s；%s",
                item.report_type,
                item.report_id,
                item.title,
                error,
            )

            continue

        if item_result is None:
            continue

        status = item_result[
            "status"
        ]

        if status == "existing":
            result[
                "existing"
            ] += 1

        elif status == "saved":
            result[
                "saved"
            ] += 1

            if item_result.get(
                "pdf_created",
                False,
            ):
                result[
                    "pdf_saved"
                ] += 1

        elif status == "failed":
            result[
                "failed"
            ] += 1

    return result


# ============================================================
# 六、主运行流程
# ============================================================

def run_crawler(
    args: argparse.Namespace,
) -> int:
    """
    按命令行参数执行爬虫。
    """

    global _STOP_REQUESTED

    categories = resolve_categories(
        args.category,

        skip_categories=args.skip_category,
        from_category=args.from_category,
    )

    download_pdf = (
        DOWNLOAD_PDF
        and not args.no_pdf
    )

    configure_pdf_download_limits(
        workers=args.pdf_workers,
        retries=args.pdf_retries,
    )

    LOGGER.info(
        "=" * 72
    )

    LOGGER.info(
        "启动 Naver Research 爬虫"
    )

    LOGGER.info(
        "报告分类：%s",
        ", ".join(
            "{}({})".format(
                category,
                get_category_display_name(
                    category
                ),
            )
            for category in categories
        ),
    )

    LOGGER.info(
        "运行模式：%s",
        args.mode,
    )

    LOGGER.info(
        "开始页码：%s",
        args.start_page,
    )

    if args.skip_category:
        LOGGER.info(
            "跳过分类：%s",
            ", ".join(
                args.skip_category
            ),
        )

    if args.from_category:
        LOGGER.info(
            "从分类开始：%s，指定页码：%s",
            args.from_category,
            (
                args.from_category_page
                if args.from_category_page is not None
                else "未指定"
            ),
        )

    LOGGER.info(
        "断点续爬：%s",
        "是" if args.resume else "否",
    )

    if args.resume:
        LOGGER.info(
            "断点回退页数：%s",
            args.resume_overlap,
        )

        LOGGER.info(
            "断点估算每页报告数：%s",
            args.resume_page_size,
        )

    LOGGER.info(
        "失败补爬：%s",
        "是" if args.retry_failed else "否",
    )

    LOGGER.info(
        "每类最大页数：%s",
        (
            args.max_pages
            if args.max_pages is not None
            else "自动"
        ),
    )

    LOGGER.info(
        "下载PDF：%s",
        "是" if download_pdf else "否",
    )

    LOGGER.info(
        "详情/PDF并发 worker：%s",
        args.detail_workers,
    )

    LOGGER.info(
        "列表页合批大小：%s",
        args.list_page_batch_size,
    )

    LOGGER.info(
        "PDF下载并发上限：%s",
        (
            args.pdf_workers
            if args.pdf_workers is not None
            else "默认"
        ),
    )

    LOGGER.info(
        "PDF下载重试次数：%s",
        (
            args.pdf_retries
            if args.pdf_retries is not None
            else "默认"
        ),
    )

    LOGGER.info(
        "强制重抓：%s",
        "是" if args.force else "否",
    )

    LOGGER.info(
        "=" * 72
    )

    session = create_session(
        pool_size=max(
            10,
            args.detail_workers,
        )
    )

    all_results: list[dict[str, Any]] = []

    try:

        for index, report_type in enumerate(
            categories,
            start=1,
        ):

            if _STOP_REQUESTED:
                LOGGER.warning(
                    "已经收到停止请求，不再开始下一个分类。"
                )
                break

            LOGGER.info(
                "[%s/%s] 开始抓取：%s（%s）",
                index,
                len(categories),
                get_category_display_name(
                    report_type
                ),
                report_type,
            )

            try:

                if args.retry_failed:

                    retry_result = retry_failed_reports(
                        session,
                        report_type,

                        limit=args.retry_failed_limit,
                        force=args.force,
                        download_pdf=download_pdf,
                        detail_workers=args.detail_workers,
                    )

                    all_results.append(
                        retry_result
                    )

                    print_run_result(
                        retry_result
                    )

                    if _STOP_REQUESTED:
                        break

                    if args.retry_failed_only:
                        continue

                if (
                    args.from_category_page is not None
                    and report_type == args.from_category
                ):

                    start_page = args.from_category_page

                    LOGGER.info(
                        "[%s] 使用 --from-category-page 指定起始页：%s",
                        report_type,
                        start_page,
                    )

                else:

                    start_page = resolve_resume_start_page(
                        report_type,

                        requested_start_page=args.start_page,
                        resume=args.resume,
                        resume_overlap=args.resume_overlap,
                        resume_page_size=args.resume_page_size,
                    )

                result = crawl_research_category(
                    report_type,

                    start_page=start_page,
                    max_pages=args.max_pages,

                    mode=args.mode,
                    force=args.force,

                    download_pdf=download_pdf,
                    detail_workers=args.detail_workers,
                    list_page_batch_size=args.list_page_batch_size,
                    session=session,
                )

                all_results.append(
                    result
                )

                print_run_result(
                    result
                )

            except KeyboardInterrupt:

                _STOP_REQUESTED = True

                LOGGER.warning(
                    "用户中断当前抓取。"
                )

                break

            except Exception as exc:

                LOGGER.error(
                    "抓取分类失败：%s（%s）；%s",
                    get_category_display_name(
                        report_type
                    ),
                    report_type,
                    exc,
                )

                if args.debug:
                    traceback.print_exc()

                continue

    finally:

        session.close()

    LOGGER.info(
        "=" * 72
    )

    LOGGER.info(
        "本次所有分类汇总"
    )

    total_pages = sum(
        int(
            result.get(
                "pages",
                0,
            )
        )
        for result in all_results
    )

    total_discovered = sum(
        int(
            result.get(
                "discovered",
                0,
            )
        )
        for result in all_results
    )

    total_saved = sum(
        int(
            result.get(
                "saved",
                0,
            )
        )
        for result in all_results
    )

    total_existing = sum(
        int(
            result.get(
                "existing",
                0,
            )
        )
        for result in all_results
    )

    total_pdf_saved = sum(
        int(
            result.get(
                "pdf_saved",
                0,
            )
        )
        for result in all_results
    )

    total_failed = sum(
        int(
            result.get(
                "failed",
                0,
            )
        )
        for result in all_results
    )

    LOGGER.info(
        "扫描分类=%s，页面=%s，发现=%s，"
        "新保存=%s，已存在=%s，"
        "PDF新下载=%s，失败=%s",
        len(all_results),
        total_pages,
        total_discovered,
        total_saved,
        total_existing,
        total_pdf_saved,
        total_failed,
    )

    LOGGER.info(
        "=" * 72
    )

    print_cache_statistics()

    if _STOP_REQUESTED:
        return 130

    if total_failed > 0:
        return 1

    return 0


# ============================================================
# 七、入口
# ============================================================

def main() -> int:
    """
    程序入口。
    """

    parser = build_argument_parser()

    args = parser.parse_args()

    try:

        validate_arguments(
            args
        )

        # 必须先初始化目录，再初始化日志和缓存。
        initialize_research_config()

        initialize_logger()

        initialize_research_cache()

        signal.signal(
            signal.SIGINT,
            handle_stop_signal,
        )

        signal.signal(
            signal.SIGTERM,
            handle_stop_signal,
        )

        if args.stats_only:

            print_cache_statistics()

            return 0

        return run_crawler(
            args
        )

    except KeyboardInterrupt:

        print(
            "\n用户中断程序。",
            file=sys.stderr,
        )

        return 130

    except Exception as exc:

        # 如果 logger 尚未初始化，则直接输出到 stderr。
        if LOGGER.handlers:

            LOGGER.exception(
                "程序启动失败：%s",
                exc,
            )

        else:

            print(
                "程序启动失败：{}".format(
                    exc
                ),
                file=sys.stderr,
            )

            traceback.print_exc()

        return 1


if __name__ == "__main__":
    sys.exit(
        main()
    )
