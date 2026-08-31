# -*- coding:utf-8 -*-


from naver_news_core import (
    warmup,
    get_all_stocks,
    crawl_stock_news,
    LOGGER,
    OUTPUT_ROOT,
    STOCK_CACHE_FILE,
)

from naver_comment_core import crawl_stock_comments

import json
import argparse
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from naver_news_config import STOCK_WORKERS

# ======================================================
# 股票任务断点缓存
# ======================================================

STOCK_PROGRESS_FILE = OUTPUT_ROOT / "cache" / "stock_progress.json"
progress_lock = threading.Lock()


def load_stock_progress():

    if not STOCK_PROGRESS_FILE.exists():
        return {}

    try:
        with open(
            STOCK_PROGRESS_FILE,
            "r",
            encoding="utf-8"
        ) as f:
            return json.load(f)

    except Exception:
        return {}



def save_stock_progress(data):

    STOCK_PROGRESS_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    with open(
        STOCK_PROGRESS_FILE,
        "w",
        encoding="utf-8"
    ) as f:
        json.dump(
            data,
            f,
            ensure_ascii=False,
            indent=2
        )


def default_stock_status():

    return {
        "news_done": False,
        "comment_done": False,
        "status": "pending"
    }


def crawl_one_stock(
        stock,
        index,
        total_stocks,
        mode,
        progress
):

    code = stock["code"]

    LOGGER.info(
        "[%d/%d] %s %s",
        index,
        total_stocks,
        code,
        stock["name"]
    )

    with progress_lock:

        status = progress.get(
            code,
            default_stock_status()
        )

        status["status"] = "running"
        progress[code] = status
        save_stock_progress(
            progress
        )

    try:

        if not status.get("news_done"):

            crawl_stock_news(
                stock,
                mode=mode
            )

            with progress_lock:

                status["news_done"] = True
                progress[code] = status
                save_stock_progress(
                    progress
                )

        else:

            LOGGER.info(
                "跳过已完成新闻 %s",
                code
            )

        if not status.get("comment_done"):

            crawl_stock_comments(
                stock,
                mode=mode
            )

            with progress_lock:

                status["comment_done"] = True
                progress[code] = status
                save_stock_progress(
                    progress
                )

        else:

            LOGGER.info(
                "跳过已完成评论 %s",
                code
            )

        with progress_lock:

            status["status"] = "done"
            progress[code] = status
            save_stock_progress(
                progress
            )

        return True

    except Exception as e:

        with progress_lock:

            status["status"] = "failed"
            status["error"] = str(e)
            progress[code] = status
            save_stock_progress(
                progress
            )

        LOGGER.error(
            "股票失败 %s %s",
            code,
            e
        )

        return False



def main():

    parser=argparse.ArgumentParser()

    parser.add_argument(
        "--mode",
        default="full",
        choices=[
            "full",
            "incremental"
        ]
    )

    parser.add_argument(
        "--stock-workers",
        type=int,
        default=STOCK_WORKERS
    )


    args=parser.parse_args()


    MODE=args.mode
    stock_workers=max(
        1,
        args.stock_workers
    )

    LOGGER.info(
        "=" * 80
    )

    LOGGER.info(
        "Naver 股票新闻爬虫启动"
    )

    LOGGER.info(
        "=" * 80
    )


    # 初始化Session
    warmup()



    # 股票池
    stocks = get_all_stocks()


    LOGGER.info(
        "准备爬取股票数量: %d",
        len(stocks)
    )

    LOGGER.info(
        "股票级并发: %d",
        stock_workers
    )



    progress = load_stock_progress()


    with ThreadPoolExecutor(
        max_workers=stock_workers
    ) as executor:

        future_map = {
            executor.submit(
                crawl_one_stock,
                stock,
                i,
                len(stocks),
                MODE,
                progress
            ): stock
            for i, stock in enumerate(
                stocks,
                start=1
            )
        }

        for future in as_completed(
            future_map
        ):

            stock = future_map[future]

            try:

                future.result()

            except Exception as e:

                LOGGER.error(
                    "股票线程异常 %s %s",
                    stock.get("code"),
                    e
                )



    LOGGER.info(
        "=" * 80
    )


    LOGGER.info(
        "全部结束"
    )


    LOGGER.info(
        "=" * 80
    )




if __name__=="__main__":

    main()
