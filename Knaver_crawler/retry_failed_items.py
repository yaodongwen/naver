# -*- coding:utf-8 -*-

"""
重试失败队列。

主爬虫使用 claim 机制先标记再抓，失败项不会回到主流程反复消耗并发。
本脚本专门消费 outputs/cache/failed_news.jsonl 和 failed_comments.jsonl。
"""

import argparse
import json
from pathlib import Path

from naver_comment_core import (
    FAILED_COMMENT_FILE,
    get_comment_detail,
    save_comment,
)
from naver_news_core import (
    FAILED_NEWS_FILE,
    LOGGER,
    parse_article,
    save_news,
)


def load_jsonl(path):

    if not path.exists():

        return []

    rows = []

    with path.open(
        "r",
        encoding="utf-8"
    ) as f:

        for line in f:

            line = line.strip()

            if not line:

                continue

            try:

                rows.append(
                    json.loads(
                        line
                    )
                )

            except Exception:

                continue

    return rows


def write_jsonl(path, rows):

    path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    with path.open(
        "w",
        encoding="utf-8"
    ) as f:

        for row in rows:

            f.write(
                json.dumps(
                    row,
                    ensure_ascii=False
                )
                + "\n"
            )


def retry_news(rows, max_retries):

    remaining = []

    success = 0

    for row in rows:

        retry_count = int(
            row.get(
                "retry_count",
                0
            )
        )

        if retry_count >= max_retries:

            remaining.append(
                row
            )

            continue

        item = row.get(
            "item"
        ) or row

        try:

            article = parse_article(
                item
            )

            if save_news(
                item,
                article
            ):

                success += 1

                continue

            raise RuntimeError(
                "save_news returned False"
            )

        except Exception as e:

            row["retry_count"] = retry_count + 1
            row["error"] = str(e)
            remaining.append(
                row
            )

    return success, remaining


def retry_comments(rows, max_retries):

    remaining = []

    success = 0

    for row in rows:

        retry_count = int(
            row.get(
                "retry_count",
                0
            )
        )

        if retry_count >= max_retries:

            remaining.append(
                row
            )

            continue

        code = row.get(
            "code",
            ""
        )

        name = row.get(
            "name",
            ""
        )

        item = row.get(
            "item"
        ) or row

        nid = item.get(
            "nid"
        )

        try:

            detail = get_comment_detail(
                code,
                nid
            )

            item.update(
                detail
            )

            if (
                not item.get(
                    "content"
                )
                and
                item.get(
                    "error"
                )
            ):

                raise RuntimeError(
                    item.get(
                        "error"
                    )
                )

            save_comment(
                code,
                name,
                item
            )

            success += 1

        except Exception as e:

            row["retry_count"] = retry_count + 1
            row["error"] = str(e)
            row["item"] = item
            remaining.append(
                row
            )

    return success, remaining


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--type",
        choices=[
            "all",
            "news",
            "comment",
        ],
        default="all",
    )

    parser.add_argument(
        "--max-retries",
        type=int,
        default=3,
    )

    args = parser.parse_args()

    if args.type in {
        "all",
        "news",
    }:

        news_rows = load_jsonl(
            FAILED_NEWS_FILE
        )

        news_success, news_remaining = retry_news(
            news_rows,
            args.max_retries
        )

        write_jsonl(
            FAILED_NEWS_FILE,
            news_remaining
        )

        LOGGER.info(
            "失败新闻重试完成 成功=%s 剩余=%s",
            news_success,
            len(news_remaining)
        )

    if args.type in {
        "all",
        "comment",
    }:

        comment_rows = load_jsonl(
            FAILED_COMMENT_FILE
        )

        comment_success, comment_remaining = retry_comments(
            comment_rows,
            args.max_retries
        )

        write_jsonl(
            FAILED_COMMENT_FILE,
            comment_remaining
        )

        LOGGER.info(
            "失败评论重试完成 成功=%s 剩余=%s",
            comment_success,
            len(comment_remaining)
        )


if __name__ == "__main__":

    main()
