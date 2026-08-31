# -*- coding:utf-8 -*-

"""
从 seen_ids Parquet 回填 SQLite 去重缓存。
"""

import argparse
from pathlib import Path

import pandas as pd

from naver_cache import add_comments, add_news_ids


def rebuild_news(path, batch_size):

    if not path.exists():

        return 0

    df = pd.read_parquet(
        path
    )

    batch = []

    count = 0

    for article_id in df.get(
        "article_id",
        []
    ):

        if article_id:

            batch.append(
                article_id
            )

        if len(batch) >= batch_size:

            add_news_ids(
                batch
            )

            count += len(batch)

            batch = []

    if batch:

        add_news_ids(
            batch
        )

        count += len(batch)

    return count


def rebuild_comments(path, batch_size):

    if not path.exists():

        return 0

    df = pd.read_parquet(
        path
    )

    batch = []

    count = 0

    for row in df.itertuples(
        index=False
    ):

        code = getattr(
            row,
            "code",
            None
        )

        nid = getattr(
            row,
            "nid",
            None
        )

        if not nid:

            continue

        batch.append(
            (
                nid,
                code
            )
        )

        if len(batch) >= batch_size:

            add_comments(
                batch
            )

            count += len(batch)

            batch = []

    if batch:

        add_comments(
            batch
        )

        count += len(batch)

    return count


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--seen-root",
        type=Path,
        default=Path("./dataset/seen_ids"),
    )

    parser.add_argument(
        "--batch-size",
        type=int,
        default=10000,
    )

    args = parser.parse_args()

    news_count = rebuild_news(
        args.seen_root / "news_seen.parquet",
        args.batch_size
    )

    comment_count = rebuild_comments(
        args.seen_root / "comment_seen.parquet",
        args.batch_size
    )

    print(
        "完成：新闻 {}，评论 {}".format(
            news_count,
            comment_count
        )
    )


if __name__ == "__main__":

    main()
