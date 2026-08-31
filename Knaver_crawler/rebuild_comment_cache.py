# -*- coding:utf-8 -*-

"""
从已保存的评论 JSON 回填 SQLite 评论缓存。

适用于 outputs 中的 JSON 已经被同步到服务器、但本地 cache 需要重建
或补全的情况。
"""

import argparse
import json
import re
from pathlib import Path

from naver_cache import add_comments
from naver_news_config import OUTPUT_ROOT


STOCK_DIR_RE = re.compile(
    r"^(?P<code>\d{6})_"
)


def iter_comment_keys(root):

    for path in root.rglob(
        "*.json"
    ):

        if path.parent.name != "comments":

            continue

        code = ""

        match = STOCK_DIR_RE.match(
            path.parent.parent.name
        )

        if match:

            code = match.group(
                "code"
            )

        try:

            with path.open(
                "r",
                encoding="utf-8"
            ) as f:

                data = json.load(
                    f
                )

        except Exception:

            continue

        nid = data.get(
            "nid"
        )

        if nid:

            yield (
                nid,
                code or None
            )


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--root",
        type=Path,
        default=OUTPUT_ROOT,
        help="包含股票目录的根目录，默认使用 NAVER_OUTPUT_ROOT 或 ./outputs",
    )

    parser.add_argument(
        "--batch-size",
        type=int,
        default=10000,
    )

    args = parser.parse_args()

    batch = []

    seen = 0

    inserted = 0

    for item in iter_comment_keys(
        args.root
    ):

        batch.append(
            item
        )

        if len(batch) >= args.batch_size:

            seen += len(batch)

            inserted += add_comments(
                batch
            )

            batch = []

            print(
                "已扫描 {}，新增缓存 {}".format(
                    seen,
                    inserted
                )
            )

    if batch:

        seen += len(batch)

        inserted += add_comments(
            batch
        )

    print(
        "完成：扫描评论 {}，新增缓存 {}".format(
            seen,
            inserted
        )
    )


if __name__ == "__main__":

    main()
