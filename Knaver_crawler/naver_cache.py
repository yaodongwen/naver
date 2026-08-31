# -*- coding:utf-8 -*-

"""
Naver 新闻/评论缓存模块 v2

功能：
1. SQLite替代JSON缓存
2. 百万级新闻评论查询
3. 线程安全
4. 保留原接口：
   news_exists()
   add_news()
   comment_exists()
   add_comment()

无需修改新闻、评论爬虫调用方式
"""

import sqlite3
import threading
from naver_news_config import (
    CACHE_BUSY_TIMEOUT,
    CACHE_DB_FILE,
    CACHE_DIR,
)

DB_FILE = CACHE_DB_FILE

CACHE_DIR.mkdir(
    parents=True,
    exist_ok=True
)


lock = threading.Lock()



# ======================================================
# 初始化数据库
# ======================================================

def get_conn():

    CACHE_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    conn = sqlite3.connect(
        str(DB_FILE),
        timeout=CACHE_BUSY_TIMEOUT
    )

    conn.execute(
        "PRAGMA journal_mode=WAL"
    )

    conn.execute(
        "PRAGMA synchronous=NORMAL"
    )

    conn.execute(
        "PRAGMA temp_store=MEMORY"
    )

    conn.execute(
        "PRAGMA busy_timeout={}".format(
            CACHE_BUSY_TIMEOUT * 1000
        )
    )

    return conn



def init_db():

    conn = get_conn()

    cursor = conn.cursor()


    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS news_seen
        (
            id TEXT PRIMARY KEY,
            created_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        """
    )


    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS comment_seen
        (
            id TEXT PRIMARY KEY,
            created_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        """
    )


    conn.commit()

    conn.close()



init_db()



# ======================================================
# 新闻缓存
# ======================================================


def news_exists(news_id):

    if not news_id:
        return False


    conn = get_conn()

    cursor = conn.cursor()


    cursor.execute(
        """
        SELECT 1
        FROM news_seen
        WHERE id=?
        LIMIT 1
        """,
        (
            str(news_id),
        )
    )


    result = cursor.fetchone()


    conn.close()


    return result is not None


def claim_news(news_id):

    if not news_id:
        return False

    with lock:

        conn = get_conn()

        cursor = conn.cursor()

        cursor.execute(
            """
            INSERT OR IGNORE INTO news_seen(id)
            VALUES(?)
            """,
            (
                str(news_id),
            )
        )

        claimed = cursor.rowcount == 1

        conn.commit()

        conn.close()

    return claimed



def add_news(news_id):

    if not news_id:
        return


    with lock:

        conn = get_conn()

        cursor = conn.cursor()


        cursor.execute(
            """
            INSERT OR IGNORE INTO news_seen(id)
            VALUES(?)
            """,
            (
                str(news_id),
            )
        )


        conn.commit()

        conn.close()


def add_news_ids(news_ids):

    rows = [
        (
            str(news_id),
        )
        for news_id in news_ids
        if news_id
    ]

    if not rows:

        return 0

    with lock:

        conn = get_conn()

        cursor = conn.cursor()

        cursor.executemany(
            """
            INSERT OR IGNORE INTO news_seen(id)
            VALUES(?)
            """,
            rows
        )

        changed = conn.total_changes

        conn.commit()

        conn.close()

    return changed



# ======================================================
# 评论缓存
# ======================================================


def comment_cache_key(nid, code=None):

    if code:

        return "{}:{}".format(
            code,
            nid
        )

    return str(nid)


def comment_exists(nid, code=None):

    if not nid:
        return False

    cache_key = comment_cache_key(
        nid,
        code
    )

    conn = get_conn()

    cursor = conn.cursor()


    cursor.execute(
        """
        SELECT 1
        FROM comment_seen
        WHERE id=?
        LIMIT 1
        """,
        (
            str(nid),
        )
    )


    result = cursor.fetchone()


    if result is None and code:

        cursor.execute(
            """
            SELECT 1
            FROM comment_seen
            WHERE id=?
            LIMIT 1
            """,
            (
                cache_key,
            )
        )

        result = cursor.fetchone()


    conn.close()


    return result is not None


def claim_comment(nid, code=None):

    if not nid:
        return False

    cache_key = comment_cache_key(
        nid,
        code
    )

    with lock:

        conn = get_conn()

        cursor = conn.cursor()

        cursor.execute(
            """
            INSERT OR IGNORE INTO comment_seen(id)
            VALUES(?)
            """,
            (
                cache_key,
            )
        )

        claimed = cursor.rowcount == 1

        conn.commit()

        conn.close()

    return claimed



def add_comment(nid, code=None):

    if not nid:
        return

    cache_key = comment_cache_key(
        nid,
        code
    )

    with lock:

        conn = get_conn()

        cursor = conn.cursor()


        cursor.execute(
            """
            INSERT OR IGNORE INTO comment_seen(id)
            VALUES(?)
            """,
            (
                cache_key,
            )
        )


        conn.commit()

        conn.close()


def add_comments(items):

    rows = []

    for item in items:

        if isinstance(
            item,
            tuple
        ):

            nid, code = item

        else:

            nid = item
            code = None

        if not nid:

            continue

        rows.append(
            (
                comment_cache_key(
                    nid,
                    code
                ),
            )
        )

    if not rows:

        return 0

    with lock:

        conn = get_conn()

        cursor = conn.cursor()

        cursor.executemany(
            """
            INSERT OR IGNORE INTO comment_seen(id)
            VALUES(?)
            """,
            rows
        )

        changed = conn.total_changes

        conn.commit()

        conn.close()

    return changed



# ======================================================
# 统计
# ======================================================


def cache_stats():

    conn = get_conn()

    cursor = conn.cursor()


    cursor.execute(
        "SELECT COUNT(*) FROM news_seen"
    )

    news_count = cursor.fetchone()[0]


    cursor.execute(
        "SELECT COUNT(*) FROM comment_seen"
    )

    comment_count = cursor.fetchone()[0]


    conn.close()


    return {

        "news": news_count,

        "comment": comment_count

    }



if __name__ == "__main__":

    print(
        cache_stats()
    )
