import sqlite3


db="outputs/cache/naver_cache.sqlite3"


conn=sqlite3.connect(db)

cursor=conn.cursor()


print("新闻数量")

cursor.execute(
    """
    select count(*) 
    from news_seen
    """
)

print(cursor.fetchone()[0])


print("评论数量")


cursor.execute(
    """
    select count(*)
    from comment_seen
    """
)

print(cursor.fetchone()[0])


conn.close()