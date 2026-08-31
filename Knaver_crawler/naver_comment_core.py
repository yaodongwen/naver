# -*- coding:utf-8 -*-

import json
import time
import random
import requests
import logging
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed


from pathlib import Path
from bs4 import BeautifulSoup
from urllib.parse import urljoin



from naver_news_config import (
    COMMENT_WORKERS,
    HTTP_POOL_MAXSIZE,
    REQUEST_TIMEOUT as CONFIG_REQUEST_TIMEOUT,
    OUTPUT_ROOT,
    MAX_COMMENT_PAGES_PER_STOCK,
    PROXIES,
    PROXY_ENABLE,
)



from naver_cache import (
    claim_comment
)



logger = logging.getLogger(__name__)


# 评论模式
# full: 从断点继续全部历史
# increment: 只扫描最近页面
try:
    from naver_news_config import COMMENT_MODE
except Exception:
    COMMENT_MODE = "full"





REQUEST_TIMEOUT = CONFIG_REQUEST_TIMEOUT



USER_AGENTS=[


    "Mozilla/5.0 "
    "(Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 "
    "Chrome/126 Safari/537.36"


]



SESSION=requests.Session()

if PROXY_ENABLE:

    SESSION.proxies.update(
        PROXIES
    )

adapter = requests.adapters.HTTPAdapter(
    pool_connections=HTTP_POOL_MAXSIZE,
    pool_maxsize=HTTP_POOL_MAXSIZE
)

SESSION.mount(
    "http://",
    adapter
)

SESSION.mount(
    "https://",
    adapter
)



# ==================================================
# 缓存路径
# ==================================================


CACHE_DIR = OUTPUT_ROOT / "cache"



CACHE_DIR.mkdir(

    parents=True,

    exist_ok=True

)



COMMENT_PROGRESS_FILE = (

    CACHE_DIR

    /

    "comment_progress.json"

)


FAILED_COMMENT_FILE = (
    CACHE_DIR /
    "failed_comments.jsonl"
)



COMMENT_SEEN_FILE=(

    CACHE_DIR

    /

    "comment_seen.json"

)






# ==================================================
# 历史评论缓存初始化
# ==================================================


def build_comment_cache():



    if COMMENT_SEEN_FILE.exists():


        return




    logger.info(

        "开始初始化历史评论缓存"

    )



    nid_set=set()



    for f in OUTPUT_ROOT.rglob(

        "*.json"

    ):



        if "comments" not in str(f):

            continue



        try:



            with open(

                f,

                "r",

                encoding="utf-8"

            ) as fp:


                data=json.load(fp)



            nid=data.get(

                "nid"

            )



            if nid:

                nid_set.add(

                    str(nid)

                )



        except Exception:


            continue





    with open(

        COMMENT_SEEN_FILE,

        "w",

        encoding="utf-8"

    ) as fp:


        json.dump(

            list(nid_set),

            fp,

            ensure_ascii=False,

            indent=2

        )



    logger.info(

        "评论缓存初始化完成 %d",

        len(nid_set)

    )








# ==================================================
# 断点缓存
# ==================================================


def load_comment_progress():


    if not COMMENT_PROGRESS_FILE.exists():

        return {}



    try:


        with open(

            COMMENT_PROGRESS_FILE,

            "r",

            encoding="utf-8"

        ) as f:


            return json.load(f)



    except Exception:


        return {}





def save_comment_progress(data):


    with open(

        COMMENT_PROGRESS_FILE,

        "w",

        encoding="utf-8"

    ) as f:


        json.dump(

            data,

            f,

            ensure_ascii=False,

            indent=2

        )


def save_failed_comment(
        stock_code,
        stock_name,
        comment,
        error
):

    FAILED_COMMENT_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    data = {
        "type": "comment",
        "code": stock_code,
        "name": stock_name,
        "nid": comment.get("nid", ""),
        "title": comment.get("title", ""),
        "url": comment.get("url", ""),
        "item": comment,
        "error": str(error),
        "retry_count": int(
            comment.get(
                "retry_count",
                0
            )
        )
    }

    with FAILED_COMMENT_FILE.open(
        "a",
        encoding="utf-8"
    ) as f:

        f.write(
            json.dumps(
                data,
                ensure_ascii=False
            )
            + "\n"
        )







# ==================================================
# 工具
# ==================================================


def clean_text(text):


    if not text:

        return ""



    return (

        text

        .replace("\xa0"," ")

        .strip()

    )






def get_html(url,referer=None):


    headers={


        "User-Agent":

            random.choice(

                USER_AGENTS

            ),


        "Accept-Language":

            "ko-KR,ko;q=0.9"


    }



    if referer:


        headers["Referer"]=referer




    for retry in range(3):


        try:


            r=SESSION.get(

                url,

                headers=headers,

                timeout=REQUEST_TIMEOUT,

                verify=False

            )



            if r.status_code==429:


                logger.warning(

                    "评论列表429跳过 %s",

                    url

                )

                return ""



            r.encoding="utf-8"



            return r.text



        except Exception as e:


            logger.warning(

                "请求失败 %s %s",

                url,

                e

            )


            time.sleep(5)



    return ""






# ==================================================
# 评论列表
# ==================================================


def get_comment_list(code,page=1):


    url=(


        "https://finance.naver.com/item/board.naver?"

        "code={}&page={}"

        .format(

            code,

            page

        )


    )



    html=get_html(url)



    if not html:


        return []



    soup=BeautifulSoup(

        html,

        "lxml"

    )



    comments=[]



    rows=soup.select(

        "table.type2 tbody tr"

    )



    for row in rows:


        title=row.select_one(

            "td.title a"

        )



        if not title:

            continue



        href=title.get(

            "href"

        )



        if not href or "nid=" not in href:

            continue



        nid=(

            href

            .split("nid=")[1]

            .split("&")[0]

        )



        cols=row.find_all("td")



        comments.append({


            "code":code,


            "nid":nid,


            "title":clean_text(

                title.text

            ),


            "url":urljoin(

                "https://finance.naver.com",

                href

            ),


            "page":page,


            "author":

                clean_text(cols[2].text)

                if len(cols)>2

                else "",



            "views":

                clean_text(cols[3].text)

                if len(cols)>3

                else "",



            "recommend":

                clean_text(cols[4].text)

                if len(cols)>4

                else "",



            "dislike":

                clean_text(cols[5].text)

                if len(cols)>5

                else ""

        })



    return comments

# ==================================================
# 评论详情 API
# ==================================================


def get_comment_detail(code,nid):


    api_url=(

        "https://m.stock.naver.com/"

        "front-api/discussion/detail?id={}"

        .format(nid)

    )



    headers={


        "User-Agent":

            random.choice(

                USER_AGENTS

            ),


        "Accept":

            "application/json, text/plain, */*",



        "Referer":

            (

            "https://m.stock.naver.com/"

            "pc/domestic/stock/"

            "{}/discussion/{}"

            .format(

                code,

                nid

            )

            )

    }





    for retry in range(5):


        try:


            r=SESSION.get(

                api_url,

                headers=headers,

                timeout=40,

                verify=False

            )



            if r.status_code==429:


                logger.warning(

                    "评论详情429跳过 nid=%s",

                    nid

                )


                return {

                    "content":"",

                    "error":"429"

                }



            data=r.json()



            result=data.get(

                "result",

                {}

            )



            content_html=result.get(

                "contentHtml",

                ""

            )



            content=""



            if content_html:


                soup=BeautifulSoup(

                    content_html,

                    "lxml"

                )


                content=soup.get_text(

                    "\n",

                    strip=True

                )





            return {


                "detail_url":

                    api_url,


                "content":

                    content,


                "written_at":

                    result.get(

                        "writtenAt",

                        ""

                    ),


                "nickname":

                    result.get(

                        "writer",

                        {}

                    ).get(

                        "nickname",

                        ""

                    ),


                "view_count":

                    result.get(

                        "viewCount",

                        0

                    ),


                "recommend_count":

                    result.get(

                        "recommendCount",

                        0

                    ),


                "not_recommend_count":

                    result.get(

                        "notRecommendCount",

                        0

                    )

            }




        except Exception as e:


            logger.warning(

                "评论详情失败 nid=%s 第%s次 %s",

                nid,

                retry+1,

                e

            )


            time.sleep(3)




    return {


        "detail_url":

            api_url,


        "content":

            "",


        "error":

            "failed"

    }






# ==================================================
# 保存评论
# ==================================================


def save_comment(

        stock_code,

        stock_name,

        comment

):


    stock_dir=(


        OUTPUT_ROOT

        /

        "{}_{}".format(

            stock_code,

            stock_name

        )

    )

    stock_dir.mkdir(

        parents=True,

        exist_ok=True

    )




    comment_dir=(

        stock_dir

        /

        "comments"

    )



    comment_dir.mkdir(

        parents=True,

        exist_ok=True

    )



    filename=(


        comment_dir

        /

        "{}.json".format(

            comment["nid"]

        )

    )

    comment["update_time"] = datetime.now().isoformat(
        timespec="seconds"
    )



    with open(

        filename,

        "w",

        encoding="utf-8"

    ) as f:


        json.dump(

            comment,

            f,

            ensure_ascii=False,

            indent=2

        )



    return filename


# ==================================================
# 评论主程序
# 断点续爬版本
# ==================================================



def crawl_stock_comments(
        stock,
        mode="incremental",
        max_page=10000,
        stop_repeat_pages=3
):


    code = stock["code"]

    name = stock["name"]


    print(
        "开始评论:",
        code,
        name,
        "模式:",
        mode
    )


    total = 0

    total_exist = 0

    total_fail = 0


    repeat_pages = 0



    for page in range(
            1,
            max_page + 1
    ):



        try:

            comments = get_comment_list(
                code,
                page
            )


        except Exception as e:


            logger.error(
                "获取评论列表失败 code=%s page=%s %s",
                code,
                page,
                e
            )


            time.sleep(10)

            continue



        print(
            "评论页",
            page,
            "数量",
            len(comments)
        )



        # 没有下一页

        if not comments:

            logger.info(
                "%s 评论结束，没有更多页面",
                code
            )

            break



        pending_comments = []


        for item in comments:

            nid = item.get(
                "nid"
            )

            if not nid:

                continue

            if not claim_comment(
                nid,
                code
            ):

                total_exist += 1

                continue

            pending_comments.append(
                item
            )


        new_count = 0


        def process_comment(item):

            nid = item.get(
                "nid"
            )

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

                return "failed"

            save_comment(
                code,
                name,
                item
            )

            return "saved"


        workers = min(
            COMMENT_WORKERS,
            max(
                1,
                len(pending_comments)
            )
        )


        if pending_comments:

            logger.info(
                "%s 第%s页 并发抓取评论详情 workers=%s 待处理=%s",
                code,
                page,
                workers,
                len(pending_comments)
            )


            with ThreadPoolExecutor(
                max_workers=workers
            ) as executor:

                future_map = {
                    executor.submit(
                        process_comment,
                        item
                    ): item
                    for item in pending_comments
                }

                for future in as_completed(
                    future_map
                ):

                    item = future_map[future]

                    nid = item.get(
                        "nid"
                    )

                    try:

                        result = future.result()

                        if result == "saved":

                            total += 1

                            new_count += 1

                            logger.info(
                                "保存评论 %s",
                                nid
                            )

                        else:

                            total_fail += 1

                            save_failed_comment(
                                code,
                                name,
                                item,
                                item.get(
                                    "error",
                                    "empty content"
                                )
                            )

                            logger.warning(
                                "评论正文失败，加入失败队列 nid=%s",
                                nid
                            )

                    except Exception as e:

                        total_fail += 1

                        save_failed_comment(
                            code,
                            name,
                            item,
                            e
                        )

                        logger.error(
                            "评论失败 nid=%s %s",
                            nid,
                            e
                        )




        # ==================================
        # 增量模式判断
        # ==================================

        if mode == "incremental":


            if new_count == 0:


                repeat_pages += 1


                logger.info(
                    "第%s页全部为历史数据 连续无新增=%s",
                    page,
                    repeat_pages
                )


            else:


                repeat_pages = 0



            if repeat_pages >= stop_repeat_pages:


                logger.info(
                    "%s 连续%s页无新增评论，停止增量",
                    code,
                    stop_repeat_pages
                )


                break




    print(
        "评论完成:",
        total
    )


    logger.info(
        "%s 评论统计 新增=%s 已存在=%s 失败=%s",
        code,
        total,
        total_exist,
        total_fail
    )
