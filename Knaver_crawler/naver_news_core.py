# -*- coding:utf-8 -*-

import csv
import json
import random
import re
import time
import html
import logging
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from venv import logger

import requests
from naver_comment_core import save_comment
import urllib3

from bs4 import BeautifulSoup
from requests.adapters import HTTPAdapter

from naver_news_config import *

from naver_cache import (
    add_comment,
    claim_news
)


# ======================================================
# 新闻断点缓存
# ======================================================

NEWS_PROGRESS_FILE = OUTPUT_ROOT / "cache" / "news_progress.json"


# 新闻失败队列
FAILED_NEWS_FILE = OUTPUT_ROOT / "cache" / "failed_news.jsonl"

def save_failed_news(news, error):

    FAILED_NEWS_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    data = {
        "type": "news",
        "article_id": news.get("article_id", ""),
        "title": news.get("title", ""),
        "url": news.get("canonical", ""),
        "item": news,
        "error": str(error)
    }

    with FAILED_NEWS_FILE.open(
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




def load_news_progress():

    if not NEWS_PROGRESS_FILE.exists():
        return {}

    try:
        with NEWS_PROGRESS_FILE.open(
            "r",
            encoding="utf-8"
        ) as f:
            return json.load(f)

    except Exception:
        return {}


def save_news_progress(data):

    NEWS_PROGRESS_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    with NEWS_PROGRESS_FILE.open(
        "w",
        encoding="utf-8"
    ) as f:
        json.dump(
            data,
            f,
            ensure_ascii=False,
            indent=2
        )


urllib3.disable_warnings(
    urllib3.exceptions.InsecureRequestWarning
)


# ======================================================
# Logger
# ======================================================


def init_logger():

    OUTPUT_ROOT.mkdir(
        parents=True,
        exist_ok=True
    )


    logger = logging.getLogger(
        "naver_news"
    )

    logger.setLevel(
        logging.INFO
    )


    if logger.handlers:
        return logger


    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(message)s"
    )


    fh = logging.FileHandler(
        LOG_FILE,
        encoding="utf-8"
    )

    fh.setFormatter(
        formatter
    )


    sh = logging.StreamHandler()

    sh.setFormatter(
        formatter
    )


    logger.addHandler(fh)
    logger.addHandler(sh)


    return logger



LOGGER = init_logger()



# ======================================================
# Session
# ======================================================


def create_session():

    session = requests.Session()

    try:

        if PROXY_ENABLE:

            session.proxies.update(
                PROXIES
            )

            LOGGER.info(
                "使用代理 %s",
                PROXIES["https"]
            )

    except Exception as e:

        LOGGER.warning(
            "代理设置失败 %s",
            e
        )

    adapter = HTTPAdapter(
        pool_connections=HTTP_POOL_MAXSIZE,
        pool_maxsize=HTTP_POOL_MAXSIZE
    )

    session.mount(
        "https://",
        adapter
    )


    session.headers.update({

        "User-Agent":
            random.choice(USER_AGENTS),


        "Accept-Language":
            "ko-KR,ko;q=0.9",

    })


    return session



SESSION = create_session()



def sleep_random():

    time.sleep(
        random.uniform(
            REQUEST_DELAY_MIN,
            REQUEST_DELAY_MAX
        )
    )



def warmup():

    """
    初始化Naver Session

    必须按照浏览器顺序：

    首页
      ↓
    股票主页
      ↓
    新闻iframe

    否则新闻iframe可能返回空列表

    """

    try:


        headers = {

            "User-Agent":
                random.choice(
                    USER_AGENTS
                ),

            "Accept-Language":
                "ko-KR,ko;q=0.9",

        }



        # 1. 首页

        SESSION.get(

            NAVER_ROOT,

            headers=headers,

            timeout=REQUEST_TIMEOUT,

            verify=VERIFY_SSL

        )



        time.sleep(1)



        # 2. 股票主页

        SESSION.get(

            STOCK_MAIN_URL,

            params={

                "code":
                    "005930"

            },

            headers=headers,

            timeout=REQUEST_TIMEOUT,

            verify=VERIFY_SSL

        )


        time.sleep(1)



        LOGGER.info(
            "Naver Session初始化成功"
        )



    except Exception as e:


        LOGGER.warning(
            "Naver Session初始化失败: %s",
            e
        )
        return True



# ======================================================
# HTTP
# ======================================================


def get_html(
        url,
        params=None,
        referer=None
):


    headers = {


        "User-Agent":

            random.choice(
                USER_AGENTS
            ),


        "Accept":

            (
                "text/html,"
                "application/xhtml+xml,"
                "application/xml;q=0.9,"
                "*/*;q=0.8"
            ),


        "Accept-Language":

            "ko-KR,ko;q=0.9",


        "Connection":

            "keep-alive"

    }



    if referer:

        headers["Referer"] = referer



    for retry in range(3):


        try:


            response = SESSION.get(

                url,

                params=params,

                headers=headers,

                timeout=REQUEST_TIMEOUT,

                verify=VERIFY_SSL

            )



            # =========================
            # Naver 限流
            # =========================

            if response.status_code == 429:


                LOGGER.warning(

                    "429限流，跳过 %s",

                    url

                )


                return ""




            response.raise_for_status()



            # =========================
            # 编码
            # =========================


            final_url = response.url


            content_type = response.headers.get(

                "Content-Type",

                ""

            ).lower()



            if "n.news.naver.com" in final_url:


                response.encoding = "utf-8"


            elif "finance.naver.com" in final_url:


                response.encoding = "euc-kr"


            else:


                response.encoding = (

                    response.apparent_encoding

                )



            return response.text




        except requests.exceptions.HTTPError as e:


            LOGGER.warning(

                "HTTP错误 %s %s",

                url,

                e

            )


            return ""




        except Exception as e:


            LOGGER.warning(

                "请求失败 第%s次 %s %s",

                retry+1,

                url,

                e

            )


            time.sleep(

                random.randint(
                    5,
                    10
                )

            )



    return ""
# ======================================================
# 工具
# ======================================================


def clean_text(x):

    if not x:
        return ""

    x = html.unescape(
        x
    )

    x=x.replace(
        "\xa0",
        " "
    )


    x=re.sub(
        r"\s+",
        " ",
        x
    )

    return x.strip()



def safe_name(x):

    x=clean_text(x)

    x=re.sub(
        r'[\\/:*?"<>|]',
        "_",
        x
    )

    return x[:100]




# ======================================================
# 股票池
# ======================================================


def parse_stock_page(text):

    soup=BeautifulSoup(
        text,
        "lxml"
    )


    stocks=[]


    for a in soup.select(
        "a.tltle"
    ):


        href=a.get(
            "href",
            ""
        )


        m=re.search(
            r"code=(\d{6})",
            href
        )


        if not m:
            continue



        code=m.group(1)


        name=clean_text(
            a.text
        )


        stocks.append({

            "code":code,

            "name":name,

            "main_url":
                NAVER_ROOT+href


        })


    return stocks




def get_market_stocks(
        market,
        sosok
):


    all_stock=[]


    page=1


    while True:


        LOGGER.info(
            "%s 股票页 %s",
            market,
            page
        )


        text=get_html(

            MARKET_SUM_URL,

            params={

                "sosok":sosok,

                "page":page

            }

        )


        stocks=parse_stock_page(
            text
        )


        if not stocks:

            break



        all_stock.extend(
            stocks
        )


        # 页码判断
        if len(stocks)<10:

            break


        page+=1


        sleep_random()



    return all_stock




def save_stock_cache(
        stocks
):

    OUTPUT_ROOT.mkdir(
        parents=True,
        exist_ok=True
    )


    with STOCK_CACHE_FILE.open(
        "w",
        encoding="utf-8-sig",
        newline=""
    ) as f:


        writer=csv.DictWriter(

            f,

            fieldnames=[
                "code",
                "name",
                "main_url"
            ]

        )


        writer.writeheader()

        writer.writerows(
            stocks
        )




def load_stock_cache():


    if not STOCK_CACHE_FILE.exists():

        return None



    stocks=[]


    with STOCK_CACHE_FILE.open(
        encoding="utf-8-sig"
    ) as f:


        for row in csv.DictReader(f):

            stocks.append(row)


    return stocks




def get_all_stocks():


    cache=load_stock_cache()


    if cache:


        LOGGER.info(
            "读取股票缓存 %d",
            len(cache)
        )


        return cache[:MAX_STOCKS] if MAX_STOCKS else cache




    stocks=[]


    for market,sosok in MARKETS.items():


        stocks.extend(

            get_market_stocks(
                market,
                sosok
            )

        )


    save_stock_cache(
        stocks
    )


    LOGGER.info(
        "股票缓存完成 %d",
        len(stocks)
    )


    return stocks[:MAX_STOCKS] if MAX_STOCKS else stocks





# ======================================================
# 新闻列表
# ======================================================


def news_url(
        code,
        page
):

    return (

        STOCK_NEWS_URL

        +

        "?code={}&page={}&clusterId="

        .format(
            code,
            page
        )

    )





def parse_news_list(text, stock):

    soup = BeautifulSoup(
        text,
        "lxml"
    )


    result = []


    # 不依赖table class
    # 找所有新闻标题链接

    for a in soup.find_all(
        "a",
        href=True
    ):


        href = a["href"]


        # Naver Finance 新闻详情
        if (
            "news_read.naver"
            not in href
        ):
            continue



        title = clean_text(
            a.get_text(
                " ",
                strip=True
            )
        )


        if len(title) < 5:

            continue



        # 参数

        office = re.search(
            r"office_id=(\d+)",
            href
        )


        article = re.search(
            r"article_id=(\d+)",
            href
        )


        if not office or not article:

            continue



        office_id = office.group(1)

        article_id = article.group(1)



        # 找父tr

        tr = a.find_parent(
            "tr"
        )


        provider = ""

        date = ""



        if tr:


            info = tr.select_one(
                ".info"
            )


            date_node = tr.select_one(
                ".date"
            )


            if info:

                provider = clean_text(
                    info.text
                )


            if date_node:

                date = clean_text(
                    date_node.text
                )



        result.append({

            "code":
                stock["code"],


            "stock":
                stock["name"],


            "title":
                title,


            "url":
                NAVER_ROOT + href,


            "canonical":

            (
                "https://n.news.naver.com/"
                "mnews/article/"
                +
                office_id
                +
                "/"
                +
                article_id
            ),


            "office_id":
                office_id,


            "article_id":
                article_id,


            "provider":
                provider,


            "date":
                date,

        })



    # 去重

    unique = {}


    for x in result:

        unique[
            x["article_id"]
        ] = x



    return list(
        unique.values()
    )




# ======================================================
# 新闻正文
# ======================================================


def parse_article(news):
    """
    抓取并解析Naver新闻正文。

    返回：
    {
        "title": 标题,
        "body": 正文,
        "url": 正文URL,
        "provider": 媒体名称,
        "published_at": 发布时间,
        "journalist": 记者,
    }
    """

    article_html = get_html(
        news["canonical"],
        referer=news["url"],
    )

    soup = BeautifulSoup(
        article_html,
        "lxml",
    )

    # ----------------------------
    # 标题
    # ----------------------------
    title = ""

    title_selectors = [
        "#title_area span",
        "#title_area",
        "h2.media_end_head_headline",
        'meta[property="og:title"]',
    ]

    for selector in title_selectors:
        node = soup.select_one(selector)

        if not node:
            continue

        if node.name == "meta":
            title = clean_text(
                node.get("content", "")
            )
        else:
            title = clean_text(
                node.get_text(" ", strip=True)
            )

        if title:
            break

    if not title:
        title = news.get("title", "")

    # ----------------------------
    # 正文
    # ----------------------------
    body_node = None
    body_selector = ""

    body_selectors = [
        "#dic_area",
        "article#dic_area",
        "#newsct_article",
        "#articleBodyContents",
        "#articeBody",
        ".newsct_article",
        ".article_body",
    ]

    for selector in body_selectors:
        candidate = soup.select_one(selector)

        if candidate:
            body_node = candidate
            body_selector = selector
            break

    if body_node is None:
        raise RuntimeError(
            "没有找到新闻正文：{}".format(
                news["canonical"]
            )
        )

    # 删除正文中不需要的元素
    unwanted_selectors = [
        "script",
        "style",
        "iframe",
        "noscript",
        "button",
        ".end_photo_org",
        ".img_desc",
        ".media_end_head_autosummary",
        ".media_end_head_journalist",
        ".media_end_related",
        ".media_end_linked",
        ".copyright",
        ".reporter_area",
        ".journalistcard",
        ".promotion",
        ".article_footer",
    ]

    for selector in unwanted_selectors:
        for node in body_node.select(selector):
            node.decompose()

    # 保留换行
    for br in body_node.find_all("br"):
        br.replace_with("\n")

    for paragraph in body_node.find_all(
        ["p", "div", "section", "blockquote", "li"]
    ):
        paragraph.append("\n")

    body = body_node.get_text(
        "\n",
        strip=False,
    )

    body = html.unescape(body)
    body = body.replace("\xa0", " ")
    body = body.replace("\u200b", "")
    body = body.replace("\ufeff", "")
    body = re.sub(r"[ \t]+", " ", body)
    body = re.sub(r"\r\n?", "\n", body)
    body = re.sub(r"\n[ \t]+", "\n", body)
    body = re.sub(r"\n{3,}", "\n\n", body)
    body = body.strip()

    if len(body) < MIN_BODY_LENGTH:
        raise RuntimeError(
            "正文过短：长度={}，选择器={}，URL={}".format(
                len(body),
                body_selector,
                news["canonical"],
            )
        )

    # ----------------------------
    # 媒体名称
    # ----------------------------
    provider = ""

    logo_node = soup.select_one(
        ".media_end_head_top_logo img"
    )

    if logo_node:
        provider = clean_text(
            logo_node.get("alt", "")
        )

    if not provider:
        provider_node = soup.select_one(
            ".media_end_head_top_logo_text"
        )

        if provider_node:
            provider = clean_text(
                provider_node.get_text(
                    " ",
                    strip=True,
                )
            )

    # ----------------------------
    # 发布时间
    # ----------------------------
    published_at = ""

    date_node = soup.select_one(
        "span.media_end_head_info_datestamp_time"
    )

    if date_node:
        published_at = clean_text(
            date_node.get("data-date-time", "")
            or date_node.get_text(" ", strip=True)
        )

    # ----------------------------
    # 记者
    # ----------------------------
    journalist = ""

    journalist_node = soup.select_one(
        ".media_end_head_journalist_name, "
        ".byline_s, "
        ".journalistcard_summary_name"
    )

    if journalist_node:
        journalist = clean_text(
            journalist_node.get_text(
                " ",
                strip=True,
            )
        )

    return {
        "title": title,
        "body": body,
        "url": news["canonical"],
        "provider": provider,
        "published_at": published_at,
        "journalist": journalist,
        "body_selector": body_selector,
    }




# ======================================================
# 保存
# ======================================================


def save_news(
        news,
        article
):
    """
    保存单条新闻

    新目录结构:

    outputs/
        股票代码_股票名称/
            news/
                article_id.json

    JSON:
    {
        title:"",
        content:"",
        ...
    }

    不再生成txt文件
    """

    stock_dir_name = "{}_{}".format(
        news["code"],
        safe_name(news["stock"])
    )
    # stock_dir_name = "{}".format(
    #     news["code"]
    # )

    stock_dir = (
        OUTPUT_ROOT /
        stock_dir_name
    )

    stock_dir.mkdir(
        parents=True,
        exist_ok=True
    )


    news_dir = (
        stock_dir /
        "news"
    )


    news_dir.mkdir(
        parents=True,
        exist_ok=True
    )

    article_id = news.get(
        "article_id",
        ""
    )


    if not article_id:
        return False


    json_path = (
        news_dir /
        "{}.json".format(
            article_id
        )
    )

    # print(
    #     "DEBUG json_path:",
    #     json_path,
    #     "exists:",
    #     json_path.exists(),
    #     "is_file:",
    #     json_path.is_file(),
    #     "is_dir:",
    #     json_path.is_dir()
    # )

    # 已存在直接跳过
    if (
        SKIP_EXISTING
        and json_path.exists()
        and json_path.stat().st_size > 200
    ):
        return False



    data = {

        "stock_code":
            news.get("code",""),

        "stock_name":
            news.get("stock",""),

        "article_id":
            article_id,

        "office_id":
            news.get("office_id",""),

        "title":
            article.get(
                "title",
                news.get("title","")
            ),

        "content":
            article.get(
                "body",
                ""
            ),

        "provider":
            article.get(
                "provider",
                news.get("provider","")
            ),

        "journalist":
            article.get(
                "journalist",
                ""
            ),

        "published_at":
            article.get(
                "published_at",
                news.get("date","")
            ),

        "update_time":
            datetime.now().isoformat(
                timespec="seconds"
            ),

        "finance_url":
            news.get(
                "url",
                ""
            ),

        "article_url":
            article.get(
                "url",
                ""
            ),

        "body_selector":
            article.get(
                "body_selector",
                ""
            ),

        "content_length":
            len(
                article.get(
                    "body",
                    ""
                )
            )

    }



    tmp = json_path.with_suffix(
        ".json.tmp"
    )


    with tmp.open(
        "w",
        encoding="utf-8"
    ) as f:

        json.dump(
            data,
            f,
            ensure_ascii=False,
            indent=2
        )


    tmp.replace(
        json_path
    )


    return True



# ======================================================
# 单股票
# ======================================================

def crawl_stock_news(
        stock,
        mode="incremental"
):

    LOGGER.info(
        "开始 %s %s 模式=%s",
        stock["code"],
        stock["name"],
        mode
    )


    page = 1

    total = 0


    repeat_pages = 0


    while True:


        url = news_url(
            stock["code"],
            page
        )


        text = get_html(
            url,
            referer=stock["main_url"]
        )


        news_list = parse_news_list(
            text,
            stock
        )


        LOGGER.info(
            "%s 第%s页 新闻%d条",
            stock["code"],
            page,
            len(news_list)
        )


        if not news_list:

            break



        pending_news = []


        for n in news_list:

            article_id = n.get(
                "article_id"
            )

            if not claim_news(
                article_id
            ):

                LOGGER.info(
                    "缓存新闻 %s",
                    article_id
                )

                continue

            pending_news.append(
                n
            )


        new_count = 0


        def process_news(n):

            article_id = n.get(
                "article_id"
            )

            article = parse_article(
                n
            )

            saved = save_news(
                n,
                article
            )

            return saved


        workers = min(
            NEWS_WORKERS,
            max(
                1,
                len(pending_news)
            )
        )


        if pending_news:

            LOGGER.info(
                "%s 第%s页 并发抓取新闻正文 workers=%s 待处理=%s",
                stock["code"],
                page,
                workers,
                len(pending_news)
            )


            with ThreadPoolExecutor(
                max_workers=workers
            ) as executor:

                future_map = {
                    executor.submit(
                        process_news,
                        n
                    ): n
                    for n in pending_news
                }

                for future in as_completed(
                    future_map
                ):

                    n = future_map[future]

                    try:

                        if future.result():

                            total += 1

                            new_count += 1

                            LOGGER.info(
                                "保存 %s",
                                n["title"]
                            )

                    except Exception as e:

                        import traceback

                        save_failed_news(
                            n,
                            e
                        )

                        LOGGER.error(
                            "%s %s",
                            n.get("title"),
                            e
                        )

                        traceback.print_exc()



        # =====================
        # 增量停止判断
        # =====================

        if mode=="incremental":


            if new_count==0:

                repeat_pages += 1


            else:

                repeat_pages = 0



            if repeat_pages >= STOP_REPEAT_PAGES:


                LOGGER.info(
                    "连续%s页无新增新闻，停止",
                    STOP_REPEAT_PAGES
                )

                break



        page += 1



    LOGGER.info(
        "%s 新闻完成 新增%d",
        stock["code"],
        total
    )
