# -*- coding:utf-8 -*-

import requests
from bs4 import BeautifulSoup
import urllib3


urllib3.disable_warnings()


def test(code):


    session=requests.Session()


    headers={

        "User-Agent":
        (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 "
        "(KHTML, like Gecko) "
        "Chrome/126.0 Safari/537.36"
        ),


        "Accept-Language":
        "ko-KR,ko;q=0.9",


    }


    # 1. 访问首页

    r=session.get(

        "https://finance.naver.com",

        headers=headers,

        verify=False,

        timeout=20

    )


    print(
        "首页:",
        r.status_code
    )



    # 2. 访问股票主页

    stock_url=(

        "https://finance.naver.com/item/main.naver?"

        "code={}"

        .format(code)

    )


    r=session.get(

        stock_url,

        headers=headers,

        verify=False,

        timeout=20

    )


    print(
        "股票主页:",
        r.status_code,
        len(r.text)
    )



    # 3. 新闻iframe

    news_url=(

        "https://finance.naver.com/item/news_news.naver?"

        "code={}&page=1&clusterId="

        .format(code)

    )



    r=session.get(

        news_url,

        headers={

            **headers,

            "Referer":
            stock_url

        },

        verify=False,

        timeout=20

    )


    r.encoding="euc-kr"



    print(
        "新闻:",
        r.status_code,
        len(r.text)
    )



    # 保存HTML

    with open(

        "news_{}.html".format(code),

        "w",

        encoding="utf-8"

    ) as f:

        f.write(r.text)



    soup=BeautifulSoup(

        r.text,

        "lxml"

    )


    print("\n新闻列表:")


    for a in soup.select(
        "td.title a.tit"
    ):

        print(
            a.text.strip()
        )

        print(
            a["href"]
        )



if __name__=="__main__":


    # 先测试三星

    test(
        "005930"
    )


    print("\n================")


    # 再测试SK

    test(
        "005930"
    )