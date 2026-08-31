# -*- coding:utf-8 -*-

"""
Naver 股票新闻/评论 JSON -> Parquet 数据集

输入:

outputs/
    股票/
        news/
            *.json

        comments/
            *.json


输出:

dataset/

    stock_news.parquet

    stock_comments.parquet


"""

import json
import logging
from pathlib import Path

import pandas as pd
from tqdm import tqdm

from naver_news_config import OUTPUT_ROOT



# =====================================================
# 配置
# =====================================================


INPUT_ROOT = OUTPUT_ROOT


DATASET_ROOT = Path(
    OUTPUT_ROOT /
    "./dataset"
)


NEWS_OUTPUT = (
    DATASET_ROOT /
    "stock_news.parquet"
)


COMMENT_OUTPUT = (
    DATASET_ROOT /
    "stock_comments.parquet"
)


SEEN_ID_ROOT = (
    DATASET_ROOT /
    "seen_ids"
)


NEWS_SEEN_OUTPUT = (
    SEEN_ID_ROOT /
    "news_seen.parquet"
)


COMMENT_SEEN_OUTPUT = (
    SEEN_ID_ROOT /
    "comment_seen.parquet"
)



DATASET_ROOT.mkdir(
    parents=True,
    exist_ok=True
)


SEEN_ID_ROOT.mkdir(
    parents=True,
    exist_ok=True
)



logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)


LOGGER = logging.getLogger(
    __name__
)



# =====================================================
# 工具
# =====================================================


def safe_load_json(path):

    try:

        with open(
            path,
            "r",
            encoding="utf-8"
        ) as f:

            return json.load(f)


    except Exception as e:

        LOGGER.warning(
            "读取失败 %s %s",
            path,
            e
        )

        return None





def parse_stock_folder(folder):

    """
    005930_삼성전자

    返回:

    code
    name

    """

    name = folder.name


    if "_" not in name:

        return (
            "",
            name
        )


    code, stock_name = name.split(
        "_",
        1
    )


    return (
        code,
        stock_name
    )





# =====================================================
# 新闻转换
# =====================================================


def build_news_dataset():

    LOGGER.info(
        "开始读取新闻"
    )


    rows=[]


    stock_dirs=[

        x for x in INPUT_ROOT.iterdir()

        if x.is_dir()

    ]



    for stock_dir in tqdm(
        stock_dirs
    ):


        news_dir = (
            stock_dir /
            "news"
        )


        if not news_dir.exists():

            continue



        code, name = parse_stock_folder(
            stock_dir
        )



        for file in news_dir.glob(
            "*.json"
        ):


            data = safe_load_json(
                file
            )


            if not data:

                continue



            row={

                "code":
                    code,


                "stock_name":
                    name,


                "article_id":
                    data.get(
                        "article_id",
                        ""
                    ),


                "title":
                    data.get(
                        "title",
                        ""
                    ),


                "content":
                    data.get(
                        "content",
                        ""
                    ),


                "date":
                    data.get(
                        "date",
                        ""
                    ),


                "update_time":
                    data.get(
                        "update_time",
                        ""
                    ),


                "office":
                    data.get(
                        "office",
                        ""
                    ),


                "url":
                    data.get(
                        "url",
                        ""
                    ),


                "file":
                    str(file)

            }


            rows.append(
                row
            )



    df=pd.DataFrame(
        rows
    )



    LOGGER.info(
        "新闻数量 %d",
        len(df)
    )


    df.to_parquet(
        NEWS_OUTPUT,
        index=False
    )


    if len(df):

        seen_df = (
            df[
                [
                    "article_id",
                    "code",
                ]
            ]
            .dropna()
            .drop_duplicates()
        )

    else:

        seen_df = pd.DataFrame(
            columns=[
                "article_id",
                "code",
            ]
        )


    seen_df.to_parquet(
        NEWS_SEEN_OUTPUT,
        index=False
    )


    LOGGER.info(
        "保存 %s",
        NEWS_OUTPUT
    )

    LOGGER.info(
        "保存 %s",
        NEWS_SEEN_OUTPUT
    )



    return df






# =====================================================
# 评论转换
# =====================================================


def build_comment_dataset():


    LOGGER.info(
        "开始读取评论"
    )


    rows=[]


    stock_dirs=[

        x for x in INPUT_ROOT.iterdir()

        if x.is_dir()

    ]



    for stock_dir in tqdm(
        stock_dirs
    ):


        comment_dir=(

            stock_dir /

            "comments"

        )


        if not comment_dir.exists():

            continue



        code,name=parse_stock_folder(
            stock_dir
        )



        for file in comment_dir.glob(
            "*.json"
        ):


            data=safe_load_json(
                file
            )


            if not data:

                continue



            row={


                "code":

                    code,


                "stock_name":

                    name,


                "nid":

                    data.get(
                        "nid",
                        ""
                    ),


                "title":

                    data.get(
                        "title",
                        ""
                    ),



                "content":

                    data.get(
                        "content",
                        ""
                    ),



                "author":

                    data.get(
                        "author",
                        data.get(
                            "nickname",
                            ""
                        )
                    ),



                "written_at":

                    data.get(
                        "written_at",
                        ""
                    ),


                "update_time":

                    data.get(
                        "update_time",
                        ""
                    ),



                "views":

                    data.get(
                        "views",
                        data.get(
                            "view_count",
                            0
                        )
                    ),



                "recommend":

                    data.get(
                        "recommend",
                        data.get(
                            "recommend_count",
                            0
                        )
                    ),



                "dislike":

                    data.get(
                        "dislike",
                        data.get(
                            "not_recommend_count",
                            0
                        )
                    ),



                "file":

                    str(file)

            }


            rows.append(
                row
            )



    df=pd.DataFrame(
        rows
    )


    LOGGER.info(
        "评论数量 %d",
        len(df)
    )


    df.to_parquet(
        COMMENT_OUTPUT,
        index=False
    )


    if len(df):

        seen_df = (
            df[
                [
                    "code",
                    "nid",
                ]
            ]
            .dropna()
            .drop_duplicates()
        )

        seen_df["cache_key"] = (
            seen_df["code"].astype(str)
            + ":"
            + seen_df["nid"].astype(str)
        )

    else:

        seen_df = pd.DataFrame(
            columns=[
                "code",
                "nid",
                "cache_key",
            ]
        )


    seen_df.to_parquet(
        COMMENT_SEEN_OUTPUT,
        index=False
    )


    LOGGER.info(
        "保存 %s",
        COMMENT_OUTPUT
    )

    LOGGER.info(
        "保存 %s",
        COMMENT_SEEN_OUTPUT
    )



    return df





# =====================================================
# 主程序
# =====================================================


if __name__=="__main__":


    news_df = build_news_dataset()


    comment_df = build_comment_dataset()



    print(
        "\n======================"
    )


    print(
        "新闻:",
        len(news_df)
    )


    print(
        "评论:",
        len(comment_df)
    )


    print(
        "======================"
    )
