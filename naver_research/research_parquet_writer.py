#!/usr/bin/env python3
# -*- coding: utf-8 -*-


"""
Naver Research JSON -> Parquet Writer

功能：

1.
扫描 research_spool/raw


2.
转换 parquet


3.
按照：

report_type
year
month
day

分区保存


4.
生成文件hash


5.
生成metadata


"""


from pathlib import Path
from datetime import datetime, timezone

import json
import hashlib
import uuid
import logging


import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq



# ======================================================
# 配置
# ======================================================


BASE_DIR = Path(__file__).resolve().parent


RAW_ROOT = (
    BASE_DIR
    /
    "research_spool"
    /
    "raw"
)


WAREHOUSE_ROOT = (
    BASE_DIR
    /
    "warehouse"
    /
    "research"
)



REPORT_TYPES = [
    "market",
    "invest",
    "company",
    "industry",
    "economy",
    "debenture",
]



SCHEMA_VERSION = 2



# ======================================================
# logging
# ======================================================


logging.basicConfig(
    level=logging.INFO,

    format=
    "%(asctime)s | %(levelname)s | %(message)s"
)


LOGGER = logging.getLogger(
    "research_parquet_writer"
)



# ======================================================
# 工具函数
# ======================================================


def sha256_file(path: Path):

    h = hashlib.sha256()

    with path.open(
        "rb"
    ) as f:

        while True:

            chunk = f.read(
                1024 * 1024
            )

            if not chunk:
                break

            h.update(chunk)


    return h.hexdigest()



def load_json(path: Path):

    with path.open(
        "r",
        encoding="utf-8"
    ) as f:

        return json.load(f)



def normalize_record(
    data: dict
):

    """
    统一schema

    不存在字段补None
    """

    fields = [

        "report_type",
        "report_id",

        "title",

        "securities_company",
        "analyst",

        "published_date",

        "views",

        "stock_code",
        "stock_name",

        "classification",

        "investment_opinion",

        "target_price",
        "target_price_text",


        "content",


        "list_url",
        "detail_url",


        "pdf_url",
        "pdf_path",


        "crawl_time",


    ]


    result = {}


    for field in fields:

        result[field] = (
            data.get(field)
        )


    result[
        "schema_version"
    ] = (
        data.get(
            "schema_version",
            SCHEMA_VERSION
        )
    )


    return result



def parse_date(
    value
):

    """
    日期解析
    """

    if not value:

        return None


    try:

        return datetime.strptime(
            value,
            "%Y-%m-%d"
        )

    except:

        return None



# ======================================================
# 核心转换
# ======================================================


def collect_json_files(
    report_type
):

    root = (
        RAW_ROOT
        /
        report_type
    )


    if not root.exists():

        return []


    return list(
        root.rglob(
            "*.json"
        )
    )



def write_partition(
    report_type,
    records
):


    if not records:

        return None



    df = pd.DataFrame(
        records
    )


    # --------------------------
    # 日期分区
    # --------------------------

    first_date = None


    for r in records:

        if r.get(
            "published_date"
        ):

            first_date = parse_date(
                r["published_date"]
            )

            break


    if first_date is None:

        first_date = datetime.now()



    year = first_date.year
    month = first_date.month
    day = first_date.day



    output_dir = (

        WAREHOUSE_ROOT

        /

        report_type

        /

        f"year={year}"

        /

        f"month={month:02d}"

        /

        f"day={day:02d}"

    )


    output_dir.mkdir(
        parents=True,
        exist_ok=True
    )



    filename = (

        "part-"

        +

        datetime.now(
            timezone.utc
        )
        .strftime(
            "%Y%m%dT%H%M%SZ"
        )

        +

        "-"

        +

        uuid.uuid4()
        .hex[:12]

        +

        ".parquet"

    )


    parquet_path = (
        output_dir
        /
        filename
    )



    table = pa.Table.from_pandas(
        df,
        preserve_index=False
    )


    pq.write_table(
        table,
        parquet_path,
        compression="snappy"
    )



    checksum = sha256_file(
        parquet_path
    )



    metadata = {

        "report_type":
            report_type,

        "path":
            str(parquet_path),


        "records":
            len(records),


        "size":
            parquet_path.stat()
            .st_size,


        "sha256":
            checksum,


        "created_at":
            datetime.now(
                timezone.utc
            )
            .isoformat(),


    }



    meta_path = (
        parquet_path
        .with_suffix(
            ".meta.json"
        )
    )


    with meta_path.open(
        "w",
        encoding="utf-8"
    ) as f:

        json.dump(
            metadata,
            f,
            ensure_ascii=False,
            indent=2
        )



    LOGGER.info(
        "%s 写入完成 %s 条 -> %s",

        report_type,

        len(records),

        parquet_path

    )



    return parquet_path



# ======================================================
# 主流程
# ======================================================


def build_report_type(
    report_type
):


    files = collect_json_files(
        report_type
    )


    LOGGER.info(
        "%s JSON数量=%s",

        report_type,

        len(files)

    )


    records = []


    for file in files:


        try:

            data = load_json(
                file
            )


            records.append(
                normalize_record(
                    data
                )
            )


        except Exception as e:


            LOGGER.error(
                "读取失败 %s %s",
                file,
                e
            )



    if not records:

        return None



    return write_partition(
        report_type,
        records
    )



def main():

    LOGGER.info(
        "="*80
    )

    LOGGER.info(
        "开始 Research JSON -> Parquet"
    )


    WAREHOUSE_ROOT.mkdir(
        parents=True,
        exist_ok=True
    )


    total = 0



    for report_type in REPORT_TYPES:


        result = build_report_type(
            report_type
        )


        if result:

            total += 1



    LOGGER.info(
        "完成，共生成 %s 个 parquet",

        total

    )



if __name__ == "__main__":

    main()