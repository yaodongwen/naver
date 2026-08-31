import requests
from bs4 import BeautifulSoup
import json


url="https://m.stock.naver.com/pc/domestic/stock/005930/discussion/427059805"


headers={
    "User-Agent":
    "Mozilla/5.0"
}


r=requests.get(
    url,
    headers=headers,
    verify=False
)


r.encoding="utf-8"


soup=BeautifulSoup(
    r.text,
    "lxml"
)


node=soup.select_one(
    "#__NEXT_DATA__"
)


print(
    "NEXT:",
    bool(node)
)


if node:

    data=json.loads(
        node.text
    )


    print(
        data.keys()
    )


    with open(
        "next.json",
        "w",
        encoding="utf-8"
    ) as f:

        json.dump(
            data,
            f,
            ensure_ascii=False,
            indent=2
        )
