import requests
from bs4 import BeautifulSoup


code="005930"


url=(
"https://finance.naver.com/item/board.naver?"
"code={}&page=1"
.format(code)
)


headers={

"User-Agent":
"Mozilla/5.0",

"Referer":
"https://finance.naver.com/item/main.naver?code="+code

}


s=requests.Session()


r=s.get(
    url,
    headers=headers,
    verify=False
)


r.encoding="utf-8"


print(
"状态:",
r.status_code
)


print(
"长度:",
len(r.text)
)


with open(
"board_debug.html",
"w",
encoding="utf-8"
) as f:

    f.write(r.text)



soup=BeautifulSoup(
r.text,
"lxml"
)



print(
"评论标题数量:",
len(
soup.select(
"td.title a"
)
)
)


for a in soup.select(
"td.title a"
)[:10]:

    print(
        a.text.strip()
    )

    print(
        a.get("href")
    )