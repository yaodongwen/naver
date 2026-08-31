from urllib.parse import urljoin, urlparse, parse_qs

from bs4 import BeautifulSoup


def parse_next_pages(
    html_text: str,
    current_url: str,
):
    """
    解析Naver Research分页

    返回:
        [
          1,
          2,
          3
        ]
    """

    soup = BeautifulSoup(
        html_text,
        "lxml",
    )


    pages = set()


    for a in soup.select(
        "div.paging a"
    ):

        href = a.get(
            "href"
        )

        if not href:
            continue


        url = urljoin(
            current_url,
            href,
        )


        qs = parse_qs(
            urlparse(url).query
        )


        if "page" in qs:

            try:

                page = int(
                    qs["page"][0]
                )

                pages.add(page)

            except:

                pass


    return sorted(
        pages
    )