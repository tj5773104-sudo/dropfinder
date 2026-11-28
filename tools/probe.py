"""One-off probe: are the dead-coin graveyard sites scrapable, and do they list coins WITH their old website URLs?"""
import re, requests
from urllib.parse import urlparse
UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36"
s = requests.Session(); s.headers.update({"User-Agent": UA, "Accept-Language": "en-GB,en;q=0.9"})
URLS = [
    "https://deadcoins.com/robots.txt",
    "https://deadcoins.com/",
    "https://www.coinopsy.com/robots.txt",
    "https://www.coinopsy.com/dead-coins/",
    "https://www.coinopsy.com/dead-coins/all/",
    "https://99bitcoins.com/deadcoins/",
]
SOCIAL = re.compile(r"(twitter|x\.com|facebook|t\.me|telegram|reddit|github|medium|youtube|discord|bitcointalk)", re.I)
for u in URLS:
    try:
        r = s.get(u, timeout=40)
        body = r.text
        if u.endswith("robots.txt"):
            print(f"== {u} {r.status_code}\n   {body[:400].strip()}")
            continue
        hrefs = re.findall(r'href="(https?://[^"]+)"', body)
        own = urlparse(u).hostname.replace("www.", "")
        ext = [h for h in hrefs if own.split(".")[0] not in (urlparse(h).hostname or "") and not SOCIAL.search(h)]
        # rows / coin entries as a server-render signal
        rows = len(re.findall(r"<tr[ >]", body)) + len(re.findall(r'class="[^"]*coin', body, re.I))
        names = re.findall(r"<t[dh][^>]*>([A-Za-z0-9 .\-]{2,30})</t[dh]>", body)
        print(f"== {u} {r.status_code} {len(body):,}B  ext-links={len(ext)} table-rows~={rows} "
              f"{'JS-ONLY?' if len(body) < 4000 or rows == 0 else 'server-rendered'}")
        print(f"   sample ext: {ext[:6]}")
        print(f"   sample cells: {names[:8]}")
    except Exception as e:
        print(f"== {u} ERROR {type(e).__name__}: {e}")
