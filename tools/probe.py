"""Probe GDELT Global Frontpage Graph (GFG): does it give outbound links from news frontpages we can mine?"""
import gzip, io, re, collections
from urllib.parse import urlparse
import requests
UA="Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36"
s=requests.Session(); s.headers["User-Agent"]=UA
def host(u):
    h=(urlparse(u).hostname or "").lower(); return h[4:] if h.startswith("www.") else h
# find a recent GFG file
for idx in ["http://data.gdeltproject.org/gdeltv3/gfg/masterfilelist.txt",
            "http://data.gdeltproject.org/gdeltv3/gfg/MASTERFILELIST.TXT"]:
    try:
        t=s.get(idx,timeout=40).text
        urls=re.findall(r"http://data\.gdeltproject\.org/gdeltv3/gfg/\S+\.gz", t)
        print(f"masterlist {idx}: {len(urls)} files; last: {urls[-1] if urls else None}")
        if urls: gfg=urls[-1]; break
    except Exception as e:
        print("masterlist err", type(e).__name__)
else:
    gfg=None
if gfg:
    r=s.get(gfg,timeout=60)
    raw=gzip.decompress(r.content) if gfg.endswith(".gz") else r.content
    lines=raw.decode("utf-8","replace").splitlines()
    print(f"\nGFG file {gfg}\n  {len(lines)} rows; first row cols:")
    print("  ", lines[0].split("\t")[:8] if lines else None)
    # find the ToLinkURL column: columns with http
    cnt=collections.Counter(); samples=[]
    for ln in lines[:20000]:
        cols=ln.split("\t")
        for c in cols:
            if c.startswith("http"):
                d=host(c)
                if d and not re.search(r"(gdelt|google|facebook|twitter|youtube|instagram)",d):
                    cnt[d]+=1
    print(f"\n  distinct external domains (first 20k rows): {len(cnt)}")
    print("  top linked:", cnt.most_common(12))
print("\nDONE")
