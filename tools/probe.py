"""Probe extension/app stores as backlink sources: do they expose developer homepage URLs, dofollow, scrapable?"""
import json, re, time
from html.parser import HTMLParser
from urllib.parse import urlparse
import requests
UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36"
s = requests.Session(); s.headers.update({"User-Agent": UA, "Accept-Language":"en-GB,en;q=0.9"})

class A(HTMLParser):
    def __init__(s): super().__init__(); s.links=[]
    def handle_starttag(s,t,attrs):
        if t=="a":
            d=dict(attrs)
            if (d.get("href") or "").startswith("http"): s.links.append((d["href"],(d.get("rel") or "").lower()))

def check(name, fn):
    try: fn()
    except Exception as e: print(f"\n### {name}: ERROR {type(e).__name__}: {e}")

def amo():
    print("\n### Firefox AMO (addons.mozilla.org) — API")
    j=s.get("https://addons.mozilla.org/api/v5/addons/search/",
            params={"page_size":25,"sort":"created","app":"firefox","type":"extension"},timeout=40).json()
    res=j.get("results",[])
    withhp=[r for r in res if (r.get("homepage") or {}).get("url")]
    print(f"  {len(res)} add-ons, {len(withhp)} with a homepage URL")
    for r in withhp[:6]:
        hp=r["homepage"]["url"]; 
        if isinstance(hp,dict): hp=list(hp.values())[0]
        print(f"    {r.get('slug')}: {hp}")
    # total catalog size
    print("  total extensions in catalog:", j.get("count"))
    # check a listing page for rel on the homepage link
    if withhp:
        slug=withhp[0]["slug"]
        r=s.get(f"https://addons.mozilla.org/en-US/firefox/addon/{slug}/",timeout=40)
        p=A(); p.feed(r.text)
        ext=[(u,rel) for u,rel in p.links if "mozilla" not in (urlparse(u).hostname or "") and "firefox" not in (urlparse(u).hostname or "")]
        print(f"  listing page {r.status_code}: {len(ext)} external links; sample rel: {[(urlparse(u).hostname,rel or '-') for u,rel in ext[:5]]}")

def vscode():
    print("\n### VS Code Marketplace — API")
    body={"filters":[{"criteria":[{"filterType":8,"value":"Microsoft.VisualStudio.Code"}],"pageSize":20,"pageNumber":1}],
          "flags":0x100|0x2}
    r=s.post("https://marketplace.visualstudio.com/_apis/public/gallery/extensionquery",
             headers={"Accept":"application/json;api-version=3.0-preview.1","Content-Type":"application/json"},
             json=body,timeout=40)
    try:
        exts=r.json()["results"][0]["extensions"]
    except Exception:
        print("  status",r.status_code,"body",r.text[:120]); return
    n=0
    for e in exts:
        props={p.get("key"):p.get("value") for p in (e.get("versions",[{}])[0].get("properties") or [])}
        url=props.get("Microsoft.VisualStudio.Services.Links.Learn") or props.get("Microsoft.VisualStudio.Services.Links.Source")
        if url: n+=1
    print(f"  {len(exts)} extensions, {n} with a learn/source URL; sample:",
          [ (e.get("displayName"), ({p['key'].split('.')[-1]:p['value'] for p in (e.get('versions',[{}])[0].get('properties') or []) if 'Links' in p['key']})) for e in exts[:3]])

def chrome():
    print("\n### Chrome Web Store — scrapability")
    r=s.get("https://chromewebstore.google.com/detail/ublock-origin/cjpalhdlnbpafiamejdnhcphjbkeiagm",timeout=40)
    has_dev_link = bool(re.search(r'href="https?://(?!chrome|google|gstatic)', r.text))
    print(f"  status {r.status_code}, {len(r.text)}B, external dev link in raw HTML: {has_dev_link} ({'JS-only' if len(r.text)<60000 or not has_dev_link else 'maybe'})")

check("AMO",amo); check("VSCode",vscode); check("Chrome",chrome)
print("\nDONE")
