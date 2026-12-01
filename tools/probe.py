"""Feasibility probe for new high-authority backlink sources: are external project URLs extractable,
and are they dofollow? Each check is isolated."""
import json, re, time
from html.parser import HTMLParser
from urllib.parse import urlparse
import requests

UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36"
s = requests.Session(); s.headers.update({"User-Agent": UA, "Accept-Language": "en-GB,en;q=0.9"})
SOCIAL = re.compile(r"(twitter|x\.com|facebook|linkedin|t\.me|instagram|youtube|google|gstatic|doubleclick|w3\.org/\d)", re.I)

class A(HTMLParser):
    def __init__(s): super().__init__(); s.links=[]
    def handle_starttag(s,t,attrs):
        if t=="a":
            d=dict(attrs)
            if (d.get("href") or "").startswith("http"): s.links.append((d["href"],(d.get("rel") or "").lower()))

def host(u):
    h=(urlparse(u).hostname or "").lower(); return h[4:] if h.startswith("www.") else h

def anchorlinks(url, own_substr):
    r=s.get(url,timeout=40); p=A(); 
    try: p.feed(r.text)
    except Exception: pass
    ext=[(u,rel) for u,rel in p.links if own_substr not in host(u) and not SOCIAL.search(host(u))]
    follow=sum(1 for _,rel in ext if "nofollow" not in rel and "ugc" not in rel and "sponsored" not in rel)
    return r.status_code, len(r.text), ext, follow

def check(name, fn):
    try: fn()
    except Exception as e: print(f"\n### {name}: ERROR {type(e).__name__}: {e}")

def libguides():
    print("\n### LibGuides (curated .edu/libguides link lists)")
    for u in ["https://libguides.com/", "https://community.libguides.com/", 
              "https://guides.library.harvard.edu/", "https://libguides.mit.edu/"]:
        try:
            code,sz,ext,follow=anchorlinks(u,"libguides")
            doms=sorted({host(x) for x,_ in ext})[:10]
            print(f"  {u} {code} {sz}B ext={len(ext)} dofollow={follow}  e.g. {doms[:6]}")
        except Exception as e: print(f"  {u} ERR {type(e).__name__}")

def openalex():
    print("\n### OpenAlex (open scholarly graph)")
    j=s.get("https://api.openalex.org/works",params={"per_page":5,"filter":"has_doi:true"},timeout=40).json()
    w=j.get("results",[{}])[0]
    print("  work keys:", list(w.keys())[:20])
    for k in ("primary_location","best_oa_location"):
        loc=w.get(k) or {}; print(f"  {k}.landing_page_url:", loc.get("landing_page_url"))
    # do works expose external resource URLs? check 'referenced_works' are OpenAlex IDs (not URLs) and any url fields
    urls=[v for k,v in w.items() if isinstance(v,str) and v.startswith("http")]
    print("  top-level url fields:", urls[:6])

def nih():
    print("\n### NIH RePORTER (grant DB)")
    r=s.post("https://api.reporter.nih.gov/v2/projects/search",
             json={"criteria":{"fiscal_years":[2010]},"limit":3,"offset":0},timeout=40)
    j=r.json(); res=j.get("results",[{}])
    if res: print("  fields:", [k for k in res[0].keys() if "url" in k.lower() or "site" in k.lower() or "org" in k.lower()][:15])
    print("  sample org/url:", {k:res[0].get(k) for k in ("organization","project_detail_url") if res[0].get(k)} if res else None)

def ukri():
    print("\n### UKRI Gateway to Research (grant DB)")
    r=s.get("https://gtr.ukri.org/gtr/api/projects",headers={"Accept":"application/vnd.rcuk.gtr.json-v7"},
            params={"s":5,"p":1},timeout=40); j=r.json()
    projs=j.get("project",[{}])
    if projs:
        p0=projs[0]; print("  keys:", list(p0.keys())[:20])
        print("  identifiers/urls:", [v for k,v in p0.items() if isinstance(v,str) and v.startswith("http")][:6])

def propublica():
    print("\n### ProPublica Nonprofit Explorer (990s / charities)")
    j=s.get("https://projects.propublica.org/nonprofits/api/v2/search.json",params={"q":"foundation"},timeout=40).json()
    orgs=j.get("organizations",[{}])
    if orgs: print("  org keys:", list(orgs[0].keys())[:25])
    # detail for one org - does it carry a website?
    ein=orgs[0].get("ein") if orgs else None
    if ein:
        d=s.get(f"https://projects.propublica.org/nonprofits/api/v2/organizations/{ein}.json",timeout=40).json()
        o=d.get("organization",{})
        print("  detail website field:", {k:o.get(k) for k in o if "web" in k.lower() or "url" in k.lower()})

def rfc():
    print("\n### RFC references (ietf.org)")
    code,sz,ext,follow=anchorlinks("https://www.rfc-editor.org/rfc/rfc2616.html","rfc-editor")
    print(f"  rfc2616 {code} ext={len(ext)} dofollow={follow} e.g. {[host(x) for x,_ in ext][:6]}")

check("LibGuides",libguides); check("OpenAlex",openalex); check("NIH",nih)
check("UKRI",ukri); check("ProPublica",propublica); check("RFC",rfc)
print("\nDONE")
