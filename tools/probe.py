"""Calibrate: inspect Common Crawl domain-ranks harmonic-centrality VALUES, and check they discriminate
genuine authorities from the webring-band .org domains in our finds."""
import zlib, requests
UA="Mozilla/5.0 (dropfinder probe)"
s=requests.Session(); s.headers["User-Agent"]=UA
rel=s.get("https://index.commoncrawl.org/graphinfo.json",timeout=30).json()[0]["id"]
url=f"https://data.commoncrawl.org/projects/hyperlinkgraph/{rel}/domain/{rel}-domain-ranks.txt.gz"
print("ranks file:",url)
targets={".".join(reversed(d.split("."))):d for d in
         ["google.com","bbc.co.uk","wikipedia.org","github.com",
          "macondo3.org","isgnweb.org","vecinosdellanes.org","stresemann-foundation.org",
          "moscowtimes.ru","australiandvd.net","erielightning.com"]}
found={}; total=0; buf=b""; firstrows=[]; hcvals=[]
dec=zlib.decompressobj(16+zlib.MAX_WBITS)
r=s.get(url,stream=True,timeout=(15,120))
for chunk in r.iter_content(1<<20):
    for ln in (buf+dec.decompress(chunk)).split(b"\n")[:-1] if False else []:
        pass
    data=buf+dec.decompress(chunk); lines=data.split(b"\n"); buf=lines.pop()
    for ln in lines:
        p=ln.split(b"\t")
        if len(p)<5 or not p[0][:1].isdigit(): continue
        if total<15: firstrows.append(ln.decode("utf-8","replace"))
        if total<300000:
            try: hcvals.append(float(p[1]))
            except: pass
        key=p[4].strip().decode("utf-8","replace")
        if key in targets:
            found[targets[key]]=(p[0].decode(),p[1].decode(),p[2].decode(),p[3].decode())
        total+=1
    if total>1500000 or (len(found)>=len(targets)): 
        if total>1500000: break
r.close()
print("\nFormat (hc_pos  hc_val  pr_pos  pr_val  host_rev):")
for x in firstrows[:8]: print("  ",x)
if hcvals:
    hcvals.sort()
    import statistics
    print(f"\nhc_val over first {len(hcvals):,}: min={hcvals[0]:.3f} p50={hcvals[len(hcvals)//2]:.3f} p90={hcvals[int(len(hcvals)*.9)]:.3f} max={hcvals[-1]:.3f}")
print("\nTarget domains (hc_pos, hc_val, pr_pos, pr_val):")
for d in targets.values():
    print(f"  {d:30} {found.get(d)}")
print("\nDONE, scanned",total)
