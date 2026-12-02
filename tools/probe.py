"""Verify the fixed LibGuides enumeration works against the real Common Crawl index."""
import random, sys
sys.path.insert(0, ".")
import dropfinder as df

pages = df.libguide_pages(30, rng=random.Random(7), log=print)
print(f"\nGOT {len(pages)} guide pages. Samples:")
for u in pages[:8]:
    print("  ", u)
if pages:
    c = df.Crawler(delay=0.5)
    links = df.libguides_links(12, crawler=c, rng=random.Random(7), log=print)
    doms = {}
    for r in links:
        doms.setdefault(r["target_domain"], r["follow"])
    print(f"\n{len(links)} external links, {len(doms)} unique domains. Dofollow sample:")
    for d, f in list(doms.items())[:15]:
        print(f"  {d} [{f}]")
