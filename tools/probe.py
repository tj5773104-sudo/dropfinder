import random, sys
sys.path.insert(0, ".")
import dropfinder as df
c = df.Crawler(delay=0.6)
links = df.libguides_links(60, crawler=c, rng=random.Random(5), log=print)
doms = {}
for r in links:
    doms.setdefault(r["target_domain"], r["follow"])
print(f"\nTOTAL {len(links)} external links, {len(doms)} unique domains")
print("Dofollow:", sum(1 for f in doms.values() if f == "dofollow"), "/", len(doms))
for d, f in list(doms.items())[:25]:
    print(f"  {d} [{f}]")
