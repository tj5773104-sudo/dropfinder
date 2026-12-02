#!/usr/bin/env python3
"""Dedicated Common Crawl authority pass.

The normal hunt can only give the authority lookup whatever time is left at the
end of a run, which is never enough to stream the multi-GB ranks file to the end
(it is sorted by centrality, so a short read only ever sees the big live sites).
This job does nothing else: it streams the ranks file once, to completion, and
fills in PageRank-value authority for every tracked domain that still lacks one.
"""
import json
import os
import sys
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dropfinder as df  # noqa: E402

DATA = os.environ.get("DATA_PATH", "data/candidates.json")
MAX_SECONDS = int(os.environ.get("MAX_SECONDS", "5400"))  # 90 min; whole-file stream is I/O bound


def log(m):
    print(m, flush=True)


def main():
    t0 = time.time()
    with open(DATA) as f:
        data = json.load(f)
    rows = data["domains"]

    need = [d for d, r in rows.items()
            if r.get("status") != "TAKEN" and not (r.get("cc_prval") or 0) > 0]
    have = sum(1 for r in rows.values() if (r.get("cc_prval") or 0) > 0)
    log(f"{len(rows):,} tracked domains; {have:,} already have a PageRank value; "
        f"looking up {len(need):,}.")
    if not need:
        log("Nothing to look up.")
        return

    prog = {}
    found = df.cc_web_ranks(need, log=log, progress=prog, max_seconds=MAX_SECONDS)
    for d, inf in found.items():
        rows[d].update(inf)

    complete = bool(prog.get("complete"))
    if complete:
        # read the whole file: anything still missing simply has no links in the graph
        for d in need:
            rows[d].setdefault("cc_rank", "")
            rows[d].setdefault("cc_prval", 0.0)
        log("Streamed the full ranks file; unranked domains marked as having no graph links.")
    else:
        log(f"Stream stopped after {prog.get('rows', 0):,} ranks (not complete) - "
            f"remaining domains will be retried on the next pass.")

    # recompute authority for everything: PageRank value preferred, harmonic rank as fallback
    for r in rows.values():
        if (r.get("cc_prval") or 0) > 0:
            r["cc_authority"] = df.pr_authority(r["cc_prval"])
        elif str(r.get("cc_rank") or "").isdigit():
            r["cc_authority"] = df.cc_authority(int(r["cc_rank"]))

    now_have = sum(1 for r in rows.values() if (r.get("cc_prval") or 0) > 0)
    standouts = sorted((r for r in rows.values()
                        if (r.get("cc_prval") or 0) > 0
                        and r.get("status") in ("AVAILABLE", "LIKELY_AVAILABLE", "PENDING_DELETE",
                                                 "REDEMPTION", "EXPIRED_GRACE")),
                       key=lambda r: -(r.get("cc_authority") or 0))[:10]
    log(f"PageRank values now on {now_have:,} domains (was {have:,}; found {len(found):,} this pass).")
    log("Top registrable by authority:")
    for r in standouts:
        log(f"  {r['cc_authority']:>4}  {r['domain']}  [{r.get('status')}]")

    data["updated"] = datetime.now(timezone.utc).isoformat()
    with open(DATA, "w") as f:
        json.dump(data, f, separators=(",", ":"))
    log(f"Wrote {DATA} in {int(time.time() - t0)}s.")


if __name__ == "__main__":
    main()
