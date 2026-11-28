# DropFinder — hosting handoff

A lightweight Flask app (expired/available domain finder). Host **only the web app** here; the
data-gathering jobs stay on GitHub Actions, so this box stays cheap and low-footprint.

## What to run
- **Repo:** https://github.com/tj5773104-sudo/dropfinder (public)
- **It's Dockerised** (Python 3.12, gunicorn, listens on `$PORT`, default 8000).
- Easiest: from `deploy/`, `ADMIN_TOKEN=<secret> docker compose up -d --build`
  (or build the repo's Dockerfile and run it yourself).
- **Reverse proxy** the chosen subdomain to `127.0.0.1:8000` — see `deploy/dropfinder.nginx`
  (edit the `server_name` if the subdomain isn't `find.121212.fun`), then add TLS with certbot.
- **Health check:** `GET /healthz` returns `ok`.

## Env vars
- `ADMIN_TOKEN` (**required**) — any secret string. The admin page is at `/admin?key=<that value>`.
- `DATA_URL`, `SELFCHECK_URL` — optional; default to the repo's GitHub raw files. Leave unset.

## Important — do NOT run the hunts on this server
The hunts download multi-GB files (Wikipedia dump, Common Crawl rank streams). They run on GitHub
Actions already and commit results to the repo; this app reads those over HTTP. Running them here
would hammer the box's disk and bandwidth. Web app only.

## Resource footprint
One gunicorn worker, ~150–250 MB RAM, negligible CPU/disk. Fine to co-host next to the Redirect Lab
dashboard. Stateless — safe to restart/redeploy anytime (durable data lives in GitHub).

## To update later
`git pull && docker compose up -d --build` (or re-pull the image and restart).
