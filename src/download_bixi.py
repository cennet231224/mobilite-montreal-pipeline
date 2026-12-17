"""
download_bixi.py — get the REAL BIXI open data (needs internet; run on your machine, not in CI).

BIXI publishes one zip per season on its open-data page; the file names carry a hash, so this
script discovers the links on the page instead of hard-coding them, downloads the seasons you ask
for into data/bronze/bixi/<season>/ and unzips them. Each downloaded zip is registered in the
bronze manifest (sha256, size, URL, fetched_at) — the audit trail of where every byte came from.

    python -m src.download_bixi --seasons 2021 2023 2024
    python -m src.download_bixi --list            # just show what the page offers

Licence: BIXI Montréal open data (CC BY 4.0 via the Ville de Montréal portal). Cite it.
If the page layout changes, pass the zip URL(s) directly:  --urls https://…/file.zip
"""
from __future__ import annotations

import argparse
import re
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import requests

from . import config
from .bronze import sha256
from .storage import bronze_db

PAGES = ["https://bixi.com/en/open-data/", "https://bixi.com/fr/donnees-ouvertes/"]
UA = {"User-Agent": "Mozilla/5.0 (course project; 420-977-VA)"}


def discover() -> dict[int, str]:
    links: dict[int, str] = {}
    for page in PAGES:
        try:
            html = requests.get(page, headers=UA, timeout=60).text
        except requests.RequestException as exc:
            print(f"could not read {page}: {exc}"); continue
        for url in set(re.findall(r'https?://[^"\'\s>]+\.zip', html)):
            # Match the season year from the filename so upload folder years in the URL path are ignored
            fname = url.split("/")[-1].split("?")[0]
            m = re.search(r"(20[12]\d)", fname)
            if m:
                links.setdefault(int(m.group(1)), url)
    return dict(sorted(links.items()))


def download(url: str, season: int) -> Path:
    dest_dir = config.BRONZE / "bixi" / str(season); dest_dir.mkdir(parents=True, exist_ok=True)
    zpath = dest_dir / url.split("/")[-1].split("?")[0]
    if not zpath.exists():
        print(f"downloading {url} …")
        with requests.get(url, headers=UA, stream=True, timeout=600) as r:
            r.raise_for_status()
            with open(zpath, "wb") as f:
                for chunk in r.iter_content(1 << 20):
                    f.write(chunk)
    with zipfile.ZipFile(zpath) as z:
        z.extractall(dest_dir)
        members = z.namelist()
    bronze_db()["file_manifest"].update_one({"sha256": sha256(zpath)}, {"$set": {
        "file_name": zpath.name, "kind": "zip", "season": season, "url": url, "size_bytes": zpath.stat().st_size,
        "members": members, "fetched_at": datetime.now(timezone.utc).isoformat()}}, upsert=True)
    print(f"  → {len(members)} files in {dest_dir}")
    return dest_dir


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seasons", nargs="*", type=int, default=[2021, 2023, 2024])
    ap.add_argument("--urls", nargs="*", default=[])
    ap.add_argument("--list", action="store_true")
    a = ap.parse_args()
    if a.urls:
        for u in a.urls:
            m = re.search(r"(20[12]\d)", u); download(u, int(m.group(1)) if m else 0)
        return
    links = discover()
    if a.list or not links:
        print("seasons found on the BIXI open-data page:", links or "none (page layout changed? use --urls)"); return
    for s in a.seasons:
        if s in links:
            download(links[s], s)
        else:
            print(f"season {s} not found on the page; available: {sorted(links)}")


if __name__ == "__main__":
    main()
