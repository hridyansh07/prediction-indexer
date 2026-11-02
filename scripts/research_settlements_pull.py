#!/usr/bin/env python3
"""Public read-only settlement pull. Usage: FACTS_DIR RESULTS_ROOT OUT_DIR.

Never invoked by aggregate or tests. Existing output directories are refused.
"""
import argparse
import hashlib
import json
from pathlib import Path
import time
import urllib.error
import urllib.parse
import urllib.request

import pyarrow.parquet as pq

KALSHI = "https://api.elections.kalshi.com/trade-api/v2"
GAMMA = "https://gamma-api.polymarket.com"
LIMITLESS = "https://api.limitless.exchange"
PACE_S = 1.2


def chunks(items, size=100):
    for start in range(0, len(items), size):
        yield items[start:start + size]


def kalshi_url(tickers):
    return KALSHI + "/markets?" + urllib.parse.urlencode({"tickers": ",".join(tickers), "limit": 1000})


def polymarket_url(ids, closed):
    return GAMMA + "/markets?" + urllib.parse.urlencode([("id", m) for m in ids] + [("closed", closed), ("limit", 500)])


def market_url(base, identifier):
    if base not in (KALSHI, KALSHI + "/historical", GAMMA, LIMITLESS):
        raise ValueError("public settlement API required")
    return base + "/markets/" + urllib.parse.quote(identifier, safe="")


class Pull:
    def __init__(self, root):
        self.root, self.last, self.counter = root, 0.0, 0

    def get(self, url, name):
        body, status = None, None
        for attempt in range(6):
            time.sleep(max(0, PACE_S - (time.monotonic() - self.last)))
            self.last = time.monotonic()
            fetched = time.time_ns()
            request = urllib.request.Request(url, headers={"User-Agent": "prediction-indexer-research/1",
                                                          "Accept": "application/json"})
            try:
                with urllib.request.urlopen(request, timeout=60) as response:
                    status, body = response.status, response.read()
            except urllib.error.HTTPError as error:
                status, body = error.code, error.read()
            except (urllib.error.URLError, TimeoutError, ConnectionError):
                if attempt == 5:
                    raise
                time.sleep(2 ** attempt)
                continue
            if status != 429 and status < 500:
                break
            if attempt < 5:
                time.sleep(2 ** (attempt + 1))
        self.counter += 1
        path = f"{self.counter:05d}-{name}.json"
        (self.root / path).write_bytes(body)
        with (self.root / "manifest.ndjson").open("a") as manifest:
            manifest.write(json.dumps({"path": path, "url": url, "status": status, "fetched_at_ns": fetched,
                                       "sha256": hashlib.sha256(body).hexdigest(), "bytes": len(body)}, sort_keys=True) + "\n")
        return status, body


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("facts_dir", "results_root", "out_dir"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args(argv)
    rows = pq.read_table(args.facts_dir / "markets.parquet", columns=["bundle_id", "market_id", "venue"]).to_pylist()
    ids = {venue: sorted({r["market_id"].split(":", 1)[1] for r in rows if r["venue"] == venue})
           for venue in ("kalshi", "polymarket", "limitless")}
    # Resolve slugs before making any requests; fail rather than pull an incomplete inventory.
    slugs = {}
    for bundle in sorted({r["bundle_id"] for r in rows if r["venue"] == "limitless"}):
        contexts = sorted(args.results_root.glob(f"*/results/*/{bundle}/context/context.json"))
        if not contexts:
            raise ValueError(f"missing Limitless context: {bundle}")
        for market in json.loads(contexts[0].read_text())["outcomes"]["document"]["markets"]:
            if market["venue"] == "limitless":
                slugs.setdefault(market["market_id"].split(":", 1)[1], sorted(market["subscription_ids"]))
    if set(ids["limitless"]) - slugs.keys():
        raise ValueError("missing Limitless subscription slugs")
    args.out_dir.mkdir(parents=True, exist_ok=False)
    (args.out_dir / "limitless-slugs.json").write_text(json.dumps(slugs, sort_keys=True) + "\n")
    (args.out_dir / "manifest.ndjson").touch()
    pull = Pull(args.out_dir)
    found = set()
    for chunk in chunks(ids["kalshi"]):
        status, body = pull.get(kalshi_url(chunk), "kalshi-batch")
        if status == 200:
            found.update(m["ticker"] for m in json.loads(body)["markets"])
    for ticker in sorted(set(ids["kalshi"]) - found):
        status, _ = pull.get(market_url(KALSHI, ticker), "kalshi-one")
        if status != 200:
            pull.get(market_url(KALSHI + "/historical", ticker), "kalshi-historical")
    found = set()
    for closed in ("true", "false"):
        for chunk in chunks(sorted(set(ids["polymarket"]) - found, key=int)):
            status, body = pull.get(polymarket_url(chunk, closed), "polymarket-closed-" + closed)
            if status == 200:
                found.update(str(m["id"]) for m in json.loads(body))
    for mid in sorted(set(ids["polymarket"]) - found, key=int):
        pull.get(market_url(GAMMA, mid), "polymarket-one")
    for mid in sorted(slugs, key=int):
        for slug in slugs[mid]:
            if pull.get(market_url(LIMITLESS, slug), "limitless")[0] == 200:
                break


if __name__ == "__main__":
    main()
