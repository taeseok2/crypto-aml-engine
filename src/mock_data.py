# src/mock_data.py
"""Deterministic generator for 1,000 synthetic BTC transactions.

Emits a landing feed (CSV + JSON) that is intentionally dirty and intentionally
suspicious, so every downstream control has something to catch:

  * data quality edge cases : null hashes, blank wallets, unparseable timestamps,
                              zero/negative amounts, duplicate hashes, mixed
                              epoch units (s / ms / ISO 8601)
  * AML typologies          : structuring clusters ($9,000-$9,999 x 3+ in 24h),
                              rapid pass-through (>90% forwarded in <15 min),
                              sanctioned counterparty exposure
"""
from __future__ import annotations

import json
import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pandas as pd

SEED = 20260814
TOTAL_RECORDS = 1_000
BTC_PRICE_USD = 64_000.0
SATOSHI_PER_BTC = 100_000_000
ANCHOR_TS = datetime(2026, 6, 1, tzinfo=timezone.utc)

BASE58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
BECH32 = "qpzry9x8gf2tvdw0s3jn54khce6mua7l"

SOURCE_SYSTEMS = ("node-relay", "exchange-api", "chain-indexer")
ADDRESS_NOISE = ("{a}", "addr: {a}", "  {a}  ", "wallet={a}", "{a} (hot wallet)")


@dataclass(frozen=True)
class FeedProfile:
    """Expected composition of a generated feed, used by tests as a contract."""

    total_records: int
    structuring_wallets: int
    pass_through_chains: int
    sanctioned_records: int
    dirty_records: int


def _rng() -> random.Random:
    return random.Random(SEED)


def usd_to_satoshi(usd: float, price: float = BTC_PRICE_USD) -> int:
    """Invert the USD conversion so injected typologies land on exact dollar bands."""
    return int(round(usd / price * SATOSHI_PER_BTC))


def _legacy_address(rng: random.Random) -> str:
    return "1" + "".join(rng.choice(BASE58) for _ in range(33))


def _bech32_address(rng: random.Random) -> str:
    return "bc1q" + "".join(rng.choice(BECH32) for _ in range(38))


def _wallet(rng: random.Random) -> str:
    return _bech32_address(rng) if rng.random() < 0.65 else _legacy_address(rng)


def _tx_hash(rng: random.Random) -> str:
    return "".join(rng.choice("0123456789abcdef") for _ in range(64))


def _encode_ts(ts: datetime, rng: random.Random) -> Any:
    """Return the timestamp in one of the three units the upstream feeds emit."""
    roll = rng.random()
    epoch = ts.timestamp()
    if roll < 0.70:
        return int(epoch)
    if roll < 0.90:
        return int(epoch * 1000)
    return ts.isoformat().replace("+00:00", "Z")


def _record(
    rng: random.Random,
    ts: datetime,
    src: str,
    dst: str,
    satoshi: int,
    tag: str,
    price: float = BTC_PRICE_USD,
) -> dict:
    return {
        "tx_hash": _tx_hash(rng),
        "block_time": _encode_ts(ts, rng),
        "from_address": rng.choice(ADDRESS_NOISE).format(a=src),
        "to_address": dst,
        "value_satoshi": satoshi,
        "btc_price_usd": round(price, 2),
        "chain": "bitcoin",
        "source_system": rng.choice(SOURCE_SYSTEMS),
        "_scenario": tag,
    }


def _price(rng: random.Random) -> float:
    return round(BTC_PRICE_USD * rng.uniform(0.97, 1.03), 2)


def generate(
    total: int = TOTAL_RECORDS,
    structuring_wallets: int = 8,
    pass_through_chains: int = 12,
    sanctioned_records: int = 24,
    dirty_records: int = 40,
) -> tuple[pd.DataFrame, pd.DataFrame, FeedProfile]:
    """Build the landing feed and its matching sanctions list.

    Returns (transactions, sanctioned_wallets, profile). Row count is exactly
    `total`; the benign population absorbs the remainder after typology and
    dirty-record injection.
    """
    rng = _rng()
    population = [_wallet(rng) for _ in range(140)]
    sanctioned = [_wallet(rng) for _ in range(6)]
    records: list[dict] = []

    # --- Rule A bait: structuring / smurfing --------------------------------
    for w in range(structuring_wallets):
        origin = population[w]
        window_start = ANCHOR_TS + timedelta(days=rng.randint(0, 20))
        for leg in range(rng.randint(3, 5)):
            records.append(
                _record(
                    rng,
                    window_start + timedelta(hours=leg * rng.uniform(2.0, 5.5)),
                    origin,
                    rng.choice(population[20:]),
                    usd_to_satoshi(rng.uniform(9_000, 9_999)),
                    "structuring",
                )
            )

    # --- Rule B bait: rapid pass-through velocity ---------------------------
    for c in range(pass_through_chains):
        hop = population[20 + c]
        funder, sink = rng.choice(population[60:]), rng.choice(population[60:])
        inbound_ts = ANCHOR_TS + timedelta(days=rng.randint(0, 20), hours=rng.randint(0, 23))
        inbound_usd = rng.uniform(40_000, 250_000)
        retention = rng.uniform(0.91, 0.995)
        records.append(_record(rng, inbound_ts, funder, hop, usd_to_satoshi(inbound_usd), "pass_through_in"))
        records.append(
            _record(
                rng,
                inbound_ts + timedelta(minutes=rng.uniform(1.0, 13.0)),
                hop,
                sink,
                usd_to_satoshi(inbound_usd * retention),
                "pass_through_out",
            )
        )

    # --- Sanctions exposure -------------------------------------------------
    for _ in range(sanctioned_records):
        bad = rng.choice(sanctioned)
        peer = rng.choice(population)
        ts = ANCHOR_TS + timedelta(days=rng.randint(0, 25), minutes=rng.randint(0, 1440))
        satoshi = usd_to_satoshi(rng.uniform(500, 80_000))
        src, dst = (bad, peer) if rng.random() < 0.5 else (peer, bad)
        records.append(_record(rng, ts, src, dst, satoshi, "sanctioned"))

    # --- Benign population --------------------------------------------------
    benign = max(total - len(records) - dirty_records, 0)
    for _ in range(benign):
        ts = ANCHOR_TS + timedelta(days=rng.randint(0, 25), minutes=rng.randint(0, 1440))
        records.append(
            _record(
                rng,
                ts,
                rng.choice(population),
                rng.choice(population),
                usd_to_satoshi(rng.uniform(15, 7_500)),
                "benign",
                price=_price(rng),
            )
        )

    records.extend(_dirty_records(rng, population, dirty_records))
    rng.shuffle(records)
    records = records[:total]

    tx = pd.DataFrame(records)
    sanctions = pd.DataFrame(
        [
            {
                "wallet_address": w,
                "list_name": rng.choice(("OFAC_SDN", "UN_CONSOLIDATED", "EU_FSF")),
                "program": rng.choice(("CYBER2", "DPRK3", "RANSOMWARE")),
                "entity_name": f"SANCTIONED_ENTITY_{i:02d}",
                "listed_on": (ANCHOR_TS - timedelta(days=rng.randint(30, 900))).date().isoformat(),
                "risk_weight": 100,
                "is_active": True,
            }
            for i, w in enumerate(sanctioned)
        ]
    )
    profile = FeedProfile(len(tx), structuring_wallets, pass_through_chains, sanctioned_records, dirty_records)
    return tx, sanctions, profile


def _dirty_records(rng: random.Random, population: list[str], count: int) -> list[dict]:
    """Inject the data quality edge cases the quarantine engine must catch."""
    dirty: list[dict] = []
    defects = [
        "null_hash", "blank_hash", "null_timestamp", "garbage_timestamp",
        "null_from", "blank_to", "null_amount", "zero_amount",
        "negative_amount", "null_price", "self_transfer", "future_timestamp",
    ]
    for i in range(count):
        defect = defects[i % len(defects)]
        ts = ANCHOR_TS + timedelta(days=rng.randint(0, 25), minutes=rng.randint(0, 1440))
        src, dst = rng.choice(population), rng.choice(population)
        rec = _record(rng, ts, src, dst, usd_to_satoshi(rng.uniform(100, 5_000)), f"dq_{defect}")

        if defect == "null_hash":
            rec["tx_hash"] = None
        elif defect == "blank_hash":
            rec["tx_hash"] = "   "
        elif defect == "null_timestamp":
            rec["block_time"] = None
        elif defect == "garbage_timestamp":
            rec["block_time"] = "not-a-timestamp"
        elif defect == "null_from":
            rec["from_address"] = None
        elif defect == "blank_to":
            rec["to_address"] = ""
        elif defect == "null_amount":
            rec["value_satoshi"] = None
        elif defect == "zero_amount":
            rec["value_satoshi"] = 0
        elif defect == "negative_amount":
            rec["value_satoshi"] = -abs(rec["value_satoshi"])
        elif defect == "null_price":
            rec["btc_price_usd"] = None
        elif defect == "self_transfer":
            rec["to_address"] = src
        elif defect == "future_timestamp":
            # Fixed far-future stamp keeps the feed byte-for-byte reproducible.
            rec["block_time"] = int((ANCHOR_TS + timedelta(days=3650)).timestamp())
        dirty.append(rec)

    # Duplicate hashes: same identifier replayed by a second source system.
    if dirty:
        clone = dict(dirty[0])
        clone["tx_hash"] = dirty[-1]["tx_hash"]
        clone["_scenario"] = "dq_duplicate_hash"
        clone["source_system"] = "exchange-api"
        dirty.append(clone)
    return dirty


def write_feed(out_dir: str | Path = "data/landing") -> dict[str, Path]:
    """Materialize the feed as CSV + JSON plus the sanctions reference list."""
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    tx, sanctions, _ = generate()

    paths = {
        "csv": out / "transactions.csv",
        "json": out / "transactions.json",
        "sanctions": out / "sanctioned_wallets.csv",
    }
    tx.to_csv(paths["csv"], index=False)
    paths["json"].write_text(
        json.dumps(json.loads(tx.to_json(orient="records")), indent=2), encoding="utf-8"
    )
    sanctions.to_csv(paths["sanctions"], index=False)
    return paths


if __name__ == "__main__":
    written = write_feed()
    for label, path in written.items():
        print(f"{label:>9}: {path} ({path.stat().st_size:,} bytes)")
