#!/usr/bin/env python3
"""Generate a payout batch CSV for PulsePay (default: 500,000 rows).

The file deliberately contains the nasty cases:
  * duplicate external_ref rows with a NEWER updated_at (later row should win)
  * duplicate external_ref rows with an OLDER updated_at (stale; must not win)
  * malformed rows: missing fields, wrong column count, negative / decimal /
    non-numeric amounts, unparseable timestamps, invalid characters
  * unknown recipient accounts (rows are valid, payouts end up FAILED)

Deterministic for a given --seed. Examples:

    python scripts/generate_csv.py                       # data/payouts_500k.csv
    python scripts/generate_csv.py --rows 20000 --out data/small.csv
    # Re-upload scenario: same external_refs, every timestamp 1 day older.
    # Uploading this after the first file must change nothing (all rows stale).
    python scripts/generate_csv.py --time-shift-hours -24 --out data/stale.csv
"""

import argparse
import csv
import os
import random
import uuid
from datetime import datetime, timedelta, timezone

# The seeded recipient wallets rcp_00001 .. rcp_02000. Seed ids are
# UUIDv5(UUIDv5(DNS, "pulsepay"), name) (backend/migrations/002_seed.sql),
# so their account ids can be computed here without a database.
RECIPIENTS = 2000
_NS = uuid.uuid5(uuid.NAMESPACE_DNS, "pulsepay")
RECIPIENT_IDS = [str(uuid.uuid5(_NS, f"rcp_{n:05d}")) for n in range(1, RECIPIENTS + 1)]


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--rows", type=int, default=500_000)
    ap.add_argument("--out", default="data/payouts_500k.csv")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--ref-prefix", default="ext", help="external_ref prefix (change it to get fresh payouts)")
    ap.add_argument("--time-shift-hours", type=float, default=0.0, help="shift every updated_at")
    ap.add_argument("--dup-newer", type=float, default=0.03, help="fraction of rows that re-send a ref with a newer ts")
    ap.add_argument("--dup-older", type=float, default=0.02, help="fraction of rows that re-send a ref with an older ts")
    ap.add_argument("--malformed", type=float, default=0.01, help="fraction of malformed rows")
    ap.add_argument("--unknown-recipient", type=float, default=0.005, help="fraction with a non-existent recipient")
    args = ap.parse_args()

    rng = random.Random(args.seed)
    base = datetime(2026, 12, 1, tzinfo=timezone.utc) + timedelta(hours=args.time_shift_hours)
    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)

    issued: list[tuple[str, datetime]] = []  # (ref, ts) of rows already written
    counts = {"unique": 0, "dup_newer": 0, "dup_older": 0, "malformed": 0, "unknown_recipient": 0}

    def ts_str(ts: datetime) -> str:
        return ts.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"

    with open(args.out, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["external_ref", "recipient_account_id", "amount_cents", "updated_at"])
        for i in range(args.rows):
            roll = rng.random()
            recipient = RECIPIENT_IDS[rng.randrange(RECIPIENTS)]
            amount = str(int(rng.lognormvariate(8.5, 1.0)) + 1)  # median ~$50, long tail

            if roll < args.malformed:
                counts["malformed"] += 1
                kind = rng.randrange(9)
                ref = f"{args.ref_prefix}-bad-{i:09d}"
                row = {
                    0: [ref, recipient, amount],                                   # missing column
                    1: [ref, recipient, amount, ts_str(base), "extra"],            # extra column
                    2: [ref, recipient, "-" + amount, ts_str(base)],               # negative
                    3: [ref, recipient, amount + ".50", ts_str(base)],             # decimal
                    4: [ref, recipient, "twelve", ts_str(base)],                   # non-numeric
                    5: [ref, recipient, amount, "31/12/2026 25:61"],               # bad timestamp
                    6: ["", recipient, amount, ts_str(base)],                      # missing ref
                    7: [ref + " ;DROP TABLE", "", amount, ts_str(base)],           # junk ref, no recipient
                    8: [ref, f"rcp_{rng.randint(1, RECIPIENTS):05d}", amount, ts_str(base)],  # name, not a UUID
                }[kind]
                w.writerow(row)
                continue

            if issued and roll < args.malformed + args.dup_newer:
                ref, prev_ts = issued[rng.randrange(len(issued))]
                ts = prev_ts + timedelta(seconds=rng.randint(1, 3600))
                counts["dup_newer"] += 1
            elif issued and roll < args.malformed + args.dup_newer + args.dup_older:
                ref, prev_ts = issued[rng.randrange(len(issued))]
                ts = prev_ts - timedelta(seconds=rng.randint(1, 3600))
                counts["dup_older"] += 1
            else:
                ref = f"{args.ref_prefix}-{i:09d}"
                ts = base + timedelta(milliseconds=i * 10)
                counts["unique"] += 1
                issued.append((ref, ts))

            if rng.random() < args.unknown_recipient:
                recipient = str(uuid.UUID(int=rng.getrandbits(128), version=4))  # valid, but no such account
                counts["unknown_recipient"] += 1
            w.writerow([ref, recipient, amount, ts_str(ts)])

    size_mb = os.path.getsize(args.out) / 1e6
    print(f"wrote {args.rows:,} rows ({size_mb:.1f} MB) to {args.out}")
    for k, v in counts.items():
        print(f"  {k:>18}: {v:,}")


if __name__ == "__main__":
    main()
