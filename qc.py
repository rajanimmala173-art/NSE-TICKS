from __future__ import annotations

import argparse
import json
from collections import Counter
from datetime import datetime
from pathlib import Path


def main() -> int:
    parser = argparse.ArgumentParser(description="Basic quality report for NIFTY recorder NDJSON file")
    parser.add_argument("file", type=Path, help="Path to ticks.ndjson")
    args = parser.parse_args()
    if not args.file.exists():
        parser.error(f"File does not exist: {args.file}")

    frame_counts: Counter[str] = Counter()
    event_counts: Counter[str] = Counter()
    first_seen: dict[str, str] = {}
    last_seen: dict[str, str] = {}
    last_epoch: dict[str, int] = {}
    longest_receive_gap_ms: dict[str, float] = {}
    rows = 0
    malformed = 0
    max_queue_drops = 0

    with args.file.open("r", encoding="utf-8") as handle:
        for line in handle:
            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                malformed += 1
                continue
            rows += 1
            max_queue_drops = max(max_queue_drops, int(record.get("dropped_callback_count", 0) or 0))
            if record.get("record_type") == "system_event":
                event_counts[str(record.get("event", "unknown"))] += 1
                continue
            if record.get("record_type") != "feed_update":
                continue
            raw = record.get("raw_feed") or {}
            instrument = record.get("instrument") or {}
            token = str(raw.get("tk", instrument.get("token", "UNKNOWN")))
            typ = str(raw.get("t", "unknown"))
            frame_counts[f"{token}:{typ}"] += 1
            stamp = record.get("received_at_ist", "")
            first_seen.setdefault(token, stamp)
            last_seen[token] = stamp
            epoch = record.get("receive_epoch_ns")
            if isinstance(epoch, int):
                previous = last_epoch.get(token)
                if previous is not None:
                    gap = max(0, epoch - previous) / 1_000_000
                    longest_receive_gap_ms[token] = max(longest_receive_gap_ms.get(token, 0.0), gap)
                last_epoch[token] = epoch

    print(f"File: {args.file}")
    print(f"Total JSON records: {rows}")
    print(f"Malformed lines: {malformed}")
    print(f"Max reported dropped callbacks: {max_queue_drops}")
    print("System events:")
    for name, count in sorted(event_counts.items()):
        print(f"  {name}: {count}")
    print("Feed frames by token/message type:")
    for key, count in sorted(frame_counts.items()):
        print(f"  {key}: {count}")
    print("Per-token receive window and largest gap (receive-time gap is not proof of missing exchange trades):")
    for token in sorted(first_seen):
        print(f"  {token}: {first_seen[token]} -> {last_seen[token]} | max gap {longest_receive_gap_ms.get(token, 0.0):.1f} ms")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
