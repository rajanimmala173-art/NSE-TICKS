"""Replay recorded ticks into the running OpenAlgo/qwantonomous engine.

Reads the recorder's NDJSON output (data/<date>/ticks.ndjson) and re-publishes
every feed message onto OpenAlgo's internal ZeroMQ market-data bus, exactly as a
live broker adapter would. The OpenAlgo WebSocket proxy picks those messages up,
so the engine (MarketDataService, Flow, sandbox, WS subscribers) sees identical
ticks — a same-to-same feed for backtesting when the market is closed.

Topic format (matches websocket_proxy/server.py zmq_listener):
    EXCHANGE_SYMBOL_MODE    e.g. NSE_INDEX_NIFTY_QUOTE,
                                 NFO_NIFTY03DEC2622500CE_QUOTE
Payload: JSON of the market-data dict (the message's "data" field).
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path


def mode_label(mode) -> str:
    if isinstance(mode, int) or (isinstance(mode, str) and mode.isdigit()):
        return {1: "LTP", 2: "QUOTE", 3: "DEPTH"}.get(int(mode), "QUOTE")
    return str(mode).upper()


def load_tick_records(path: Path) -> list[dict]:
    records = []
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                continue
            if rec.get("record_type") != "feed_update":
                continue
            raw = rec.get("raw_feed")
            if not isinstance(raw, dict):
                continue
            records.append({"rec": rec, "raw": raw})
    return records


def build_topic(raw: dict) -> str | None:
    symbol = str(raw.get("symbol", "")).strip()
    exchange = str(raw.get("exchange", "")).strip().upper()
    if not symbol or not exchange:
        return None
    return f"{exchange}_{symbol}_{mode_label(raw.get('mode'))}"


def main() -> int:
    ap = argparse.ArgumentParser(description="Replay recorded ticks into OpenAlgo's ZMQ market-data bus")
    ap.add_argument("file", type=Path, nargs="?",
                    help="Path to ticks.ndjson (default: newest data/*/ticks.ndjson)")
    ap.add_argument("--zmq-host", default=os.getenv("ZMQ_HOST", "127.0.0.1"))
    ap.add_argument("--zmq-port", type=int, default=int(os.getenv("ZMQ_PORT", "9555")))
    ap.add_argument("--speed", type=float, default=1.0,
                    help="Replay speed multiplier (1.0 = original pacing)")
    ap.add_argument("--loop", action="store_true", help="Repeat forever until Ctrl+C")
    ap.add_argument("--burst", action="store_true",
                    help="Skip pacing; publish as fast as possible")
    ap.add_argument("--rebase-timestamps", action="store_true",
                    help="Shift each tick's data.timestamp to replay time so the "
                         "engine sees fresh data (values stay identical)")
    args = ap.parse_args()

    path = args.file
    if path is None:
        candidates = sorted(Path(os.getenv("DATA_DIR", "data")).glob("*/ticks.ndjson"),
                            reverse=True)
        if not candidates:
            print("No ticks.ndjson found under data/; pass a file path.", file=sys.stderr)
            return 2
        path = candidates[0]

    records = load_tick_records(path)
    if not records:
        print(f"No feed_update records in {path}", file=sys.stderr)
        return 2
    print(f"Loaded {len(records)} ticks from {path}")

    import zmq
    context = zmq.Context()
    sock = context.socket(zmq.PUB)
    endpoint = f"tcp://{args.zmq_host}:{args.zmq_port}"
    sock.connect(endpoint)
    print(f"Connected to ZMQ {endpoint}")
    # Slow-joiner guard: give the SUB side time to attach before any publish.
    time.sleep(1.5)

    sent = 0
    skipped = 0
    t0 = time.monotonic()
    first_epoch: int | None = None
    prev_epoch: int | None = None
    ts_offset: float | None = None
    if args.rebase_timestamps:
        epochs = [item["rec"].get("receive_epoch_ns") for item in records if isinstance(item["rec"].get("receive_epoch_ns"), int)]
        if epochs:
            ts_offset = time.time() - (min(epochs) / 1e9)
    try:
        while True:
            for item in records:
                raw = item["raw"]
                topic = build_topic(raw)
                if topic is None:
                    skipped += 1
                    continue
                data = raw.get("data", raw)
                if ts_offset is not None and isinstance(data, dict):
                    ts = data.get("timestamp")
                    if isinstance(ts, (int, float)):
                        data = dict(data)
                        data["timestamp"] = ts + ts_offset
                sock.send_multipart([topic.encode("utf-8"),
                                     json.dumps(data).encode("utf-8")])
                sent += 1

                epoch = item["rec"].get("receive_epoch_ns")
                if not args.burst and isinstance(epoch, int):
                    if first_epoch is None:
                        first_epoch = epoch
                    if prev_epoch is not None and epoch > prev_epoch:
                        delay = (epoch - prev_epoch) / 1e9 / max(args.speed, 0.001)
                        delay = min(delay, 5.0 / max(args.speed, 0.001))
                        if delay > 0:
                            time.sleep(delay)
                    prev_epoch = epoch

            if not args.loop:
                break
    except KeyboardInterrupt:
        pass
    finally:
        sock.close(linger=0)
        context.term()

    elapsed = time.monotonic() - t0
    print(f"Done: published {sent} ticks ({skipped} skipped) in {elapsed:.1f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
