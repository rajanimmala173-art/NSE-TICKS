from __future__ import annotations

import argparse
import csv
import json
import logging
import os
import queue
import sys
import threading
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import requests
from dotenv import load_dotenv

from recorder_core import load_nifty_option_rows, select_option_window

IST = timezone(timedelta(hours=5, minutes=30), name="IST")
MASTER_URL = (
    "https://flattrade.s3.ap-south-1.amazonaws.com/"
    "scripmaster/Nfo_Index_Derivatives.csv"
)


def setup_vendor_import() -> None:
    """Load api_helper.py from the official Flattrade pythonAPI repository."""
    configured = os.getenv("FLATTRADE_PYTHONAPI_DIR", "vendor/pythonAPI")
    vendor = Path(configured).expanduser().resolve()
    if not (vendor / "api_helper.py").exists():
        raise FileNotFoundError(
            f"Cannot find {vendor / 'api_helper.py'}. Clone the official Flattrade API repo there; see README.md."
        )
    sys.path.insert(0, str(vendor))


def now_ist() -> datetime:
    return datetime.now(IST)


def wait_for_market(start_now: bool, no_market_hours: bool) -> bool:
    """Wait until 09:15 IST; return False if today's session is already over."""
    if no_market_hours or start_now:
        return True
    current = now_ist()
    market_open = current.replace(hour=9, minute=15, second=0, microsecond=0)
    market_close = current.replace(hour=15, minute=30, second=0, microsecond=0)
    if current >= market_close:
        logging.warning("It is already after 15:30 IST. No recording session started.")
        return False
    while current < market_open:
        remaining = (market_open - current).total_seconds()
        logging.info("Waiting for NSE open at 09:15 IST (%d seconds left)", int(remaining))
        time.sleep(min(15.0, max(1.0, remaining)))
        current = now_ist()
    return True


def should_stop(no_market_hours: bool) -> bool:
    if no_market_hours:
        return False
    current = now_ist()
    close = current.replace(hour=15, minute=30, second=0, microsecond=0)
    return current >= close


def download_master(output_dir: Path) -> list[dict[str, str]]:
    logging.info("Downloading Flattrade NFO index-derivatives contract master")
    response = requests.get(MASTER_URL, timeout=30)
    response.raise_for_status()
    text = response.content.decode("utf-8-sig")
    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / "Nfo_Index_Derivatives.csv").write_text(text, encoding="utf-8")
    reader = csv.DictReader(text.splitlines())
    required = {"Exchange", "Token", "Symbol", "Tradingsymbol", "Instrument", "Expiry", "Strike", "Optiontype"}
    if not reader.fieldnames or not required.issubset(set(reader.fieldnames)):
        raise RuntimeError(
            f"Unexpected Flattrade master columns: {reader.fieldnames}. Expected at least {sorted(required)}"
        )
    return list(reader)


def atomic_json(path: Path, value: Any) -> None:
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    temp.replace(path)


class DurableJsonlWriter:
    def __init__(self, path: Path, fsync_seconds: float = 1.0):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.file = path.open("a", encoding="utf-8", buffering=1)
        self.last_fsync = time.monotonic()
        self.fsync_seconds = fsync_seconds

    def write(self, record: dict[str, Any]) -> None:
        self.file.write(json.dumps(record, ensure_ascii=False, separators=(",", ":"), default=str) + "\n")
        self.file.flush()
        current = time.monotonic()
        if current - self.last_fsync >= self.fsync_seconds:
            os.fsync(self.file.fileno())
            self.last_fsync = current

    def close(self) -> None:
        self.file.flush()
        os.fsync(self.file.fileno())
        self.file.close()


class TickRecorder:
    def __init__(self, api: Any, spot_token: str, expiry: date, contracts: list[Any], output_dir: Path,
                 queue_size: int = 200_000, unsubscribe_old: bool = True):
        self.api = api
        self.spot_token = str(spot_token)
        self.expiry = expiry
        self.contracts = contracts
        self.output_dir = output_dir
        self.queue: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=queue_size)
        self.socket_open = threading.Event()
        self.stop_event = threading.Event()
        self.writer = DurableJsonlWriter(output_dir / "ticks.ndjson")
        self.metadata_by_token: dict[str, dict[str, Any]] = {
            self.spot_token: {
                "exchange": "NSE", "token": self.spot_token,
                "tradingsymbol": "NIFTY 50", "instrument": "INDEX", "optiontype": "",
                "strike": None, "expiry": None, "moneyness": "SPOT",
            }
        }
        self.desired_tokens: set[tuple[str, str]] = {("NSE", self.spot_token)}
        self.active_option_tokens: set[str] = set()
        self.current_atm: float | None = None
        self.current_spot: float | None = None
        self.dropped_callbacks = 0
        self.last_feed_by_token: dict[str, dict[str, Any]] = {}
        self.unsubscribe_old = unsubscribe_old
        self._last_status = time.monotonic()
        self._last_metadata_write = 0.0
        self._save_metadata()

    def _enqueue(self, item: dict[str, Any]) -> None:
        try:
            self.queue.put_nowait(item)
        except queue.Full:
            self.dropped_callbacks += 1

    def feed_callback(self, message: Any) -> None:
        if isinstance(message, dict):
            copied = dict(message)
        else:
            copied = {"unparsed_message": str(message)}
        self._enqueue({"kind": "feed", "message": copied, "receive_epoch_ns": time.time_ns(),
                       "receive_monotonic_ns": time.monotonic_ns()})

    def open_callback(self, *_: Any) -> None:
        self._enqueue({"kind": "socket_open"})

    def close_callback(self, *_: Any) -> None:
        self._enqueue({"kind": "socket_close"})

    def _event(self, event: str, details: dict[str, Any] | None = None) -> None:
        self.writer.write({
            "record_type": "system_event",
            "received_at_ist": now_ist().isoformat(timespec="milliseconds"),
            "event": event,
            "details": details or {},
            "dropped_callback_count": self.dropped_callbacks,
        })

    def _save_metadata(self) -> None:
        current = {
            "recording_date_ist": self.output_dir.name,
            "selected_expiry": self.expiry.isoformat(),
            "current_atm": self.current_atm,
            "current_spot": self.current_spot,
            "active_subscriptions": [f"{exch}|{token}" for exch, token in sorted(self.desired_tokens)],
            "instruments_seen": list(self.metadata_by_token.values()),
        }
        atomic_json(self.output_dir / "instruments.json", current)

    def _subscribe(self, symbols: list[str], event_name: str) -> None:
        if not symbols:
            return
        if not self.socket_open.is_set():
            return
        try:
            self.api.subscribe(symbols)
            self._event(event_name, {"symbols": symbols})
        except Exception as exc:
            self._event("subscribe_error", {"symbols": symbols, "error": repr(exc)})
            logging.exception("Subscription failed for %s", symbols)

    def _unsubscribe(self, symbols: list[str]) -> None:
        if not symbols:
            return
        if not self.socket_open.is_set():
            return
        try:
            self.api.unsubscribe(symbols)
            self._event("unsubscribe", {"symbols": symbols})
        except Exception as exc:
            self._event("unsubscribe_error", {"symbols": symbols, "error": repr(exc)})
            logging.exception("Unsubscription failed for %s", symbols)

    def _recenter(self, spot: float) -> None:
        atm, selected = select_option_window(self.contracts, spot, strikes_each_side=4)
        if self.current_atm is not None and atm == self.current_atm:
            return
        new_tokens = {str(item["token"]) for item in selected}
        added = new_tokens - self.active_option_tokens
        removed = self.active_option_tokens - new_tokens
        for item in selected:
            self.metadata_by_token[str(item["token"])] = {
                "exchange": item["exchange"], "token": str(item["token"]),
                "tradingsymbol": item["tradingsymbol"], "instrument": item["instrument"],
                "optiontype": item["optiontype"], "strike": item["strike"],
                "expiry": item["expiry"], "moneyness": item["moneyness"],
                "strike_distance": item["strike_distance"], "atm_strike": item["atm_strike"],
                "lotsize": item["lotsize"],
            }
        self.current_atm = atm
        self.active_option_tokens = new_tokens
        for token in new_tokens:
            self.desired_tokens.add(("NFO", token))
        if self.unsubscribe_old:
            for token in removed:
                self.desired_tokens.discard(("NFO", token))
        self._save_metadata()
        logging.info("Spot %.2f | ATM %.2f | subscribing %d options (%d added, %d removed)",
                     spot, atm, len(new_tokens), len(added), len(removed))
        # Subscribe the new window before releasing the old window to reduce gaps.
        self._subscribe([f"NFO|{token}" for token in sorted(added)], "subscribe_options")
        if self.unsubscribe_old:
            self._unsubscribe([f"NFO|{token}" for token in sorted(removed)])
        elif removed:
            self._event("keep_previous_strikes_subscribed", {"tokens": sorted(removed)})

    def _write_feed(self, event: dict[str, Any]) -> None:
        message = event["message"]
        token = str(message.get("tk", ""))
        exchange = str(message.get("e", ""))
        instrument = self.metadata_by_token.get(token, {
            "exchange": exchange, "token": token, "tradingsymbol": message.get("ts", ""),
            "instrument": "UNKNOWN", "optiontype": "", "strike": None,
            "expiry": None, "moneyness": "UNKNOWN",
        })
        record = {
            "record_type": "feed_update",
            "received_at_ist": datetime.fromtimestamp(event["receive_epoch_ns"] / 1e9, IST).isoformat(timespec="milliseconds"),
            "receive_epoch_ns": event["receive_epoch_ns"],
            "receive_monotonic_ns": event["receive_monotonic_ns"],
            "instrument": instrument,
            # Preserve the original partial tk/tf payload exactly as received.
            "raw_feed": message,
        }
        self.writer.write(record)
        if token:
            merged = self.last_feed_by_token.setdefault(token, {})
            merged.update(message)
        if token == self.spot_token and "lp" in message:
            try:
                spot = float(message["lp"])
            except (TypeError, ValueError):
                return
            if spot > 0:
                self.current_spot = spot
                self._recenter(spot)

    def run(self, run_until_close: bool = True, start_websocket: bool = True) -> None:
        self._event("recorder_start", {"expiry": self.expiry.isoformat(), "spot_token": self.spot_token})
        if start_websocket:
            logging.info("Starting a dedicated Flattrade WebSocket. Spot token: NSE|%s", self.spot_token)
            self.api.start_websocket(
                subscribe_callback=self.feed_callback,
                socket_open_callback=self.open_callback,
                socket_close_callback=self.close_callback,
            )
        else:
            logging.info("Tap mode: listening to callbacks forwarded by your existing Flattrade WebSocket")
        try:
            while not self.stop_event.is_set():
                if run_until_close and should_stop(no_market_hours=False):
                    logging.info("15:30 IST reached. Stopping recorder.")
                    break
                try:
                    event = self.queue.get(timeout=0.5)
                except queue.Empty:
                    if time.monotonic() - self._last_status > 30:
                        logging.info("Recorder alive | queue=%d | dropped=%d | spot=%s | ATM=%s",
                                     self.queue.qsize(), self.dropped_callbacks, self.current_spot, self.current_atm)
                        self._last_status = time.monotonic()
                    continue
                kind = event.get("kind")
                if kind == "socket_open":
                    self.socket_open.set()
                    symbols = [f"{exch}|{token}" for exch, token in sorted(self.desired_tokens)]
                    self._event("websocket_open", {"resubscribe_count": len(symbols)})
                    self._subscribe(symbols, "subscribe_on_connect")
                elif kind == "socket_close":
                    self.socket_open.clear()
                    self._event("websocket_close")
                    logging.warning("Flattrade WebSocket closed. Waiting for library reconnect callback.")
                elif kind == "feed":
                    self._write_feed(event)
                self.queue.task_done()
        except KeyboardInterrupt:
            logging.info("Ctrl+C received. Stopping gracefully.")
        finally:
            self.stop_event.set()
            self._event("recorder_stop", {"dropped_callback_count": self.dropped_callbacks})
            self.writer.close()
            logging.info("Saved feed frames to %s", self.output_dir / "ticks.ndjson")


def verify_spot_quote(api: Any, token: str) -> None:
    """Check the configured NSE index token before opening the stream."""
    quote = api.get_quotes("NSE", str(token))
    if not isinstance(quote, dict) or str(quote.get("stat", "")).lower() != "ok":
        raise RuntimeError(
            f"Flattrade could not quote NSE token {token}. Check NIFTY_SPOT_TOKEN in .env. Response: {quote!r}"
        )
    label = " ".join(str(quote.get(key, "")) for key in ("tsym", "cname", "symname")).upper()
    if "NIFTY" not in label:
        raise RuntimeError(
            f"NSE token {token} does not look like NIFTY 50 (API returned {label!r}). "
            "Set the correct token in NIFTY_SPOT_TOKEN."
        )
    logging.info("Verified spot quote: %s | LTP=%s", label or f"NSE|{token}", quote.get("lp", "N/A"))


def main() -> int:
    parser = argparse.ArgumentParser(description="Record Flattrade NIFTY 50 spot + NIFTY option-window WebSocket updates")
    parser.add_argument("--start-now", action="store_true", help="Do not wait until 09:15 IST")
    parser.add_argument("--no-market-hours", action="store_true", help="Do not stop at 15:30 IST; useful for controlled tests")
    args = parser.parse_args()

    load_dotenv()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if not wait_for_market(args.start_now, args.no_market_hours):
        return 0

    user_id = os.getenv("FLATTRADE_USER_ID", "").strip()
    user_token = os.getenv("FLATTRADE_TOKEN", "").strip()
    spot_token = os.getenv("NIFTY_SPOT_TOKEN", "26000").strip()
    if not user_id or not user_token:
        raise RuntimeError("Set FLATTRADE_USER_ID and FLATTRADE_TOKEN in .env. Do not paste the token into chat.")

    day = now_ist().date()
    output_dir = Path(os.getenv("DATA_DIR", "data")) / day.isoformat()
    output_dir.mkdir(parents=True, exist_ok=True)

    rows = download_master(output_dir)
    expiry, contracts = load_nifty_option_rows(rows, today=day)
    logging.info("Nearest NIFTY option expiry: %s | usable option rows: %d", expiry.isoformat(), len(contracts))

    setup_vendor_import()
    from api_helper import NorenApiPy  # provided by the official Flattrade pythonAPI repo

    api = NorenApiPy()
    session_result = api.set_session(userid=user_id, password="", usertoken=user_token)
    if isinstance(session_result, dict) and str(session_result.get("stat", "")).lower() not in {"ok", "success"}:
        raise RuntimeError(f"Flattrade set_session failed: {session_result!r}")
    verify_spot_quote(api, spot_token)

    recorder = TickRecorder(api, spot_token, expiry, contracts, output_dir)
    recorder.run(run_until_close=not args.no_market_hours)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        logging.exception("Recorder stopped: %s", exc)
        raise SystemExit(1)
