"""NSE tick recorder driven by the OpenAlgo server (REST quotes + WebSocket feed).

This replaces the earlier recorder that talked to the Flattrade API directly.
Market data now comes from a local OpenAlgo instance:

- the NIFTY 50 spot index (quote + WebSocket tick),
- the nearest non-expired NIFTY weekly option expiry: CE/PE at ATM ± 4 strikes,
- the option window recenters as the ATM strike moves (new contracts are
  subscribed before old ones are released).

Requires an OpenAlgo API key and a running OpenAlgo server whose broker session
(Flattrade) is active.
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import json
import logging
import os
import queue
import threading
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

import requests
from dotenv import load_dotenv

from recorder_core import (
    SPOT_EXCHANGE,
    SPOT_SYMBOL,
    load_nifty_option_rows,
    select_option_window,
    to_openalgo_symbol_from_item,
)

IST = timezone(timedelta(hours=5, minutes=30), name="IST")
MASTER_URL = (
    "https://flattrade.s3.ap-south-1.amazonaws.com/"
    "scripmaster/Nfo_Index_Derivatives.csv"
)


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


class OpenAlgoRest:
    """Minimal REST client for OpenAlgo's /api/v1 endpoints."""

    def __init__(self, base_url: str, api_key: str):
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.session = requests.Session()

    def quote(self, symbol: str, exchange: str) -> dict[str, Any]:
        response = self.session.post(
            f"{self.base_url}/quotes",
            json={"apikey": self.api_key, "symbol": symbol, "exchange": exchange},
            timeout=15,
        )
        response.raise_for_status()
        return response.json()


class OpenAlgoWebSocket:
    """OpenAlgo WebSocket quote-feed client running in a daemon thread.

    Authenticates with the API key, then processes subscribe/unsubscribe
    commands from the recorder. Ticks are delivered to ``on_feed``.
    Reconnects automatically and re-runs the open callback so the recorder can
    resubscribe everything it wants.
    """

    def __init__(self, url: str, api_key: str,
                 on_feed: Callable[[dict[str, Any]], None],
                 on_open: Callable[[], None] | None = None,
                 on_close: Callable[[], None] | None = None):
        self.url = url
        self.api_key = api_key
        self.on_feed = on_feed
        self.on_open = on_open
        self.on_close = on_close
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._commands: queue.Queue[dict[str, Any]] = queue.Queue()

    def start(self) -> None:
        self._thread = threading.Thread(target=self._thread_main, name="openalgo-ws", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._loop is not None:
            self._loop.call_soon_threadsafe(self._loop.stop)

    def send_command(self, payload: dict[str, Any]) -> None:
        self._commands.put(payload)

    def _thread_main(self) -> None:
        self._loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self._loop)
        try:
            self._loop.run_until_complete(self._client_loop())
        finally:
            self._loop.close()
            self._loop = None

    async def _client_loop(self) -> None:
        import websockets
        while not self._stop.is_set():
            try:
                async with websockets.connect(self.url) as ws:
                    await ws.send(json.dumps({"action": "authenticate", "api_key": self.api_key}))
                    reply = json.loads(await ws.recv())
                    auth_status = str(reply.get("status", ""))
                    if auth_status not in ("authenticated", "success", "ok"):
                        raise RuntimeError(f"OpenAlgo WebSocket authentication failed: {reply!r}")
                    logging.info("OpenAlgo WebSocket authenticated")
                    if self.on_open:
                        self.on_open()
                    reader = asyncio.create_task(self._read_loop(ws))
                    writer = asyncio.create_task(self._command_loop(ws))
                    done, pending = await asyncio.wait(
                        {reader, writer}, return_when=asyncio.FIRST_COMPLETED
                    )
                    for task in pending:
                        task.cancel()
            except Exception as exc:
                logging.warning("OpenAlgo WebSocket error (will reconnect): %s", exc)
            finally:
                if self.on_close:
                    self.on_close()
            if self._stop.is_set():
                return
            time.sleep(3)

    async def _read_loop(self, ws: Any) -> None:
        async for raw in ws:
            try:
                message = json.loads(raw)
            except (json.JSONDecodeError, TypeError):
                continue
            if isinstance(message, dict):
                self.on_feed(message)

    async def _command_loop(self, ws: Any) -> None:
        while True:
            try:
                payload = self._commands.get(timeout=0.5)
            except queue.Empty:
                if self._stop.is_set():
                    return
                continue
            try:
                await ws.send(json.dumps(payload))
            except Exception as exc:
                logging.warning("OpenAlgo WS send failed: %s", exc)


class TickRecorder:
    def __init__(self, ws: OpenAlgoWebSocket | None, rest: OpenAlgoRest,
                 spot_symbol: str, spot_exchange: str,
                 expiry: date, contracts: list[Any], output_dir: Path,
                 queue_size: int = 200_000, unsubscribe_old: bool = True):
        self.ws = ws
        self.rest = rest
        self.spot_symbol = spot_symbol
        self.spot_exchange = spot_exchange
        self.spot_key = f"{spot_exchange}|{spot_symbol}"
        self.expiry = expiry
        self.contracts = contracts
        self.output_dir = output_dir
        self.queue: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=queue_size)
        self.stop_event = threading.Event()
        self.writer = DurableJsonlWriter(output_dir / "ticks.ndjson")
        self.metadata_by_key: dict[str, dict[str, Any]] = {
            self.spot_key: {
                "exchange": spot_exchange, "symbol": spot_symbol,
                "tradingsymbol": "NIFTY 50", "instrument": "INDEX", "optiontype": "",
                "strike": None, "expiry": None, "moneyness": "SPOT",
            }
        }
        self.desired_subscriptions: set[tuple[str, str]] = {(spot_exchange, spot_symbol)}
        self.active_option_symbols: set[str] = set()
        self.current_atm: float | None = None
        self.current_spot: float | None = None
        self.dropped_callbacks = 0
        self.unsubscribe_old = unsubscribe_old
        self._last_status = time.monotonic()
        self._last_metadata_write = 0.0
        self._save_metadata()

    def attach_ws(self, ws: OpenAlgoWebSocket) -> None:
        self.ws = ws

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
            "active_subscriptions": [f"{e}|{s}" for e, s in sorted(self.desired_subscriptions)],
            "instruments_seen": list(self.metadata_by_key.values()),
        }
        atomic_json(self.output_dir / "instruments.json", current)

    def _send_subscribe(self, symbols: list[str]) -> None:
        if not symbols or self.ws is None:
            return
        self.ws.send_command({
            "action": "subscribe",
            "symbols": [{"symbol": s, "exchange": "NFO"} for s in symbols],
            "mode": "QUOTE",
        })
        self._event("subscribe_options", {"symbols": symbols})

    def _send_unsubscribe(self, symbols: list[str]) -> None:
        if not symbols or self.ws is None:
            return
        self.ws.send_command({
            "action": "unsubscribe",
            "symbols": [{"symbol": s, "exchange": "NFO"} for s in symbols],
        })
        self._event("unsubscribe", {"symbols": symbols})

    def _resubscribe_all(self) -> None:
        if self.ws is None:
            return
        pairs = [{"symbol": s, "exchange": e} for e, s in sorted(self.desired_subscriptions)]
        if pairs:
            self.ws.send_command({"action": "subscribe", "symbols": pairs, "mode": "QUOTE"})

    def _recenter(self, spot: float) -> None:
        atm, selected = select_option_window(self.contracts, spot, strikes_each_side=4)
        if self.current_atm is not None and atm == self.current_atm:
            return
        new_symbols = {to_openalgo_symbol_from_item(item) for item in selected}
        added = new_symbols - self.active_option_symbols
        removed = self.active_option_symbols - new_symbols
        for item in selected:
            symbol = to_openalgo_symbol_from_item(item)
            self.metadata_by_key[f"NFO|{symbol}"] = {
                "exchange": item["exchange"], "symbol": symbol,
                "tradingsymbol": item["tradingsymbol"], "instrument": item["instrument"],
                "optiontype": item["optiontype"], "strike": item["strike"],
                "expiry": item["expiry"], "moneyness": item["moneyness"],
                "strike_distance": item["strike_distance"], "atm_strike": item["atm_strike"],
                "lotsize": item["lotsize"],
            }
        self.current_atm = atm
        self.active_option_symbols = new_symbols
        for symbol in sorted(added):
            self.desired_subscriptions.add(("NFO", symbol))
        if self.unsubscribe_old:
            for symbol in sorted(removed):
                self.desired_subscriptions.discard(("NFO", symbol))
        self._save_metadata()
        logging.info("Spot %.2f | ATM %.2f | %d options (%d added, %d removed)",
                     spot, atm, len(new_symbols), len(added), len(removed))
        self._send_subscribe(sorted(added))
        if self.unsubscribe_old:
            self._send_unsubscribe(sorted(removed))
        elif removed:
            self._event("keep_previous_strikes_subscribed", {"symbols": sorted(removed)})

    def _write_feed(self, event: dict[str, Any]) -> None:
        message = event["message"]
        symbol = str(message.get("symbol", ""))
        exchange = str(message.get("exchange", "")).upper()
        key = f"{exchange}|{symbol}"
        instrument = self.metadata_by_key.get(key, {
            "exchange": exchange, "symbol": symbol,
            "tradingsymbol": symbol, "instrument": "UNKNOWN", "optiontype": "",
            "strike": None, "expiry": None, "moneyness": "UNKNOWN",
        })
        record = {
            "record_type": "feed_update",
            "received_at_ist": datetime.fromtimestamp(event["receive_epoch_ns"] / 1e9, IST).isoformat(timespec="milliseconds"),
            "receive_epoch_ns": event["receive_epoch_ns"],
            "receive_monotonic_ns": event["receive_monotonic_ns"],
            "instrument": instrument,
            "raw_feed": message,
        }
        self.writer.write(record)
        if key == self.spot_key and "ltp" in message:
            try:
                spot = float(message["ltp"])
            except (TypeError, ValueError):
                return
            if spot > 0:
                self.current_spot = spot
                self._recenter(spot)

    def run(self, run_until_close: bool = True) -> None:
        self._event("recorder_start", {"expiry": self.expiry.isoformat(),
                                       "spot_symbol": self.spot_symbol})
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
                                     self.queue.qsize(), self.dropped_callbacks,
                                     self.current_spot, self.current_atm)
                        self._last_status = time.monotonic()
                    continue
                kind = event.get("kind")
                if kind == "socket_open":
                    self._event("websocket_open",
                                {"resubscribe_count": len(self.desired_subscriptions)})
                    self._resubscribe_all()
                elif kind == "socket_close":
                    self._event("websocket_close")
                    logging.warning("OpenAlgo WebSocket closed. Waiting for reconnect.")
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


def verify_spot_quote(rest: OpenAlgoRest, symbol: str, exchange: str) -> str:
    """Check the NSE index quote through OpenAlgo before opening the stream.

    Returns the exchange that actually worked (index quotes may be listed under
    ``NSE_INDEX`` even when the configured exchange is ``NSE``).
    """
    candidates = [exchange]
    if exchange != "NSE_INDEX":
        candidates.append("NSE_INDEX")
    last_error: Exception | None = None
    for ex in candidates:
        try:
            response = rest.quote(symbol, ex)
        except requests.HTTPError as exc:
            last_error = exc
            continue
        data = response.get("data") if isinstance(response, dict) else None
        if str(response.get("status", "")).lower() == "success" and isinstance(data, dict):
            label = " ".join(str(data.get(k, "")) for k in ("tsym", "cname", "symname", "symbol")).upper()
            logging.info("Verified spot quote: %s | LTP=%s", label or f"{ex}|{symbol}",
                         data.get("lp", "N/A"))
            return ex
        last_error = RuntimeError(
            f"OpenAlgo could not quote {ex}:{symbol}. Check NIFTY_SPOT_SYMBOL "
            f"and that the broker session in OpenAlgo is active. Response: {response!r}"
        )
    if last_error is None:
        last_error = RuntimeError("OpenAlgo spot quote returned no usable response")
    raise last_error


def main() -> int:
    parser = argparse.ArgumentParser(description="Record NIFTY spot + option-window WebSocket updates from OpenAlgo")
    parser.add_argument("--start-now", action="store_true", help="Do not wait until 09:15 IST")
    parser.add_argument("--no-market-hours", action="store_true", help="Do not stop at 15:30 IST; useful for controlled tests")
    args = parser.parse_args()

    load_dotenv()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if not wait_for_market(args.start_now, args.no_market_hours):
        return 0

    api_key = os.getenv("OPENALGO_APIKEY", "").strip()
    base_url = os.getenv("OPENALGO_BASE", "http://127.0.0.1:5001/api/v1").strip().rstrip("/")
    ws_url = os.getenv("OPENALGO_WS_URL", "ws://127.0.0.1:9999").strip()
    spot_symbol = os.getenv("NIFTY_SPOT_SYMBOL", SPOT_SYMBOL).strip().upper()
    spot_exchange = os.getenv("NIFTY_SPOT_EXCHANGE", SPOT_EXCHANGE).strip().upper()
    if not api_key:
        raise RuntimeError("Set OPENALGO_APIKEY in .env. Do not paste the key into chat.")

    day = now_ist().date()
    output_dir = Path(os.getenv("DATA_DIR", "data")) / day.isoformat()
    output_dir.mkdir(parents=True, exist_ok=True)

    rows = download_master(output_dir)
    expiry, contracts = load_nifty_option_rows(rows, today=day)
    logging.info("Nearest NIFTY option expiry: %s | usable option rows: %d",
                 expiry.isoformat(), len(contracts))

    rest = OpenAlgoRest(base_url, api_key)
    spot_exchange = verify_spot_quote(rest, spot_symbol, spot_exchange)

    recorder = TickRecorder(None, rest, spot_symbol, spot_exchange, expiry, contracts, output_dir)
    ws = OpenAlgoWebSocket(ws_url, api_key,
                           recorder.feed_callback,
                           recorder.open_callback,
                           recorder.close_callback)
    recorder.attach_ws(ws)
    ws.start()
    try:
        recorder.run(run_until_close=not args.no_market_hours)
    finally:
        ws.stop()
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        logging.exception("Recorder stopped: %s", exc)
        raise SystemExit(1)
