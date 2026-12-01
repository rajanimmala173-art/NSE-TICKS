# HOW TO USE — NSE tick recorder (via OpenAlgo)

Step-by-step guide for running the recorder and reading its output. This is the
practical companion to `README.md`.

## What this tool does

- Records **NIFTY 50 spot** ticks from your local OpenAlgo server's WebSocket feed.
- Records **NIFTY weekly options**: CE + PE at ATM, 4 ITM and 4 OTM strikes
  (18 option contracts), auto-recentering when the ATM strike moves.
- Saves raw feed frames to a daily NDJSON file — nothing is altered or
  forward-filled.

Data path: Flattrade (the broker session inside OpenAlgo) → OpenAlgo
WebSocket proxy → this recorder.

## 1. Requirements

- OpenAlgo server running locally (`http://127.0.0.1:5001`, WebSocket feed on
  `ws://127.0.0.1:9999`) with your **Flattrade broker session logged in**.
- An OpenAlgo **API key** (create it in the OpenAlgo UI).
- Python 3.10+.

## 2. Install

```powershell
cd "C:\Users\Raja\Desktop\NSE TICKS"

py -3.11 -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

No Flattrade API clone is needed — the recorder talks to OpenAlgo only.

## 3. Configure credentials

```powershell
Copy-Item .env.example .env
notepad .env
```

Set these values:

| Variable | What it is |
|---|---|
| `OPENALGO_APIKEY` | Your OpenAlgo API key (from the OpenAlgo UI). |
| `OPENALGO_BASE` | REST base URL, default `http://127.0.0.1:5001/api/v1`. |
| `OPENALGO_WS_URL` | WebSocket feed URL, default `ws://127.0.0.1:9999`. |
| `NIFTY_SPOT_SYMBOL` | Spot symbol for NIFTY 50, default `NIFTY`. |
| `NIFTY_SPOT_EXCHANGE` | Spot exchange, default `NSE`. |
| `DATA_DIR` | Folder for daily recordings, default `data`. |

Never paste the API key into source code, screenshots, or chat. The Flattrade
daily access token lives inside OpenAlgo (refresh it in OpenAlgo each trading
day) — the recorder never sees it.

## 4. Run the recorder

### Normal trading-day run

```powershell
python run_recorder.py
```

- Requires the OpenAlgo server to be running with an active Flattrade session.
- Waits until **09:15 IST**, stops automatically at **15:30 IST**.
- Keep it running all day (Task Scheduler recommended).

### Test / preview run outside market hours

```powershell
python run_recorder.py --start-now --no-market-hours
```

- `--start-now` — skip the wait until 09:15 IST.
- `--no-market-hours` — don't stop at 15:30 IST.
- These flags don't create ticks when the exchange is closed; they only let the
  process run for controlled tests.

## 5. Output files

Each day creates a folder:

```text
data/2026-12-01/
    Nfo_Index_Derivatives.csv   # Flattrade contract-master snapshot used that run
    instruments.json            # expiry, active strikes, symbol mapping
    ticks.ndjson                # append-only feed frames + system events
```

Each `feed_update` record has:

- `received_at_ist` — local receive timestamp, plus `receive_epoch_ns` and `receive_monotonic_ns`.
- `instrument` — spot/CE/PE, expiry, strike, ITM/ATM/OTM label.
- `raw_feed` — the untouched OpenAlgo market-data message as received.

To reconstruct latest state per symbol: merge messages in receive order, updating
only the fields present in each message.

## 6. Quality check

```powershell
python qc.py data\2026-12-01\ticks.ndjson
```

Report shows: total records, malformed lines, max dropped callbacks, system
events, frame counts per symbol/mode, and per-symbol receive window + largest
gap. A quiet symbol isn't proof of packet loss — it may just have had no new
update in that interval.

## 7. Run tests

```powershell
python -m unittest discover -s tests -v
# or
python -m pytest tests/ -v
```

## 8. Backtesting / replay when market is closed

The recorder saves every tick as it arrived. When the market is closed, you can
feed those same recorded ticks back into the OpenAlgo engine (strategies, Flow,
sandbox, dashboard) exactly as they were received:

```powershell
python replay_ticks.py data\2026-12-01\ticks.ndjson
```

- Replays the recorded ticks in their **original timing** (same-to-same).
- `--speed 10` replays 10× faster; `--burst` publishes as fast as possible.
- `--loop` repeats forever until Ctrl+C (useful for continuous backtesting).
- `--rebase-timestamps` shifts each tick's timestamp to now so the engine sees
  fresh data while the values stay identical.
- It publishes onto OpenAlgo's internal ZMQ market-data bus (default
  `127.0.0.1:9555`, overridable with `--zmq-host` / `--zmq-port`), so the
  engine receives the ticks through the same path as live broker data.

## 9. Troubleshooting

| Symptom | Fix |
|---|---|
| `Set OPENALGO_APIKEY in .env` | Add your OpenAlgo API key to `.env`. |
| `OpenAlgo could not quote NSE:NIFTY … broker session in OpenAlgo is active` | Log into the broker (Flattrade) inside OpenAlgo so a live session exists. |
| `OpenAlgo WebSocket authentication failed` | API key is wrong, or `OPENALGO_WS_URL` port doesn't match the server's `WEBSOCKET_PORT`. |
| Subscribed but no ticks | Broker session inactive or market closed — check `instruments.json` and the `qc.py` report. |
| Recorder stopped early | In normal mode the recorder stops at 15:30 IST by design. |

## Daily checklist

1. Make sure OpenAlgo is running and the Flattrade session/token is fresh.
2. Verify `.env` has the OpenAlgo API key.
3. Start `python run_recorder.py` before 09:15 IST (or via Task Scheduler).
4. At close, run `python qc.py data\<date>\ticks.ndjson`.
5. Keep `.env` out of git (it is already gitignored).
