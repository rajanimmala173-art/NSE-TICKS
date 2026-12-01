# NIFTY 50 + option-window WebSocket recorder (via OpenAlgo)

This project records market-data messages from your local **OpenAlgo** server
(which is connected to Flattrade as the broker) for:

- NIFTY 50 spot index (symbol `NIFTY` on `NSE`).
- The nearest non-expired NIFTY weekly option expiry.
- CE and PE at **4 listed strikes ITM, ATM, and 4 listed strikes OTM**: 9 strikes × 2 option types = **18 option contracts**, plus the spot index.
- The option window recentres when the nearest ATM strike changes. New contracts are subscribed before old ones are unsubscribed. Old contracts' already-recorded frames remain in the file.

## Important meaning of “tick”

The recorder saves every callback message received from OpenAlgo's WebSocket
feed (normalized `market_data` frames carrying LTP/quote fields). It preserves
the raw message exactly as it arrived. It does **not** reconstruct official NSE
order-by-order multicast data or guarantee every exchange trade event is
delivered. Treat it as the broker feed stream replayed through OpenAlgo, not a
licensed NSE tick-by-tick archive.

## 1. Install

Use Python 3.10 or newer. In PowerShell:

```powershell
cd path\to\nifty_tick_recorder
py -3.11 -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

If PowerShell blocks activation for this terminal, run:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.venv\Scripts\Activate.ps1
```

There is no Flattrade API clone to set up — the recorder talks only to your local OpenAlgo server.

## 2. Configure credentials

```powershell
Copy-Item .env.example .env
notepad .env
```

Set:

- `OPENALGO_APIKEY`: your OpenAlgo API key (generated in the OpenAlgo web UI).
- `OPENALGO_BASE`: REST base URL, defaults to `http://127.0.0.1:5001/api/v1`.
- `OPENALGO_WS_URL`: WebSocket feed URL, defaults to `ws://127.0.0.1:9999`.
- `NIFTY_SPOT_SYMBOL` / `NIFTY_SPOT_EXCHANGE`: default to `NIFTY` / `NSE`; startup verifies the spot quote before recording.

The Flattrade daily access token is managed inside OpenAlgo (its broker login),
not in this project. Refresh it in OpenAlgo each trading day; the recorder never
sees it.

## 3. Start the recorder

Prerequisites: the OpenAlgo server is running and the Flattrade broker session
inside it is active.

```powershell
python run_recorder.py
```

Normal mode waits until 09:15 IST and stops at 15:30 IST. Start it before the open, with OpenAlgo's broker session active. For a controlled test outside market hours:

```powershell
python run_recorder.py --start-now --no-market-hours
```

The test flags do not create market ticks when the exchange is closed; they only keep the process running if the feed sends messages.

## Use the recorder with your own OpenAlgo client

The recorder opens its own authenticated WebSocket to OpenAlgo
(`ws://127.0.0.1:9999`). If you already have an OpenAlgo WebSocket client (or a
strategy host), you can instead subscribe to the same symbols in your own code
and forward each incoming `market_data` message to
`TickRecorder.feed_callback(tick)` (and `open_callback()` when the socket
opens). Use `unsubscribe_old=False` so subscriptions your other code shares are
not removed when the option window recenters.

## 4. Output files

A daily folder is created, for example:

```text
data/2026-12-01/
    Nfo_Index_Derivatives.csv   # exact Flattrade master snapshot used for the run
    instruments.json           # expiry, active strikes, symbol mapping
    ticks.ndjson                # append-only feed frames and system events
```

Each `feed_update` record includes:

- local receive timestamp (`received_at_ist`), wall-clock nanoseconds, and monotonic receive clock;
- instrument metadata (spot/CE/PE, expiry, strike, ITM/ATM/OTM label);
- the untouched original WebSocket message in `raw_feed`.

The raw messages are intentionally not forward-filled or rewritten. To build a latest-state view, merge messages for each symbol in receive order, updating only fields present in each new message.

## 5. Quality check

```powershell
python qc.py data\2026-12-01\ticks.ndjson
```

The report shows frame counts, lifecycle events, malformed lines, callback queue-drop count, and receive-time gaps. A quiet symbol is not automatically evidence of packet loss: it may simply have had no new feed update during that interval.

## Operational notes

- The recorder downloads the Flattrade contract master at startup to pick the nearest available expiry and strikes; option subscriptions are sent as OpenAlgo symbol strings (e.g. `NIFTY03DEC2622500CE`).
- NIFTY spot symbol `NIFTY` / exchange `NSE` is configurable and is checked at startup; don't ignore a mismatch.
- This recorder only subscribes to market data. It does not place, modify, or cancel orders, and it does not read or change your trading bot.
- Run one recorder instance against OpenAlgo; the broker session inside OpenAlgo must stay logged in for the feed to flow.
- Flattrade's API terms and fair-use limits apply. Keep the recordings for permitted personal trading/analysis use; do not redistribute market data without the required rights/permissions.
- Use Task Scheduler to launch `python run_recorder.py` on each trading day after the OpenAlgo broker session is active. Configure a log/alert if the process exits early.

## Run unit tests

```powershell
python -m unittest discover -s tests -v
```
