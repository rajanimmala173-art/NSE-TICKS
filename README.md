# NIFTY 50 + option-window WebSocket recorder (Flattrade)

This project records Flattrade WebSocket feed messages for:

- NIFTY 50 spot index (`NSE|<NIFTY_SPOT_TOKEN>`).
- The nearest non-expired NIFTY weekly option expiry.
- CE and PE at **4 listed strikes ITM, ATM, and 4 listed strikes OTM**: 9 strikes × 2 option types = **18 option contracts**, plus the spot index.
- The option window recentres when the nearest ATM strike changes. New contracts are subscribed before old ones are unsubscribed. Old contracts' already-recorded frames remain in the file.

## Important meaning of “tick”

This saves every callback message received from Flattrade's Noren touchline WebSocket (`tk` initial snapshot and `tf` partial field updates). A `tf` message can contain only the fields that changed, so the recorder preserves the untouched raw message exactly as it arrived. It does **not** reconstruct official NSE order-by-order multicast data or guarantee every exchange trade event is delivered. Treat it as the Flattrade broker feed stream, not a licensed NSE tick-by-tick archive.

## 1. Install

Use Python 3.10 or newer. In PowerShell:

```powershell
cd path\to\nifty_tick_recorder
py -3.11 -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt

# Clone Flattrade's official Python API source inside this project:
git clone https://github.com/flattrade/pythonAPI.git vendor\pythonAPI
pip install -r vendor\pythonAPI\requirements.txt
```

If PowerShell blocks activation for this terminal, run:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.venv\Scripts\Activate.ps1
```

The recorder imports `api_helper.py` from that official clone. Keep the vendor directory in place.

## 2. Configure credentials

```powershell
Copy-Item .env.example .env
notepad .env
```

Set:

- `FLATTRADE_USER_ID`: your Flattrade user ID.
- `FLATTRADE_TOKEN`: today's Flattrade API access token.
- `NIFTY_SPOT_TOKEN`: defaults to `26000`; the script calls `get_quotes("NSE", token)` and checks the returned symbol contains `NIFTY` before it starts. If the check fails, use the correct NIFTY 50 index token shown by Flattrade's Search Scrip/quote response.

Do not paste the token into source code, screenshots, or chat. Flattrade's official API setup page says the access token expires daily at 05:00 IST, so generate a fresh token each trading day.

## 3. Start the recorder

```powershell
python run_recorder.py
```

Normal mode waits until 09:15 IST and stops at 15:30 IST. Start it before the open, after generating today's token. For a controlled test outside market hours:

```powershell
python run_recorder.py --start-now --no-market-hours
```

The test flags do not create market ticks when the exchange is closed; they only keep the process running if the feed sends messages.

## Use the WebSocket already running in your trading bot (recommended when possible)

If your trading bot already has an open Flattrade WebSocket, do not start a second one until you have checked your account's allowed concurrent connections. Instead, create the `TickRecorder` using the **same** `api` object and forward each existing feed callback to it. Run the recorder worker on a separate thread. Example integration pattern (adapt names to your bot):

```python
import threading
from datetime import date
from pathlib import Path

from run_recorder import TickRecorder, download_master, now_ist
from recorder_core import load_nifty_option_rows

# Your existing authenticated Flattrade `api` object is reused here.
today = now_ist().date()
out = Path("data") / today.isoformat()
master_rows = download_master(out)
expiry, nifty_contracts = load_nifty_option_rows(master_rows, today)

recorder = TickRecorder(
    api=api,
    spot_token="26000",  # confirm this token with api.get_quotes("NSE", "26000")
    expiry=expiry,
    contracts=nifty_contracts,
    output_dir=out,
    unsubscribe_old=False,  # avoids unsubscribing a strike your trading bot may also use
)
threading.Thread(
    target=recorder.run,
    kwargs={"run_until_close": True, "start_websocket": False},
    daemon=True,
).start()

# In your EXISTING market-data callback, forward the raw message as well as
# continuing your current trading logic.
def event_handler_feed_update(tick_data):
    recorder.feed_callback(tick_data)
    existing_trading_logic(tick_data)

# In your EXISTING socket-open callback, forward the open event.
def open_callback():
    recorder.open_callback()
    existing_socket_open_logic()
```

In this mode, keep `unsubscribe_old=False` so the recorder does not remove tokens that your strategy may share. This will retain earlier strikes in the feed subscription for that session and will use more subscriptions as ATM moves. Integrate the recorder callbacks into the same `start_websocket(...)` call that your bot already makes; do not call `start_websocket` a second time.

## 4. Output files

A daily folder is created, for example:

```text
data/2026-12-01/
    Nfo_Index_Derivatives.csv   # exact master snapshot used for the run
    instruments.json           # expiry, active strikes, token/symbol mapping
    ticks.ndjson                # append-only feed frames and system events
```

Each `feed_update` record includes:

- local receive timestamp (`received_at_ist`), wall-clock nanoseconds, and monotonic receive clock;
- instrument metadata (spot/CE/PE, expiry, strike, ITM/ATM/OTM label);
- the untouched original WebSocket dictionary in `raw_feed`.

The raw `tk`/`tf` messages are intentionally not forward-filled or rewritten. To build a latest-state view, merge messages for each token in receive order, updating only fields present in each new message.

## 5. Quality check

```powershell
python qc.py data\2026-12-01\ticks.ndjson
```

The report shows frame counts, lifecycle events, malformed lines, callback queue-drop count, and receive-time gaps. A quiet token is not automatically evidence of packet loss: an option may simply have had no new feed update during that interval.

## Operational notes

- Refreshing the Flattrade contract master at startup avoids hardcoded option tokens and automatically picks the nearest available expiry.
- NIFTY spot token `26000` is configurable and is checked at startup; don't ignore a mismatch.
- This recorder only subscribes to market data. It does not place, modify, or cancel orders, and it does not read or change your existing trading bot.
- Run only one recorder instance per Flattrade session unless Flattrade confirms the permitted simultaneous WebSocket/subscription limits for your account.
- Flattrade's API terms and fair-use limits apply. Keep the recordings for permitted personal trading/analysis use; do not redistribute market data without the required rights/permissions.
- Use Task Scheduler to launch `python run_recorder.py` on each trading day after the daily token has been generated. Also configure a log/alert if the process exits early.

## Run unit tests

```powershell
python -m unittest discover -s tests -v
```
