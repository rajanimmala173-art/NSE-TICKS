"""Pure helpers for selecting NIFTY weekly option contracts."""
from __future__ import annotations

from dataclasses import dataclass, asdict
from datetime import date, datetime
from typing import Iterable, Mapping, Any

MONTHS_3 = ["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"]

SPOT_SYMBOL = "NIFTY"
SPOT_EXCHANGE = "NSE_INDEX"


def _openalgo_symbol(symbol: str, expiry: date, strike: float, optiontype: str) -> str:
    exp_str = f"{expiry.day:02d}{MONTHS_3[expiry.month - 1]}{expiry.year % 100:02d}"
    strike_s = str(int(strike)) if float(strike).is_integer() else str(strike)
    return f"{symbol}{exp_str}{strike_s}{optiontype}"


def to_openalgo_symbol(contract: Contract) -> str:
    """Build the OpenAlgo symbol string for an option contract.

    Format: [Base][Expiry][Strike][CE/PE], e.g. "NIFTY03DEC2622500CE".
    """
    return _openalgo_symbol(contract.symbol, contract.expiry, contract.strike, contract.optiontype)


def to_openalgo_symbol_from_item(item: Mapping[str, Any]) -> str:
    """Same, from the dict form returned by select_option_window."""
    return _openalgo_symbol(
        str(item["symbol"]), date.fromisoformat(str(item["expiry"])),
        float(item["strike"]), str(item["optiontype"]),
    )


@dataclass(frozen=True)
class Contract:
    exchange: str
    token: str
    lotsize: str
    symbol: str
    tradingsymbol: str
    instrument: str
    expiry: date
    strike: float
    optiontype: str




def parse_expiry(value: str) -> date:
    value = str(value or "").strip()
    if not value:
        raise ValueError("Contract master row has an empty Expiry")
    for fmt in ("%d-%b-%Y", "%Y-%m-%d", "%d-%m-%Y", "%d/%m/%Y", "%d-%b-%y"):
        try:
            return datetime.strptime(value, fmt).date()
        except ValueError:
            pass
    raise ValueError(f"Unsupported expiry date format in scrip master: {value!r}")


def load_nifty_option_rows(rows: Iterable[Mapping[str, str]], today: date) -> tuple[date, list[Contract]]:
    """Return nearest non-expired NIFTY OPTIDX expiry and its CE/PE contracts."""
    contracts: list[Contract] = []
    for row in rows:
        exchange = str(row.get("Exchange", "")).strip().upper()
        symbol = str(row.get("Symbol", "")).strip().upper()
        instrument = str(row.get("Instrument", "")).strip().upper()
        opt_type = str(row.get("Optiontype", "")).strip().upper()
        if exchange != "NFO" or symbol != "NIFTY" or instrument != "OPTIDX" or opt_type not in {"CE", "PE"}:
            continue
        try:
            expiry = parse_expiry(row.get("Expiry", ""))
            strike = float(str(row.get("Strike", "")).replace(",", "").strip())
            token = str(row.get("Token", "")).strip()
            tradingsymbol = str(row.get("Tradingsymbol", "")).strip()
        except (ValueError, TypeError):
            continue
        if expiry < today or not token or not tradingsymbol or strike <= 0:
            continue
        contracts.append(
            Contract(
                exchange=exchange,
                token=token,
                lotsize=str(row.get("Lotsize", "")).strip(),
                symbol=symbol,
                tradingsymbol=tradingsymbol,
                instrument=instrument,
                expiry=expiry,
                strike=strike,
                optiontype=opt_type,
            )
        )
    if not contracts:
        raise RuntimeError(
            "No current/future NIFTY OPTIDX CE/PE contracts found in the Flattrade index-derivatives master. "
            "Refresh the master file or check whether the current expiry is listed."
        )
    expiry = min(c.expiry for c in contracts)
    selected = [c for c in contracts if c.expiry == expiry]
    return expiry, selected


def select_option_window(
    contracts: Iterable[Contract], spot_price: float, strikes_each_side: int = 4
) -> tuple[float, list[dict[str, Any]]]:
    """Select ATM ± N listed strikes and both CE/PE contracts for each strike."""
    if spot_price <= 0:
        raise ValueError("spot_price must be positive")
    rows = list(contracts)
    if not rows:
        raise ValueError("No option contracts supplied")

    by_strike: dict[float, dict[str, Contract]] = {}
    for contract in rows:
        by_strike.setdefault(contract.strike, {})[contract.optiontype] = contract
    strikes = sorted(by_strike)
    atm_index = min(range(len(strikes)), key=lambda i: abs(strikes[i] - spot_price))
    atm = strikes[atm_index]
    start = atm_index - strikes_each_side
    end = atm_index + strikes_each_side
    if start < 0 or end >= len(strikes):
        raise RuntimeError(
            f"Not enough listed strikes around ATM {atm:g}. Needed {strikes_each_side} strikes on both sides; "
            f"available range is {strikes[0]:g}–{strikes[-1]:g}."
        )
    selected_strikes = strikes[start : end + 1]
    selected: list[dict[str, Any]] = []
    for strike_offset, strike in zip(range(-strikes_each_side, strikes_each_side + 1), selected_strikes):
        options = by_strike[strike]
        delta_steps = strike_offset
        for opt_type in ("CE", "PE"):
            contract = options.get(opt_type)
            if contract is None:
                raise RuntimeError(f"Missing {opt_type} contract for NIFTY {strike:g} in expiry {rows[0].expiry.isoformat()}")
            if delta_steps == 0:
                moneyness = "ATM"
                distance = 0
            elif opt_type == "CE":
                moneyness = f"ITM{abs(delta_steps)}" if delta_steps < 0 else f"OTM{delta_steps}"
                distance = abs(delta_steps)
            else:
                moneyness = f"OTM{abs(delta_steps)}" if delta_steps < 0 else f"ITM{delta_steps}"
                distance = abs(delta_steps)
            item = asdict(contract)
            item["expiry"] = contract.expiry.isoformat()
            item["strike"] = strike
            item["moneyness"] = moneyness
            item["strike_distance"] = distance
            item["atm_strike"] = atm
            selected.append(item)
    return atm, selected
