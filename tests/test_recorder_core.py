from datetime import date
import unittest

from recorder_core import Contract, load_nifty_option_rows, select_option_window


def make_contract(strike: float, optiontype: str, token: str) -> Contract:
    return Contract(
        exchange="NFO", token=token, lotsize="75", symbol="NIFTY",
        tradingsymbol=f"NIFTYTEST{strike}{optiontype}", instrument="OPTIDX",
        expiry=date(2026, 12, 3), strike=strike, optiontype=optiontype,
    )


class TestRecorderCore(unittest.TestCase):
    def test_window_is_4_otm_and_4_itm_plus_atm_for_both_sides(self):
        contracts = [
            make_contract(strike, option, f"{strike}-{option}")
            for strike in range(22000, 23001, 50)
            for option in ("CE", "PE")
        ]
        atm, selected = select_option_window(contracts, 22512.0, 4)
        assert atm == 22500
        assert len(selected) == 18
        assert sum(x["optiontype"] == "CE" for x in selected) == 9
        assert sum(x["optiontype"] == "PE" for x in selected) == 9
        assert {x["moneyness"] for x in selected if x["optiontype"] == "CE"} == {
            "ATM", "ITM1", "ITM2", "ITM3", "ITM4", "OTM1", "OTM2", "OTM3", "OTM4"
        }
        assert {x["moneyness"] for x in selected if x["optiontype"] == "PE"} == {
            "ATM", "ITM1", "ITM2", "ITM3", "ITM4", "OTM1", "OTM2", "OTM3", "OTM4"
        }

    def test_master_chooses_nearest_expiry_and_nifty_options_only(self):
        rows = [
            {"Exchange": "NFO", "Token": "1", "Lotsize": "75", "Symbol": "NIFTY", "Tradingsymbol": "A",
             "Instrument": "OPTIDX", "Expiry": "03-DEC-2026", "Strike": "22500", "Optiontype": "CE"},
            {"Exchange": "NFO", "Token": "2", "Lotsize": "75", "Symbol": "NIFTY", "Tradingsymbol": "B",
             "Instrument": "OPTIDX", "Expiry": "03-DEC-2026", "Strike": "22500", "Optiontype": "PE"},
            {"Exchange": "NFO", "Token": "3", "Lotsize": "75", "Symbol": "BANKNIFTY", "Tradingsymbol": "C",
             "Instrument": "OPTIDX", "Expiry": "03-DEC-2026", "Strike": "50000", "Optiontype": "CE"},
            {"Exchange": "NFO", "Token": "4", "Lotsize": "75", "Symbol": "NIFTY", "Tradingsymbol": "D",
             "Instrument": "OPTIDX", "Expiry": "26-NOV-2026", "Strike": "22500", "Optiontype": "CE"},
        ]
        expiry, contracts = load_nifty_option_rows(rows, date(2026, 12, 1))
        assert expiry == date(2026, 12, 3)
        assert {x.token for x in contracts} == {"1", "2"}
