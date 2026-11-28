"""ПРОЛЕТР6 (26.11.2026): денят на цената в data.json (`priceDate`) и в data_meta.json
(`price_as_of`). Досега файлът имаше само часа на пускане (`updated`), а цената беше от
предния търговски ден (ходът на 21.11.2026 11:46 UTC носеше затварянето от 20.11)."""
from __future__ import annotations

import pandas as pd

from fetch_data import build_stale_record, price_dates_meta, process_ticker

INFO = {"symbol": "TEST", "name": "Test Co", "sector": "Information Technology"}


def _prices(last_day="2026-11-20", n=300):
    idx = pd.bdate_range(end=last_day, periods=n)
    return pd.Series([100.0 + i * 0.1 for i in range(n)], index=idx)


def test_record_carries_the_day_of_its_last_bar():
    rec = process_ticker(INFO, _prices("2026-11-20"), None, 1e9, 1000)
    assert rec["priceDate"] == "2026-11-20"
    assert rec["price"] == round(100.0 + 299 * 0.1, 2)


def test_price_as_of_is_the_price_day_not_the_run_time():
    # ходът е в събота 21.11, цените са от петък 20.11
    recs = [process_ticker(dict(INFO, symbol=f"T{i}"), _prices("2026-11-20"), None, 1e9, 1000)
            for i in range(3)]
    meta = {"updated": "2026-11-21 11:46 UTC"}
    meta.update(price_dates_meta(recs))
    assert meta["price_as_of"] == "2026-11-20"
    assert meta["price_as_of_count"] == 3
    assert meta["updated"].startswith("2026-11-21")


def test_a_name_behind_is_counted_not_hidden():
    recs = [{"priceDate": "2026-11-20", "stale": False},
            {"priceDate": "2026-11-20", "stale": False},
            {"priceDate": "2026-11-19", "stale": False}]
    m = price_dates_meta(recs)
    assert m["price_as_of"] == "2026-11-20" and m["price_as_of_count"] == 2
    assert m["price_dates"] == {"2026-11-19": 1, "2026-11-20": 2}


def test_stale_record_keeps_its_old_day_and_does_not_set_price_as_of():
    old = {"symbol": "OLD", "name": "Old", "sector": "Energy", "priceDate": "2026-11-13",
           "stale": False}
    stale = build_stale_record(old, {"name": "Old", "sector": "Energy"})
    assert stale["priceDate"] == "2026-11-13" and stale["stale"] is True
    m = price_dates_meta([stale, {"priceDate": "2026-11-20", "stale": False}])
    assert m["price_as_of"] == "2026-11-20"
    assert m["price_dates"] == {"2026-11-13": 1, "2026-11-20": 1}


def test_old_stale_record_without_the_field_is_named_unknown():
    m = price_dates_meta([{"stale": True}, {"priceDate": "2026-11-20", "stale": False}])
    assert m["price_dates"] == {"2026-11-20": 1, "unknown": 1}
