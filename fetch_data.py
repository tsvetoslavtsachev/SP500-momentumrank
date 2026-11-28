# MomentumRank S&P 500 — fetch_data.py v10
#
# Промени спрямо v9:
# - Phase 1.5: Retry missing tickers с threads=False (избягва SQLite contention)
# - Stale record fallback: ако даден тикер няма fresh prices, но съществува
#   в предишния data.json, запазваме предишния запис с "stale": true
#   → това гарантира правилен weight normalization и ranking дори при failure
# - Двустепенен threshold: fresh_rate (warn) + total_rate (hard fail)
# - Enriched meta: fresh/stale/retry counters
# - МЕТ1 (22.11.2026): компания с няколко класа акции (Alphabet, News Corp, Fox) влиза в
#   weight веднъж: всеки клас тежи с цена × своите акции (classShares). marketCap и
#   size score не са пипнати.
#
# Споделено ядро: общата price-math + Yahoo plumbing е в momentum_core.py
# (vendored, byte-identical с stoxx600-momentumrank — виж diff-журнала в
# tsachev-ops). US-специфики ОСТАВАТ тук: Phase 0 constituent discovery,
# Phase 2 marketCap fundamentals, size score от marketCap, rf=4.5%, output
# schema, meta блок.

import json
import math
import random
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from io import StringIO

# Печатът, не логиката: под Windows конзолата е cp1252 и стрелката в отчета
# гърми с UnicodeEncodeError, тоест скриптът пада СЛЕД като е свалил данните.
# В GitHub Actions потокът вече е UTF-8, затова там това е без ефект.
for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8")
    except (AttributeError, ValueError):
        pass

import pandas as pd
import requests
import yfinance as yf

from momentum_core import (
    HAS_CURL_CFFI,
    bulk_download_prices,
    calc_drawdown,
    calc_return,
    calc_sharpe,
    calc_volatility,
    load_previous_data,
    make_session,
    momentum_blend,
    _is_missing,
)

# INIT-22 P9 strangler: read canonical daily Close+Volume FROM the price-archive (base) first,
# keeping the OLD bulk_download_prices as a CLOSED fallback so production never stops. ONE canonical
# reader (collectors/price/consumer.py) shared by every consumer; if collectors/data-core are not
# importable (a bare local run, no archive checkout) we degrade to the pure fetch. The CI guard
# (assert_base_sourced.py), gated on the read PATs, fails RED on a silent mass-fallback.
# normalize_currency=False: S&P 500 is pure USD (no GBX names) -> a no-op, passed explicitly only to
# mirror the byte-identical stoxx600-momentumrank twin's call.
try:
    from collectors.price.consumer import load_ohlcv_base_first
    _HAVE_BASE = True
except ImportError:
    _HAVE_BASE = False

# ── Config ────────────────────────────────────────────────────────────────────
OUTPUT_FILE = "data.json"
META_FILE = "data_meta.json"
PRICE_SOURCE_FILE = "price_source.json"
LOOKBACK_DAYS = 400

# Risk-free rate for Sharpe — US/EU parameter (S&P 500 ≈ US T-bill). Passed
# explicitly into momentum_core.calc_sharpe; the EU twin uses 2.5% (≈ Bund).
RF = 0.045

# Fundamentals loop
MCAP_SLEEP = (0.2, 0.5)
MCAP_MAX_RETRIES = 3

# Threshold logic
MIN_TOTAL_RATE = 0.60   # fresh + stale под това → hard fail, пази стария data.json
MIN_FRESH_RATE = 0.95   # fresh под това → warn в meta, но commit-ваме

SECTOR_MAP = {
    "Information Technology": "Technology",
    "Health Care": "Healthcare",
    "Financials": "Financial Services",
    "Consumer Discretionary": "Consumer Cyclical",
    "Consumer Staples": "Consumer Defensive",
    "Communication Services": "Communication Services",
    "Materials": "Basic Materials",
    "Industrials": "Industrials",
    "Real Estate": "Real Estate",
    "Energy": "Energy",
    "Utilities": "Utilities",
}


# ── S&P 500 list ──────────────────────────────────────────────────────────────
def get_sp500_tickers():
    url = (
        "https://raw.githubusercontent.com/datasets/s-and-p-500-companies"
        "/main/data/constituents.csv"
    )
    resp = requests.get(url, timeout=15)
    resp.raise_for_status()
    df = pd.read_csv(StringIO(resp.text))
    df.columns = [c.strip() for c in df.columns]

    records = []
    for _, row in df.iterrows():
        sym = str(row.get("Symbol", row.iloc[0])).strip().replace(".", "-")
        name = str(row.get("Name", row.iloc[1])).strip()
        raw_s = str(row.get("Sector", row.iloc[2])).strip()
        sector = SECTOR_MAP.get(raw_s, raw_s)
        records.append({"symbol": sym, "name": name, "sector": sector})
    return records


# ── Phase 2: Fundamentals ─────────────────────────────────────────────────────
def fetch_fundamentals(symbol, session=None):
    for attempt in range(1, MCAP_MAX_RETRIES + 1):
        try:
            ticker = yf.Ticker(symbol, session=session) if session else yf.Ticker(symbol)
            market_cap = 0
            avg_volume = 0

            try:
                fi = ticker.fast_info
                market_cap = int(getattr(fi, "market_cap", 0) or 0)
                avg_volume = int(getattr(fi, "three_month_average_volume", 0) or 0)
            except Exception:
                pass

            if market_cap == 0 or avg_volume == 0:
                try:
                    info = ticker.info
                    if market_cap == 0:
                        market_cap = int(info.get("marketCap", 0) or 0)
                    if avg_volume == 0:
                        avg_volume = int(
                            info.get("averageDailyVolume3Month", 0)
                            or info.get("averageVolume", 0)
                            or 0
                        )
                except Exception:
                    pass

            return market_cap, avg_volume

        except Exception as e:
            err = str(e).lower()
            is_rate_limit = "rate" in err or "429" in err or "too many" in err
            if is_rate_limit and attempt < MCAP_MAX_RETRIES:
                wait = 5 * (2 ** attempt) + random.uniform(0, 2)
                print(f"    {symbol}: rate limited, wait {wait:.1f}s")
                time.sleep(wait)
                continue
            if attempt >= MCAP_MAX_RETRIES:
                return 0, 0

    return 0, 0


# ── Класовете акции: една компания влиза в теглото веднъж (МЕТ1, 22.11.2026) ──
# Yahoo дава на всеки клас пазарната капитализация на ЦЯЛАТА компания
# (fast_info.market_cap = цена × implied shares на всички класове). Alphabet
# влизаше два пъти (GOOGL 4,92 + GOOG 4,90). За теглото всеки клас носи само
# своя дял: цена × акциите в обращение ОТ ТОЗИ КЛАС (info.sharesOutstanding).
# marketCap в реда остава непроменен: той храни size score (методът не се пипа)
# и колоната Mkt Cap на страницата.
_CLASS_RE = re.compile(r"^(?P<base>.+?)\s*\(Class [A-Z]\)\s*$")


def share_class_groups(tickers):
    """{symbol: (base_name, n_classes)} за символите, чиято компания има поне
    два реда в списъка. Познава ги по името от списъка: „X (Class A)“."""
    by_base = {}
    for t in tickers:
        m = _CLASS_RE.match(t.get("name", ""))
        if m:
            by_base.setdefault(m.group("base").strip().lower(), []).append(t["symbol"])
    groups = {}
    for base, syms in by_base.items():
        if len(syms) >= 2:
            for s in syms:
                groups[s] = (base, len(syms))
    return groups


def fetch_class_shares(symbol, session=None):
    """Акциите в обращение само от този клас; 0 при неуспех."""
    for attempt in range(1, MCAP_MAX_RETRIES + 1):
        try:
            ticker = yf.Ticker(symbol, session=session) if session else yf.Ticker(symbol)
            return int(ticker.info.get("sharesOutstanding", 0) or 0)
        except Exception:
            if attempt < MCAP_MAX_RETRIES:
                time.sleep(2 * attempt)
    return 0


def compute_weights(results, groups):
    """Слага r["weight"] (в проценти, сбор 100) на всички редове.

    Обикновен ред: тегло по marketCap. Ред от група класове: по цена × classShares;
    ако за реда няма classShares, по marketCap / броя класове (компанията пак
    влиза веднъж, само делът между класовете е по-груб). r["weightBasis"] казва
    кое е ползвано за реда от група."""
    caps = {}
    for r in results:
        sym = r["symbol"]
        mcap = r.get("marketCap", 0) or 0
        if mcap <= 0:
            caps[sym] = 0.0
            continue
        if sym in groups:
            shares = r.get("classShares", 0) or 0
            price = r.get("price") or 0
            if shares > 0 and price > 0:
                caps[sym] = price * shares
                r["weightBasis"] = "classShares"
            else:
                caps[sym] = mcap / groups[sym][1]
                r["weightBasis"] = "marketCap/classes"
        else:
            caps[sym] = float(mcap)
    total_cap = sum(caps.values())
    for r in results:
        c = caps.get(r["symbol"], 0.0)
        r["weight"] = round(c / total_cap * 100, 4) if total_cap > 0 and c > 0 else 0.0
    return results


# ── Momentum score (US size score from marketCap) ─────────────────────────────
def size_score_from_mcap(market_cap):
    """marketCap → size score [0-100]. US-specific size source; the EU twin uses
    size_score_from_weight (iShares weight). Both feed momentum_core.momentum_blend."""
    if market_cap >= 200e9:
        return 100
    elif market_cap >= 50e9:
        return 75
    elif market_cap >= 10e9:
        return 50
    elif market_cap > 0:
        return 25
    else:
        return 50


def calc_momentum_score(r1m, r3m, r6m, r12m, vol, sharpe, market_cap):
    """US wrapper: marketCap → size_score → shared momentum_blend. The (r1m..vol,
    sharpe) blend is identical to the EU twin; only the size source differs."""
    return momentum_blend(r1m, r3m, r6m, r12m, vol, sharpe, size_score_from_mcap(market_cap))


# ── Обработка на един тикер ───────────────────────────────────────────────────
def process_ticker(info, prices, volumes, market_cap, avg_volume):
    sym = info["symbol"]
    if prices is None or len(prices) < 60:
        return None

    if avg_volume == 0 and volumes is not None and len(volumes) > 0:
        lookback_vol = volumes.iloc[-63:] if len(volumes) >= 63 else volumes
        if (lookback_vol > 0).any():
            avg_volume = int(lookback_vol[lookback_vol > 0].mean())

    r1m = calc_return(prices, 21)
    r3m = calc_return(prices, 63)
    r6m = calc_return(prices, 126)
    r12m = calc_return(prices, 252, skip=21)  # canonical 12-1 skip-month (audit 2026-07-07, П2б)
    vol = calc_volatility(prices)
    shp = calc_sharpe(prices, RF)
    dd = calc_drawdown(prices)

    price = round(float(prices.iloc[-1]), 2)
    price_date = pd.Timestamp(prices.index[-1]).strftime("%Y-%m-%d")   # ПРОЛЕТР6
    day_chg = round((prices.iloc[-1] / prices.iloc[-2] - 1) * 100, 2) if len(prices) >= 2 else 0.0

    p52 = prices.iloc[-252:] if len(prices) >= 252 else prices
    high52 = round(float(p52.max()), 2)
    low52 = round(float(p52.min()), 2)
    dd52 = round((price - high52) / high52 * 100, 2) if high52 > 0 else 0.0

    score = calc_momentum_score(r1m, r3m, r6m, r12m, vol, shp, market_cap)

    # Flag stocks whose return windows could not all be computed (e.g. a recent
    # index addition with < 12m of history). Their score is reweighted onto the
    # windows that exist, but consumers should know it is based on partial data.
    n_missing_ret = sum(1 for v in (r1m, r3m, r6m, r12m) if _is_missing(v))
    data_quality = "ok" if n_missing_ret == 0 else "partial_history"

    return {
        "symbol": sym,
        "name": info["name"],
        "sector": info["sector"],
        "price": price,
        "priceDate": price_date,
        "marketCap": market_cap,
        "return12m": r12m,
        "return6m": r6m,
        "return3m": r3m,
        "return1m": r1m,
        "volatility": vol,
        "avgVolume": avg_volume,
        "dayChange": day_chg,
        "sharpe": shp,
        "drawdown": dd,
        "high52w": high52,
        "low52w": low52,
        "drawdown52w": dd52,
        "momentumScore": score,
        "weight": 0.0,
        "stale": False,
        "dataQuality": data_quality,
    }


# ── ПРОЛЕТР6: денят на цената ─────────────────────────────────────────────────
def price_dates_meta(results):
    """The day the prices are from (26.11.2026, реш. Ц.). Each record carries its own
    `priceDate` (its last bar); a stale record keeps the day of the record it copies.
    `price_as_of` is the latest day among the FRESH records, `price_as_of_count` how many
    fresh records are on it, `price_dates` the count per day over all records (a name
    behind the rest is then visible, not silent). `updated` stays the run time."""
    fresh = [r.get("priceDate") for r in results if not r.get("stale") and r.get("priceDate")]
    allp = [r.get("priceDate") or "unknown" for r in results]
    as_of = max(fresh) if fresh else None
    counts = {}
    for d in allp:
        counts[d] = counts.get(d, 0) + 1
    return {
        "price_as_of": as_of,
        "price_as_of_count": sum(1 for d in fresh if d == as_of),
        "price_dates": dict(sorted(counts.items())),
    }


# ── Stale fallback: запази предишен запис за липсващи тикери ─────────────────
def build_stale_record(prev_record, current_info):
    """
    Копира предишен запис и го маркира като stale.
    current_info идва от актуалния S&P 500 list — в случай че името/секторът
    са се променили, актуализираме тези две полета от текущия source.
    """
    rec = dict(prev_record)  # shallow copy
    rec["name"] = current_info["name"]
    rec["sector"] = current_info["sector"]
    rec["stale"] = True
    rec["weight"] = 0.0  # ще се преизчисли в main()
    # rank ще се преизчисли в main()
    return rec


# ── INIT-22 P9 strangler helpers ───────────────────────────────────────────────
def _naive(ts):
    """The consumer compares against a tz-naive archive index; main() builds tz-aware UTC datetimes
    (datetime.now(timezone.utc)). Strip the tz so the window clip does not raise on a naive/aware
    comparison."""
    t = pd.Timestamp(ts)
    return t.tz_localize(None) if t.tz is not None else t


def _base_first_price_data(records, start_dt, end_dt, session, source_acc):
    """Base-first {sym:{'prices':Series,'volumes':Series}} mirroring bulk_download_prices' shape,
    with the OLD bulk_download_prices as a CLOSED fallback (P9 strangler -- production NEVER stops:
    it degrades to the old fetch when the base reader is unimportable AND on ANY base-read exception).
    normalize_currency=False: S&P 500 is pure USD (no GBX), so the flag is a no-op -- passed only to
    mirror the byte-identical stoxx600-momentumrank twin. Every REQUESTED symbol is recorded in
    ``source_acc`` ('base'|'fetch'|'missing') -- one neither the archive nor the fallback served is
    stamped 'missing' (the consumer pops it from its own map, so without this it would evaporate and
    the guard's base-fraction floor would not see it). Returns (price_data, recovered); ``recovered``
    is 0 in base mode (return-arity parity with bulk_download_prices). Fundamentals (marketCap /
    avgVolume) are a SEPARATE phase fetched live in main() and untouched by this base-first leg."""
    symbols = [r["symbol"] for r in records]

    def _pure_fetch():
        # The OLD path: bulk_download_prices for the whole set (the CLOSED fallback). Used when the
        # base reader is unimportable AND when a base read raises -- the strangler degrades, never
        # hard-stops.
        price_data, recovered = bulk_download_prices(records, start_dt, end_dt, session=session)
        for s in symbols:
            source_acc[s] = "fetch" if s in price_data else "missing"
        return price_data, recovered

    if not _HAVE_BASE:
        return _pure_fetch()

    def _fallback(missing, period=None):
        # bulk_download_prices wants records (with 'symbol') + start/end/session and returns
        # {sym:{'prices','volumes'}}; adapt to the consumer's dict{field -> DataFrame} contract.
        fb, _ = bulk_download_prices([{"symbol": s} for s in missing], start_dt, end_dt,
                                     session=session)
        close = pd.DataFrame({s: d["prices"] for s, d in fb.items()})
        vol = pd.DataFrame({s: d["volumes"] for s, d in fb.items()})
        return {"Close": close, "Volume": vol}

    try:
        ohlcv, source_map = load_ohlcv_base_first(
            symbols, fetch_fallback=_fallback, start=_naive(start_dt), end=_naive(end_dt),
            normalize_currency=False)
    except Exception as e:  # noqa: BLE001 -- strangler: ANY base failure degrades to the old fetch
        print(f"  WARN: base read raised ({e!r}); degrading to yfinance (strangler).")
        return _pure_fetch()

    source_acc.update(source_map)
    close = ohlcv.get("Close", pd.DataFrame())
    vol = ohlcv.get("Volume", pd.DataFrame())
    # Reshape dict{field -> DataFrame} back to the {sym:{'prices','volumes'}} the Phase 3 loop wants,
    # mirroring bulk_download_prices' >=60-bar gate (a shorter series is dropped, not ranked).
    price_data = {}
    for s in close.columns:
        p = close[s].dropna().astype(float)
        if len(p) >= 60:
            v = (vol[s].reindex(p.index).fillna(0).astype(float)
                 if s in vol.columns else pd.Series(0.0, index=p.index))
            price_data[s] = {"prices": p, "volumes": v}
    for s in symbols:
        source_acc.setdefault(s, "missing")  # requested but neither base nor fetch served it
    return price_data, 0


def _write_price_source(source_acc, expected):
    """Per-symbol price provenance (base vs fetch) for assert_base_sourced.py (P9 strangler)."""
    n_base = sum(1 for v in source_acc.values() if v == "base")
    payload = {
        "by_symbol": dict(sorted(source_acc.items())),
        "summary": {"expected": expected, "covered": len(source_acc),
                    "base": n_base, "fetch": len(source_acc) - n_base},
    }
    with open(PRICE_SOURCE_FILE, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
        f.write("\n")


# ── Main ──────────────────────────────────────────────────────────────────────
def main():
    print("MomentumRank — fetch_data.py v10")
    print("=" * 52)

    if not HAS_CURL_CFFI:
        print("WARN: curl_cffi not installed — Yahoo rate limit risk")

    end_dt = datetime.now(timezone.utc)
    start_dt = end_dt - timedelta(days=LOOKBACK_DAYS)
    print(f"Period : {start_dt.date()} → {end_dt.date()}")

    prev_data = load_previous_data()
    if prev_data:
        print(f"Prev   : {len(prev_data)} records available for fallback")

    print("Loading S&P 500 list...")
    tickers = get_sp500_tickers()
    ticker_info_map = {t["symbol"]: t for t in tickers}
    print(f"  {len(tickers)} tickers loaded")
    print()

    session = make_session()
    if session:
        print("Session: curl_cffi Chrome-impersonation ENABLED")
    else:
        print("Session: default requests (higher rate-limit risk)")
    print()

    # ── Phase 1 + 1.5 ─────────────────────────────────────────────────────
    print("Phase 1: Bulk price download (base-first canonical; yfinance CLOSED fallback)")
    print("-" * 52)
    price_source: dict[str, str] = {}
    price_data, retry_recovered = _base_first_price_data(
        tickers, start_dt, end_dt, session, price_source
    )
    print(f"  Got prices for {len(price_data)} / {len(tickers)} tickers")
    if retry_recovered:
        print(f"  Retry recovered: {retry_recovered}")
    if price_source:
        n_base = sum(1 for v in price_source.values() if v == "base")
        print(f"  Price source: {n_base} base / {len(price_source) - n_base} fetch")
    _write_price_source(price_source, expected=len(tickers))
    print()

    # ── Phase 2: Fundamentals ─────────────────────────────────────────────
    print("Phase 2: Fundamentals (marketCap, avgVolume)")
    print("-" * 52)
    fundamentals = {}
    mcap_fallback_used = []
    total = len(tickers)
    class_groups = share_class_groups(tickers)
    class_shares: dict[str, int] = {}

    for i, t in enumerate(tickers, 1):
        sym = t["symbol"]
        if sym not in price_data:
            fundamentals[sym] = (0, 0)
            continue

        time.sleep(random.uniform(*MCAP_SLEEP))
        mcap, avol = fetch_fundamentals(sym, session=session)

        # Hybrid fallback: fresh prices + stale marketCap е OK
        if mcap == 0 and sym in prev_data:
            fallback = prev_data[sym].get("marketCap", 0)
            if fallback > 0:
                mcap = fallback
                mcap_fallback_used.append(sym)
        if avol == 0 and sym in prev_data:
            fallback = prev_data[sym].get("avgVolume", 0)
            if fallback > 0:
                avol = fallback

        fundamentals[sym] = (mcap, avol)
        if sym in class_groups:
            class_shares[sym] = fetch_class_shares(sym, session=session)

        if i % 50 == 0:
            cap_ok = sum(1 for v in fundamentals.values() if v[0] > 0)
            print(f"  [{i:3d}/{total}] cumulative marketCap OK: {cap_ok}")

    print()

    # ── Phase 3: Metrics ──────────────────────────────────────────────────
    print("Phase 3: Metrics & momentum score")
    print("-" * 52)
    results = []
    for t in tickers:
        sym = t["symbol"]
        if sym not in price_data:
            continue
        prices = price_data[sym]["prices"]
        volumes = price_data[sym]["volumes"]
        mcap, avol = fundamentals.get(sym, (0, 0))
        rec = process_ticker(t, prices, volumes, mcap, avol)
        if rec:
            results.append(rec)
    fresh_count = len(results)
    print(f"  Fresh records: {fresh_count}")

    # ── Phase 4: Stale fallback за липсващите ────────────────────────────
    current_symbols = {t["symbol"] for t in tickers}
    fresh_symbols = {r["symbol"] for r in results}
    missing_symbols = current_symbols - fresh_symbols
    stale_used = []

    for sym in missing_symbols:
        if sym in prev_data:
            stale_rec = build_stale_record(prev_data[sym], ticker_info_map[sym])
            results.append(stale_rec)
            stale_used.append(sym)

    if stale_used:
        print(f"  Stale fallback used: {len(stale_used)} records")
        print(f"    Symbols: {', '.join(stale_used[:10])}"
              + (f" ... +{len(stale_used) - 10} more" if len(stale_used) > 10 else ""))

    truly_missing = missing_symbols - set(stale_used)
    if truly_missing:
        print(f"  WARN: {len(truly_missing)} tickers have neither fresh nor stale data")
        print(f"    Symbols: {', '.join(list(truly_missing)[:10])}")
    print()

    # ── Weight normalization + sort + rank (върху ВСИЧКИ записи) ─────────
    # Класовете акции: classShares на всеки ред от група (днешното, иначе вчерашното).
    groups = class_groups
    if groups:
        print(f"  Share-class groups: {', '.join(sorted(groups))}")
    for r in results:
        sym = r["symbol"]
        if sym not in groups:
            r.pop("classShares", None)
            r.pop("weightBasis", None)
            continue
        shares = class_shares.get(sym, 0) if not r.get("stale") else 0
        if shares <= 0 and sym in prev_data:
            shares = prev_data[sym].get("classShares", 0) or 0
        r["classShares"] = int(shares)
    compute_weights(results, groups)

    results.sort(key=lambda x: x["momentumScore"], reverse=True)
    for rank, r in enumerate(results, 1):
        r["rank"] = rank

    # ── Meta ──────────────────────────────────────────────────────────────
    total_count = len(results)
    fresh_rate = fresh_count / len(tickers) if tickers else 0
    total_rate = total_count / len(tickers) if tickers else 0

    meta = {
        "updated": end_dt.strftime("%Y-%m-%d %H:%M UTC"),
        "count": total_count,
        "fresh_count": fresh_count,
        "stale_count": len(stale_used),
        "retry_recovered": retry_recovered,
        "mcap_fallback_used": len(mcap_fallback_used),
        "vol_ok": sum(1 for r in results if r["avgVolume"] > 0),
        "cap_ok": sum(1 for r in results if r["marketCap"] > 0),
        "partial_history_count": sum(1 for r in results if r.get("dataQuality") == "partial_history"),
        "fresh_rate": round(fresh_rate, 4),
        "total_rate": round(total_rate, 4),
        "stale": False,
        "warnings": [],
    }
    meta.update(price_dates_meta(results))

    if fresh_rate < MIN_FRESH_RATE:
        warn = (
            f"Only {fresh_count}/{len(tickers)} fresh records "
            f"({fresh_rate:.1%} < {MIN_FRESH_RATE:.0%})"
        )
        meta["warnings"].append(warn)
        print(f"WARN: {warn}")

    # Hard fail threshold (even fresh+stale не стига)
    if total_rate < MIN_TOTAL_RATE and prev_data:
        print(f"HARD FAIL: only {total_count} < {int(len(tickers) * MIN_TOTAL_RATE)} records")
        print(f"           KEEPING previous data.json")
        meta["stale"] = True
        meta["stale_reason"] = f"fetch returned {total_count}/{len(tickers)}"
        with open(META_FILE, "w") as f:
            json.dump(meta, f, indent=2)
        sys.exit(1)

    # Sanitize NaN → None so the JSON is valid (json.dump would otherwise emit a
    # bare `NaN` literal, which breaks the frontend's JSON.parse). The frontend
    # formats return fields with a null-safe helper (shows "—").
    results_out = [
        {k: (None if isinstance(v, float) and math.isnan(v) else v) for k, v in r.items()}
        for r in results
    ]

    with open(OUTPUT_FILE, "w") as f:
        json.dump(results_out, f, separators=(",", ":"))
    with open(META_FILE, "w") as f:
        json.dump(meta, f, indent=2)

    print()
    print(f"Done          : {total_count} records → {OUTPUT_FILE}")
    print(f"  fresh       : {fresh_count} ({fresh_rate:.1%})")
    print(f"  stale       : {len(stale_used)}")
    print(f"avgVolume OK  : {meta['vol_ok']}/{total_count}")
    print(f"marketCap OK  : {meta['cap_ok']}/{total_count}")
    print(f"Top 5         : {[r['symbol'] for r in results[:5]]}")
    print(f"Updated       : {meta['updated']}")

    return 0


if __name__ == "__main__":
    sys.exit(main() or 0)
