"""
app/services/algo_engine.py — WOI Hybrid Trade Engine

Architecture (DB-persisted price snapshot):
  8:45 AM  → fetch_ltp(501) → save prev_close to DailyPriceSnapshot table
  9:12:30  → fetch_ltp(501) → update open_price in same table → compute gaps
  8:00 AM (next day) → DELETE previous day snapshot before fresh fetch

Trading mode (per client, switchable anytime via UI) — AlgoStrategy.paper_trading:
  paper_trading = True  → simulate only, no real orders
  paper_trading = False → place real MARKET orders via Dhan (through the client's static-IP proxy)

PAPER and LIVE clients run side by side in ONE monitor loop. This file is the shared
engine — data, gaps, selection, entry / SL / target / trailing, bookkeeping — identical
for both. Only EXECUTION differs, and that lives in app/services/execution/:
  • the engine produces an OrderIntent for every entry / exit and calls dispatch()
  • paper.py — simulated, nothing leaves the server
  • live.py  — real Dhan MARKET order in its own background task (timeouts, retries,
    fill check), so a slow / failing Dhan call can never delay anyone's SL / target / entry.

Reliability:
  • every tick uses a fresh short-lived DB session (a DB hiccup can't poison the loop)
  • any error inside a tick is logged and the loop carries on — it cannot die silently
  • resume_monitoring_if_needed() + engine_watchdog() restart monitoring after a crash/redeploy
    and recover SL / target hits that happened while the engine was down

Benefits:
  - Survives server restart / double-run (upsert, not overwrite)
  - No 429 rate limit from concurrent runs (DB write is idempotent)
  - Debug endpoint: GET /api/algo/debug/snapshot?date=YYYY-MM-DD
"""

import asyncio, json, math, threading, time, traceback
from dataclasses import dataclass, field
from datetime import datetime, date, timezone, timedelta
from types import SimpleNamespace
from typing import Optional
from sqlalchemy.orm import Session
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy import text, update, func, case

from app.core.database import EngineSessionLocal as SessionLocal   # engine has its OWN pool (API traffic can't starve it)
from app.core.encryption import decrypt
from app.core.config import get_settings
from app.models.user import User
from app.models.trading import (
    ClientProfile, AlgoStrategy, AlgoRun, AlgoStock,
    DailyPnl, DailyPriceSnapshot, DhanCredential,
)
from app.models.scrip_master import UniverseStock, ScripMaster
from app.services.angel_one import (
    angel_fetch_ltp, angel_fetch_full_quote, angel_fetch_first_candle, angel_fetch_candle
)
from app.services.angel_ws import (
    ensure_ws_running, get_live_prices, get_live_ltp,
    is_ws_connected, ws_stats, stop_ws_stream
)
from app.services.master_token import get_master_token, clear_master_token_cache
from app.services.execution import (OrderIntent, PAPER, LIVE, dispatch, wait_pending, live_in_flight, arm_entries,
                                    sweep_orders,
                                    BROKER_EXITS, BROKER_ENTRIES)

IST = timezone(timedelta(hours=5, minutes=30))


FALLBACK_UNIVERSE = [
    "1333","11536","10895","15083","4963","3456","14977","1232","5258","11630",
    "2475","16675","7229","1526","13611","10940","467","11184","6705","3787",
]


# ── Logging ───────────────────────────────────────────────────────────────────

def _stamp() -> str:
    return datetime.now(IST).strftime("%H:%M:%S")


def _append_run_log(db: Session, run_id: str, lines: list[str]):
    """
    Atomic SQL append to algo_runs.log.
    Never loads / rewrites the (large) log column and cannot clobber lines written at the
    same moment from another session (live-order tasks log while the tick loop runs).
    The caller commits.
    """
    if not lines:
        return
    db.execute(
        update(AlgoRun)
        .where(AlgoRun.id == run_id)
        .values(log=func.coalesce(AlgoRun.log, "") + "".join(l + "\n" for l in lines))
    )


def _log(run: AlgoRun, msg: str, db: Session, commit: bool = True):
    line = f"[{_stamp()}] {msg}"
    _append_run_log(db, run.id, [line])
    if commit:
        db.commit()
    print(f"[algo] {msg}")


def _log_separator(run: AlgoRun, title: str, db: Session):
    sep = f"{'─' * 10} {title} {'─' * 10}"
    _log(run, sep, db)


def _log_runs_sync(run_ids: list[str], msg: str):
    """Append one line to many runs from a worker thread (own session). Never raises."""
    db = SessionLocal()
    try:
        line = f"[{_stamp()}] {msg}"
        for rid in sorted(set(run_ids)):
            _append_run_log(db, rid, [line])
        db.commit()
    except Exception as e:
        print(f"[algo] log write failed: {type(e).__name__}: {e}")
        try:
            db.rollback()
        except Exception:
            pass
    finally:
        db.close()
    print(f"[algo] {msg}")


# ── Trading mode ──────────────────────────────────────────────────────────────

def _is_paper(profile: Optional[ClientProfile], strategy: Optional[AlgoStrategy] = None) -> bool:
    """
    True if this client is in paper trading mode.

    SINGLE SOURCE OF TRUTH = AlgoStrategy.paper_trading — the flag the master flips on the
    Clients page (Paper / Live badge). The engine used to read ClientProfile.paper_trading
    instead, which that toggle never touches, so a client switched to "Live" kept running as
    paper and no order was ever sent. Both flags are now kept in sync on every write
    (see routers/algo.py + routers/clients.py), and the strategy flag wins here.
    """
    if strategy is not None and strategy.paper_trading is not None:
        return bool(strategy.paper_trading)
    if profile is not None and profile.paper_trading is not None:
        return bool(profile.paper_trading)
    return True


# ── Helpers ───────────────────────────────────────────────────────────────────

def _subscribed_clients(db: Session) -> list[tuple[ClientProfile, AlgoStrategy]]:
    strategies = db.query(AlgoStrategy).filter(AlgoStrategy.is_active == True).all()
    result = []
    for s in strategies:
        p = db.query(ClientProfile).filter(ClientProfile.id == s.client_profile_id).first()
        if p:
            result.append((p, s))
    return result


# Settings that stay per client even though the master config form has them.
# Risk per trade now follows the master; each client is sized by its own risk_multiplier
# (not a master field, so the sync never touches it).
CLIENT_OWN_FIELDS: set = set()


def effective_risk(strategy) -> float:
    """Client's risk per trade = master risk_per_trade × client's risk_multiplier."""
    base = float(strategy.risk_per_trade or 0)
    try:
        mult = float(getattr(strategy, "risk_multiplier", None) or 1.0)
    except (TypeError, ValueError):
        mult = 1.0
    if mult <= 0:
        mult = 1.0
    return round(base * mult, 2)


def _sync_master_config(db: Session, clients) -> dict:
    """8:45 — copy every master-config setting into every subscribed client's strategy, so all
    accounts (paper and live) select and trade the same stocks. A client row that drifted (old
    defaults, own form save) is corrected here. Risk is sized per client by risk_multiplier.
    Returns {profile_id: ["min_price 50→0", ...]} for the rows that changed."""
    from app.models.trading import MasterAlgoConfig
    from app.routers.algo import MASTER_FIELDS
    cfg = db.query(MasterAlgoConfig).filter(MasterAlgoConfig.id == 1).first()
    if not cfg:
        print("[algo] No master config saved yet — client settings used as they are")
        return {}
    changed: dict = {}
    for profile, strat in clients:
        diffs = []
        for f in MASTER_FIELDS:
            if f in CLIENT_OWN_FIELDS:
                continue
            new = getattr(cfg, f, None)
            if new is None:
                continue
            old = getattr(strat, f, None)
            same = old == new
            if not same:
                try:
                    same = float(old) == float(new)
                except (TypeError, ValueError):
                    same = str(old) == str(new)
            if not same:
                setattr(strat, f, new)
                diffs.append(f"{f} {old}→{new}")
        if diffs:
            changed[profile.id] = diffs
    db.commit()
    print(f"[algo] Master config applied to {len(clients)} clients — {len(changed)} had drifted and were corrected")
    return changed


def _get_or_create_run(profile_id: str, strategy_id: str, db: Session) -> AlgoRun:
    today = date.today()
    run   = db.query(AlgoRun).filter(
        AlgoRun.client_profile_id == profile_id,
        AlgoRun.run_date          == today,
    ).first()
    if not run:
        run = AlgoRun(
            client_profile_id=profile_id,
            strategy_id=strategy_id,
            run_date=today,
            status="idle",
            log="",
        )
        db.add(run)
        db.commit()
        db.refresh(run)
    return run


def _load_universe(strategy: AlgoStrategy, db: Session) -> list[dict]:
    if not strategy.universe_id:
        print("[algo] WARNING: No universe set — using fallback list of 20 stocks")
        rows = db.query(ScripMaster).filter(
            ScripMaster.security_id.in_(FALLBACK_UNIVERSE)
        ).all()
        return [{"security_id": r.security_id, "symbol": r.symbol,
                 "series": r.series, "lot_size": r.lot_size} for r in rows]

    stocks = (
        db.query(UniverseStock)
        .filter(
            UniverseStock.universe_id == strategy.universe_id,
            UniverseStock.is_active   == True,
            UniverseStock.not_found   == False,
            UniverseStock.security_id != None,
        )
        .all()
    )

    if not stocks:
        print("[algo] WARNING: Universe empty — using fallback")
        return [{"security_id": sid, "symbol": sid, "series": "EQ", "lot_size": 1}
                for sid in FALLBACK_UNIVERSE]

    result = []
    for s in stocks:
        scrip = db.query(ScripMaster).filter(ScripMaster.security_id == s.security_id).first()
        result.append({
            "security_id": s.security_id,
            "symbol":      s.symbol,
            "series":      scrip.series   if scrip else "EQ",
            "lot_size":    scrip.lot_size if scrip else 1,
        })

    print(f"[algo] Universe loaded: {len(result)} active stocks")
    return result


async def _wait_until(hour: int, minute: int, second: int = 0, label: str = ""):
    now_ist = datetime.now(IST)
    target  = now_ist.replace(hour=hour, minute=minute, second=second, microsecond=0)
    wait    = (target - now_ist).total_seconds()
    if wait > 0:
        print(f"[algo] Waiting {wait:.0f}s until {hour:02d}:{minute:02d}:{second:02d} IST — {label}")
        await asyncio.sleep(wait)
    else:
        print(f"[algo] {hour:02d}:{minute:02d}:{second:02d} already past — proceeding immediately")


# ── DB Snapshot helpers ───────────────────────────────────────────────────────

def _upsert_prev_close(prices: dict[str, float], universe: list[dict], db: Session):
    """
    Bulk upsert prev_close into DailyPriceSnapshot for today.
    Uses INSERT ... ON CONFLICT DO UPDATE so double-runs are safe.
    """
    today    = date.today()
    meta_map = {u["security_id"]: u for u in universe}

    rows = [
        {
            "trade_date":  today,
            "security_id": sid,
            "symbol":      meta_map.get(sid, {}).get("symbol", sid),
            "prev_close":  price,
            "open_price":  None,
            "gap_pct":     None,
        }
        for sid, price in prices.items() if price and price > 0
    ]
    if not rows:
        return

    stmt = pg_insert(DailyPriceSnapshot).values(rows)
    stmt = stmt.on_conflict_do_update(
        constraint="uq_snapshot_date_sid",
        set_={"prev_close": stmt.excluded.prev_close,
              "symbol":     stmt.excluded.symbol},
    )
    db.execute(stmt)
    db.commit()
    print(f"[snapshot] prev_close saved: {len(rows)} rows → daily_price_snapshots")


def _upsert_open_price(prices: dict[str, float], db: Session, closes: Optional[dict] = None):
    """
    Bulk upsert open_price into today's snapshot rows and compute gap_pct.
    Only updates rows that already have prev_close. `closes` (official previous close
    from the 9:12 FULL quote) replaces the provisional 8:45 prev_close first.
    """
    today = date.today()
    rows  = db.query(DailyPriceSnapshot).filter(
        DailyPriceSnapshot.trade_date == today
    ).all()

    updated = 0
    for row in rows:
        open_p = prices.get(str(row.security_id))
        if not open_p or open_p <= 0:
            continue
        if closes and (closes.get(str(row.security_id)) or 0) > 0:
            row.prev_close = closes[str(row.security_id)]
        prev = float(row.prev_close or 0)
        row.open_price = open_p
        if prev > 0:
            row.gap_pct = round(((open_p - prev) / prev) * 100, 2)
        updated += 1

    db.commit()
    print(f"[snapshot] open_price + gap_pct updated: {updated} rows → daily_price_snapshots")


def _load_gaps_from_db(universe: list[dict], db: Session) -> dict:
    """
    Read today's snapshot from DB and return gap_results dict
    (same shape as old _compute_gaps output).
    """
    today    = date.today()
    meta_map = {u["security_id"]: u for u in universe}

    rows = db.query(DailyPriceSnapshot).filter(
        DailyPriceSnapshot.trade_date == today,
        DailyPriceSnapshot.prev_close != None,
        DailyPriceSnapshot.open_price != None,
        DailyPriceSnapshot.gap_pct    != None,
    ).all()

    results  = {}
    zero_gap = 0
    no_prev  = 0

    for row in rows:
        sid  = str(row.security_id)
        prev = float(row.prev_close or 0)
        open_p = float(row.open_price or 0)
        gap  = float(row.gap_pct or 0)

        if prev <= 0 or open_p <= 0:
            no_prev += 1
            continue
        if gap == 0:
            zero_gap += 1

        m = meta_map.get(sid, {})
        results[sid] = {
            "symbol":     row.symbol or m.get("symbol", sid),
            "series":     m.get("series", "EQ"),
            "lot_size":   m.get("lot_size", 1),
            "gap_pct":    gap,
            "prev_close": prev,
            "open_price": open_p,
        }

    print(f"[algo] Gap from DB: {len(results)} stocks | zero-gap={zero_gap} | no-prev={no_prev}")

    bands = {"0–1%": 0, "1–3%": 0, "3–8%": 0, "8%+": 0}
    for d in results.values():
        g = abs(d["gap_pct"])
        if g < 1:   bands["0–1%"] += 1
        elif g < 3: bands["1–3%"] += 1
        elif g < 8: bands["3–8%"] += 1
        else:       bands["8%+"]  += 1
    print(f"[algo] Gap distribution: {bands}")

    return results


def cleanup_old_snapshots(db: Session):
    """Delete snapshots older than today. Called at 8:00 AM before new fetch."""
    today  = date.today()
    result = db.execute(
        text("DELETE FROM daily_price_snapshots WHERE trade_date < :today"),
        {"today": today},
    )
    db.commit()
    deleted = result.rowcount
    print(f"[snapshot] Cleaned up {deleted} old snapshot rows (before today)")


# ── Step 1: 8:45 AM — fetch PREVIOUS CLOSE, save to DB ────────────────────────
#
# Uses the FULL quote's `close` field (= NSE "previous close") — correct at ANY
# time of day. Storing LTP as prev close is only right before 9:00: after the
# pre-open auction (9:08) LTP is TODAY's open, so a late start made every gap ~0%.

async def _fetch_and_save_prev_close(
    jwt: str, api_key: str, master_client_id: str, universe: list[dict], db: Session
) -> int:
    """Fetch previous close for all universe stocks, save to DB. Returns count saved."""
    sec_ids = [u["security_id"] for u in universe]
    print(f"[algo] Fetching previous close (FULL quote) for {len(sec_ids)} stocks...")

    quotes = await angel_fetch_full_quote(jwt, api_key, master_client_id, sec_ids)

    # Before the exchange rolls the day over (pre-open starts 9:00), Angel's FULL-quote `close`
    # is still the close of the day BEFORE yesterday (3-Nov: every stock got 30-Oct's close
    # instead of 2-Nov's) and `ltp` is yesterday's last trade. So at 8:45 the LTP is the
    # best provisional value; the official previous close replaces it at 9:12:30
    # (_fetch_and_save_open_price), when `close` has rolled over.
    pre_open = datetime.now(IST).hour < 9
    valid: dict[str, float] = {}
    from_close = from_ltp = 0
    for sid, q in quotes.items():
        ltp   = q.get("ltp") or 0
        close = q.get("close") or 0
        if pre_open and ltp > 0:
            valid[sid] = ltp
            from_ltp += 1
        elif close > 0:
            valid[sid] = close
            from_close += 1

    print(f"[algo] Prev close fetched: {len(valid)} valid / {len(sec_ids)} total "
          f"(close={from_close}, ltp-fallback={from_ltp})")

    _upsert_prev_close(valid, universe, db)
    return len(valid)


# ── Step 2: 9:12:30 — fetch LTP as open price, update DB, compute gaps ────────

async def _fetch_and_save_open_price(
    jwt: str, api_key: str, master_client_id: str, universe: list[dict], db: Session
) -> int:
    """
    9:12:30 — one FULL quote per stock gives BOTH numbers the gap needs:
      ltp   = today's opening (pre-open equilibrium) price
      close = the official previous close (rolled over once pre-open started at 9:00)
    The prev close saved at 8:45 is only provisional and is replaced here.
    Falls back to the plain LTP fetch if the FULL quote comes back mostly empty.
    """
    sec_ids = [u["security_id"] for u in universe]
    print(f"[algo] Fetching opening price + previous close (FULL quote) for {len(sec_ids)} stocks...")
    try:
        quotes = await angel_fetch_full_quote(jwt, api_key, master_client_id, sec_ids)
    except Exception as e:
        print(f"[algo] FULL quote failed at opening scan: {type(e).__name__}: {e}")
        quotes = {}
    opening_q = {sid: q["ltp"] for sid, q in quotes.items() if (q.get("ltp") or 0) > 0}
    closes_q  = {sid: q["close"] for sid, q in quotes.items() if (q.get("close") or 0) > 0}
    if len(opening_q) >= len(sec_ids) * 0.9:
        # sanity: the circuit band is centred on the official prev close
        off = 0
        for sid, c in closes_q.items():
            uc, lc = quotes[sid].get("upper_circuit") or 0, quotes[sid].get("lower_circuit") or 0
            if uc > 0 and lc > 0 and abs((uc + lc) / 2 - c) / c > 0.02:
                off += 1
        print(f"[algo] Opening prices: {len(opening_q)} | official prev close: {len(closes_q)} "
              f"(circuit-band check: {off} differ >2%)")
        _upsert_open_price(opening_q, db, closes=closes_q)
        return len(opening_q)
    print(f"[algo] FULL quote returned only {len(opening_q)}/{len(sec_ids)} — falling back to LTP; "
          f"prev close stays the 8:45 value")

    opening: dict[str, float] = {}
    for i in range(0, len(sec_ids), 900):
        batch  = sec_ids[i:i+900]
        prices = await angel_fetch_ltp(jwt, api_key, master_client_id, batch)
        opening.update(prices)
        print(f"[algo] Batch {i//900 + 1}: got {len(prices)} prices")
        if i + 900 < len(sec_ids):
            await asyncio.sleep(1.1)

    valid = {k: v for k, v in opening.items() if v and v > 0}
    print(f"[algo] Opening prices fetched: {len(valid)} valid / {len(sec_ids)} total")

    _upsert_open_price(valid, db)
    return len(valid)


# ── Step 3: Apply filters ─────────────────────────────────────────────────────

def _filter_gaps(gap_results: dict, strategy) -> tuple[list, list, list, list]:
    """Gap / price / BE filters → (passed, biggest gap first; rej_gap; rej_price; rej_be).
    Shared by Strategy 1 and the Renko strategy so both always select the same way."""
    gap_min   = float(strategy.gap_min)
    gap_max   = float(strategy.gap_max)
    min_price = float(strategy.min_price or 0)
    max_price = float(strategy.max_price or 0)
    excl_be   = bool(strategy.exclude_be_series)

    passed, rej_gap, rej_price, rej_be = [], [], [], []
    for sid, d in gap_results.items():
        gap  = abs(d["gap_pct"])
        prev = d["prev_close"]
        ser  = d.get("series", "EQ")
        sym  = d.get("symbol", sid)

        if not (gap_min <= gap <= gap_max):
            rej_gap.append(f"{sym}({d['gap_pct']:+.1f}%)")
            continue
        if min_price > 0 and prev < min_price:
            rej_price.append(f"{sym}(₹{prev})")
            continue
        if max_price > 0 and prev > max_price:
            rej_price.append(f"{sym}(₹{prev})")
            continue
        if excl_be and ser == "BE":
            rej_be.append(sym)
            continue

        passed.append({"security_id": sid, **d})

    passed.sort(key=lambda x: abs(x["gap_pct"]), reverse=True)
    return passed, rej_gap, rej_price, rej_be


def _apply_filters(gap_results: dict, strategy: AlgoStrategy, run: AlgoRun, db: Session) -> list[dict]:
    gap_min   = float(strategy.gap_min)
    gap_max   = float(strategy.gap_max)
    min_price = float(strategy.min_price or 0)
    max_price = float(strategy.max_price or 0)
    excl_be   = bool(strategy.exclude_be_series)
    max_n     = int(strategy.max_stocks_per_day)

    _log_separator(run, "STOCK SELECTION", db)
    _log(run, f"Universe: {len(gap_results)} stocks with gap data", db)
    _log(run, f"Filters: gap={gap_min}–{gap_max}% | min_price=₹{min_price} | max_price=₹{max_price} | excl_BE={excl_be}", db)

    passed, rej_gap, rej_price, rej_be = _filter_gaps(gap_results, strategy)

    _log(run, f"Rejected by gap filter: {len(rej_gap)} stocks", db)
    _log(run, f"Rejected by price filter: {len(rej_price)} stocks", db)
    if excl_be:
        be_names = ", ".join(rej_be) if rej_be else "none"
        _log(run, f"Rejected BE series: {len(rej_be)} stocks — {be_names}", db)
    _log(run, f"Passed all filters: {len(passed)} stocks qualify", db)

    if not passed:
        _log(run, "WARNING: No stocks passed filters! Check gap% settings vs today's market.", db)
        top = sorted(gap_results.values(), key=lambda x: abs(x["gap_pct"]), reverse=True)[:10]
        _log(run, "Top 10 gap movers today (for reference):", db)
        for s in top:
            _log(run, f"  {s['symbol']}: {s['gap_pct']:+.2f}% | prev=₹{s['prev_close']} | open=₹{s['open_price']}", db)
        return []

    selected = passed[:max_n]
    # extra candidates so that, after the circuit check removes some, there are still
    # max_n trading stocks + STANDBY_STOCKS standby (the caller splits them after that check)
    reserve  = passed[max_n:max_n + STANDBY_STOCKS + CIRCUIT_SPARE]

    _log(run, f"Selected top {len(selected)} of {len(passed)} qualifying stocks:", db)
    for s in selected:
        _log(run,
            f"  {s['symbol']}: gap={s['gap_pct']:+.2f}% | "
            f"prev=₹{s['prev_close']} | open=₹{s['open_price']} | series={s['series']}",
            db)
    if reserve:
        _log(run, "Next in line (standby / back-fill after circuit check): " +
             ", ".join(f"{s['symbol']}({s['gap_pct']:+.2f}%)" for s in reserve), db)

    return selected + reserve



# ── Step 4: First candle ──────────────────────────────────────────────────────
# The candle is fetched ONCE per unique security, all securities IN PARALLEL (the old code
# fetched them one after another, each with 3s/6s/9s back-off — ~26s before the first order
# could even be considered). Each stock's levels are written the moment ITS candle arrives
# and the monitor loop is already running, so entries start at ~9:16:01 instead of ~9:16:30.

def _entry_levels(candle: dict, strategy, security_id: str) -> dict:
    """Trigger levels + quantity for ONE client's strategy from the shared first candle."""
    buf  = float(strategy.entry_buffer_pct)
    sl   = float(strategy.sl_pct)
    risk = effective_risk(strategy)

    base_buy  = candle["close"] if strategy.entry_reference == "close" else candle["high"]
    base_sell = candle["close"] if strategy.entry_reference == "close" else candle["low"]

    tick         = _tick_for(security_id, base_buy)
    buy_trigger  = snap_to_tick(base_buy  * (1 + buf), tick, "up")     # BUY only at/above the level
    sell_trigger = snap_to_tick(base_sell * (1 - buf), tick, "down")   # SELL only at/below the level
    rps          = buy_trigger * sl
    quantity     = max(1, int(risk / rps)) if rps > 0 else 1

    return {
        "candle_open":  candle["open"],
        "candle_high":  candle["high"],
        "candle_low":   candle["low"],
        "candle_close": candle["close"],
        "buy_trigger":  buy_trigger,
        "sell_trigger": sell_trigger,
        "quantity":     quantity,
    }


# ── Standby stocks / target-room check ────────────────────────────────────────
# A stock is only worth entering if its target fits inside today's circuit band:
#   BUY  target = buy_trigger  × (1 + target_r × sl_pct) must be ≤ upper circuit
#   SELL target = sell_trigger × (1 − target_r × sl_pct) must be ≥ lower circuit
# If either side is blocked at 9:16 the stock is cancelled (CIRCUIT_ROOM) and the next-best
# gap stock (standby, picked at 9:12) is entered instead. Standbys live in memory only —
# nothing is written to the DB / shown in the UI unless one is actually entered.

#
# Any stock that MISSES its trade (reasons below — not one that simply never triggers) is
# replaced by the next standby, until STANDBY_CUTOFF. A promoted standby that misses is replaced
# by the next one. BE-series and 9:12 circuit removals never reach the trading/standby lists.

STANDBY_STOCKS = 2                                   # standby stocks kept ready per client
CIRCUIT_SPARE  = 3                                   # extra candidates circuit-checked at 9:12 to back-fill removals
STANDBY_CUTOFF = (15, 0)                             # IST — no replacements after this
MISS_REASONS   = ("CIRCUIT_ROOM", "NO_CANDLE", "ENTRY_MISSED", "ENTRY_FAILED", "MIRROR_SKIP")

_circuits: dict[str, tuple[float, float]] = {}       # security_id → (upper, lower) from the 9:12 quote
_standby: dict[str, list[dict]] = {}                 # run_id → standby items, best gap first
_standby_need: dict[str, list[str]] = {}             # run_id → symbols still waiting for a replacement
_standby_candles: dict[str, Optional[dict]] = {}     # security_id → first candle (None = fetch failed)
_standby_seen: set = set()                           # stock ids whose miss was already registered
_standby_lock = threading.Lock()


def _reset_standby():
    with _standby_lock:
        _circuits.clear(); _standby.clear(); _standby_need.clear(); _standby_candles.clear()
        _standby_seen.clear()


def _standby_left() -> bool:
    return any(_standby.values())


def _standby_sweep_sync() -> list[str]:
    """Register every stock that missed its trade (any MISS_REASON) and enter standbys for them.
    Returns the new AlgoStock ids (caller arms them for live clients)."""
    with _standby_lock:
        rids = [rid for rid, q in _standby.items() if q]
    if not rids:
        return []
    now = datetime.now(IST)
    if (now.hour, now.minute) >= STANDBY_CUTOFF:
        return []
    db = SessionLocal()
    try:
        rows = (db.query(AlgoStock.id, AlgoStock.run_id, AlgoStock.symbol)
                .filter(AlgoStock.run_id.in_(rids), AlgoStock.status == "cancelled",
                        AlgoStock.exit_reason.in_(MISS_REASONS)).all())
    finally:
        db.close()
    with _standby_lock:
        for sid_, rid, sym in rows:
            if sid_ not in _standby_seen:
                _standby_seen.add(sid_)
                _standby_need.setdefault(rid, []).append(sym)
    return _fill_standby_sync()


def _target_room(e: dict, strategy, sid: str) -> str:
    """'' if the target fits inside the circuit band on both sides, else the reason."""
    uc, lc = _circuits.get(str(sid), (0, 0))
    move = float(strategy.target_r or 0) * float(strategy.sl_pct or 0)
    if move <= 0:
        return ""
    why = []
    if uc and uc > 0:
        t = e["buy_trigger"] * (1 + move)
        if t > uc:
            why.append(f"BUY ₹{e['buy_trigger']:.2f} → target ₹{t:.2f} above UC ₹{uc}")
    if lc and lc > 0:
        t = e["sell_trigger"] * (1 - move)
        if t < lc:
            why.append(f"SELL ₹{e['sell_trigger']:.2f} → target ₹{t:.2f} below LC ₹{lc}")
    return "; ".join(why)


def _fill_standby_sync() -> list[str]:
    """Enter standby stocks for every run still owed a replacement. Returns new AlgoStock ids."""
    new_ids: list[str] = []
    with _standby_lock:
        owed = [rid for rid, syms in _standby_need.items() if syms]
        if not owed:
            return new_ids
        db = SessionLocal()
        try:
            for rid in owed:
                lines: list[str] = []
                queue = _standby.get(rid, [])
                while _standby_need[rid] and queue:
                    c   = queue[0]
                    sid = str(c["security_id"])
                    if sid not in _standby_candles:
                        break                         # its candle is still on the way — it will call us
                    queue.pop(0)
                    candle = _standby_candles[sid]
                    if db.query(AlgoStock.id).filter(AlgoStock.run_id == rid,
                                                     AlgoStock.security_id == sid).first():
                        continue
                    if not candle:
                        lines.append(f"[{_stamp()}] Standby {c['symbol']}: no first candle — skipped")
                        continue
                    strat = db.query(AlgoStrategy).filter(
                        AlgoStrategy.client_profile_id == c["profile_id"]).first()
                    if not strat:
                        continue
                    e = _entry_levels(candle, strat, sid)
                    why = _target_room(e, strat, sid)
                    if why:
                        lines.append(f"[{_stamp()}] Standby {c['symbol']}: skipped — {why}")
                        continue
                    replaced = _standby_need[rid].pop(0)
                    row = AlgoStock(
                        run_id=rid,
                        client_profile_id=c["profile_id"],
                        symbol=c["symbol"],
                        security_id=sid,
                        gap_pct=c["gap_pct"],
                        direction="UP" if c["gap_pct"] > 0 else "DOWN",
                        prev_close=c["prev_close"],
                        status="watching",
                        source="standby",
                        candle_high=e["candle_high"],
                        candle_low=e["candle_low"],
                        candle_close=e["candle_close"],
                        buy_trigger=e["buy_trigger"],
                        sell_trigger=e["sell_trigger"],
                        quantity=e["quantity"],
                    )
                    db.add(row)
                    db.flush()
                    new_ids.append(row.id)
                    lines.append(
                        f"[{_stamp()}] REPLACEMENT: {c['symbol']} enters in place of {replaced} | "
                        f"O=₹{e['candle_open']:.2f} H=₹{e['candle_high']:.2f} L=₹{e['candle_low']:.2f} "
                        f"C=₹{e['candle_close']:.2f} | BUY=₹{e['buy_trigger']:.2f} | "
                        f"SELL=₹{e['sell_trigger']:.2f} | Qty={e['quantity']}")
                if _standby_need[rid] and not queue:
                    lines.append(f"[{_stamp()}] No standby left to replace {', '.join(_standby_need[rid])}")
                    _standby_need[rid] = []
                db.commit()
                if lines:
                    _append_run_log(db, rid, lines)
                    db.commit()
        except Exception as ex:
            print(f"[algo] standby fill failed: {type(ex).__name__}: {ex}")
            try:
                db.rollback()
            except Exception:
                pass
        finally:
            db.close()
    return new_ids


async def _standby_candle_worker(sid: str, jwt: str, api_key: str, client_id: str):
    """First candle for a standby-only security (not traded by anyone yet)."""
    candle = None
    try:
        candle = await angel_fetch_first_candle(jwt, api_key, client_id, sid)
    except Exception as e:
        print(f"[algo] standby candle {sid} failed: {type(e).__name__}: {e}")
    _standby_candles[str(sid)] = candle
    try:
        new_ids = await asyncio.to_thread(_fill_standby_sync)
        if new_ids:
            arm_entries(new_ids)
    except Exception as e:
        print(f"[algo] standby fill ({sid}) failed: {type(e).__name__}: {e}")


def _apply_candle_sync(sid: str, candle: Optional[dict], stock_ids: list[str]) -> int:
    """
    Write the candle-derived levels to every client's row for this security (worker thread).
    Returns how many of the stocks could NOT be saved (0 = all good) so the caller can retry.

    Phase 1 only touches AlgoStock rows (each security's rows are its own) and commits at once.
    Phase 2 appends the log lines to the run rows — sorted by run id, one short commit per run — so
    several securities finishing at the same moment can never deadlock on the shared run rows
    (that deadlock silently dropped one stock's levels, leaving it stuck on "waiting").
    """
    db = SessionLocal()
    logs: dict[str, list[str]] = {}
    failed = 0
    try:
        stocks = (db.query(AlgoStock).filter(AlgoStock.id.in_(stock_ids))
                  .order_by(AlgoStock.run_id, AlgoStock.id).all())
        pids   = {s.client_profile_id for s in stocks}
        strat_by_pf = {x.client_profile_id: x for x in
                       db.query(AlgoStrategy).filter(AlgoStrategy.client_profile_id.in_(pids)).all()} if pids else {}
        for stock in stocks:
            if stock.status != "watching":
                continue
            strat = strat_by_pf.get(stock.client_profile_id)
            if candle and strat:
                e = _entry_levels(candle, strat, sid)
                why = _target_room(e, strat, sid)
                if why:
                    # target can't be reached inside the circuit band → skip, standby takes its place
                    stock.candle_high  = e["candle_high"]
                    stock.candle_low   = e["candle_low"]
                    stock.candle_close = e["candle_close"]
                    stock.status       = "cancelled"
                    stock.exit_reason  = "CIRCUIT_ROOM"
                    logs.setdefault(stock.run_id, []).append(
                        f"[{_stamp()}] {stock.symbol}: SKIPPED — target outside circuit ({why}) "
                        f"— entering standby stock instead")
                    continue
                stock.candle_high  = e["candle_high"]
                stock.candle_low   = e["candle_low"]
                stock.candle_close = e["candle_close"]
                stock.buy_trigger  = e["buy_trigger"]
                stock.sell_trigger = e["sell_trigger"]
                stock.quantity     = e["quantity"]
                logs.setdefault(stock.run_id, []).append(
                    f"[{_stamp()}] {stock.symbol}: O=₹{e['candle_open']:.2f} "
                    f"H=₹{e['candle_high']:.2f} L=₹{e['candle_low']:.2f} C=₹{e['candle_close']:.2f} | "
                    f"BUY=₹{e['buy_trigger']:.2f} | SELL=₹{e['sell_trigger']:.2f} | Qty={e['quantity']}")
            elif not candle:
                stock.status = "cancelled"
                stock.exit_reason = "NO_CANDLE"
                logs.setdefault(stock.run_id, []).append(
                    f"[{_stamp()}] {stock.symbol}: No first-candle data after 45s — skipped")
            else:
                failed += 1       # no strategy row for this client — nothing to apply
        db.commit()
    except Exception as e:
        print(f"[algo] apply_candle {sid} failed: {type(e).__name__}: {e}")
        try:
            db.rollback()
        except Exception:
            pass
        db.close()
        return max(1, len(stock_ids))
    # Phase 2 — logs (best effort; never blocks or undoes the levels above)
    try:
        for rid in sorted(logs):
            for attempt in range(3):
                try:
                    _append_run_log(db, rid, logs[rid])
                    db.commit()
                    break
                except Exception as e:
                    db.rollback()
                    if attempt == 2:
                        print(f"[algo] candle log write failed for run {rid}: {type(e).__name__}: {e}")
    finally:
        db.close()
    return failed


def _levels_missing_sync(stock_ids: list[str]) -> int:
    db = SessionLocal()
    try:
        return db.query(AlgoStock).filter(
            AlgoStock.id.in_(stock_ids), AlgoStock.status == "watching",
            AlgoStock.buy_trigger.is_(None)).count()
    except Exception:
        return 0
    finally:
        db.close()


async def _candle_worker(sid: str, stock_ids: list[str], jwt: str, api_key: str, client_id: str):
    candle = None
    try:
        candle = await angel_fetch_first_candle(jwt, api_key, client_id, sid)
    except Exception as e:
        print(f"[algo] first candle {sid} failed: {type(e).__name__}: {e}")
    _standby_candles[str(sid)] = candle          # a standby elsewhere may be this same security

    # Apply, verify, retry — a stock must never be left silently "waiting" without trigger levels.
    for attempt in range(1, 5):
        try:
            await asyncio.to_thread(_apply_candle_sync, sid, candle, stock_ids)
            if await asyncio.to_thread(_levels_missing_sync, stock_ids) == 0:
                if candle:
                    arm_entries(stock_ids)      # LIVE clients: rest entry stop orders at Dhan now (paper: no-op)
                try:
                    new_ids = await asyncio.to_thread(_standby_sweep_sync)  # replace CIRCUIT_ROOM / NO_CANDLE skips
                    if new_ids:
                        arm_entries(new_ids)
                except Exception as e:
                    print(f"[algo] standby fill ({sid}) failed: {type(e).__name__}: {e}")
                return
        except Exception as e:
            print(f"[algo] apply candle {sid} attempt {attempt} failed: {type(e).__name__}: {e}")
        await asyncio.sleep(0.4 * attempt)

    try:
        runs = await asyncio.to_thread(_runs_of_stocks_sync, stock_ids)
        await asyncio.to_thread(_log_runs_sync, runs,
                                f"WARNING: could not save first-candle levels for security {sid} — stock will be skipped")
        await asyncio.to_thread(_cancel_unlevelled_sync, stock_ids)
    except Exception as e:
        print(f"[algo] candle give-up bookkeeping failed for {sid}: {type(e).__name__}: {e}")


def _runs_of_stocks_sync(stock_ids: list[str]) -> list[str]:
    db = SessionLocal()
    try:
        return sorted({r for (r,) in db.query(AlgoStock.run_id).filter(AlgoStock.id.in_(stock_ids)).all()})
    finally:
        db.close()


def _cancel_unlevelled_sync(stock_ids: list[str]):
    db = SessionLocal()
    try:
        db.execute(update(AlgoStock).where(
            AlgoStock.id.in_(stock_ids), AlgoStock.status == "watching",
            AlgoStock.buy_trigger.is_(None)).values(status="cancelled", exit_reason="NO_CANDLE"))
        db.commit()
    except Exception:
        db.rollback()
    finally:
        db.close()


# ── NSE tick size ─────────────────────────────────────────────────────────────
# Every price compared against / sent to the exchange must sit on the instrument's tick.
# NSE circular CMTR67133 (effective 15-Apr-2025): cash-segment tick depends on the
# security's price band (excluding ETFs), reviewed monthly:
#   < ₹250 → 0.01 | 250–1,000 → 0.05 | >1,000–5,000 → 0.10 | >5,000–10,000 → 0.50
#   >10,000–20,000 → 1.00 | >20,000 → 5.00
# Rule used here: tick = max(tick listed in scrip_master, tick of the price band),
# ETFs use the listed tick only. A coarser grid is always valid on a finer one, so the
# max can never produce an off-tick price even if one of the two sources is stale.

DEFAULT_TICK = 0.05
_tick_cache: dict[str, tuple[float, bool]] = {}   # security_id → (listed tick, is_etf)
_tick_loaded_at: float = 0.0


def band_tick(price: float) -> float:
    if price <= 0:      return DEFAULT_TICK
    if price < 250:     return 0.01
    if price <= 1000:   return 0.05
    if price <= 5000:   return 0.10
    if price <= 10000:  return 0.50
    if price <= 20000:  return 1.00
    return 5.00


def _norm_tick(raw) -> float:
    try:
        t = float(raw)
    except Exception:
        return DEFAULT_TICK
    if t <= 0:
        return DEFAULT_TICK
    if t >= 1:          # some feeds give the tick in paise (5 = ₹0.05)
        t = t / 100.0
    return round(t, 4)


def _tick_for(security_id, ref_price: Optional[float] = None) -> float:
    """
    Tick size for a security at a reference price (entry / trigger price).
    scrip_master is reloaded at most every 30 min on a cache miss.
    """
    import time as _t
    global _tick_loaded_at
    sid = str(security_id)
    if sid not in _tick_cache and (not _tick_cache or _t.monotonic() - _tick_loaded_at > 1800):
        _tick_loaded_at = _t.monotonic()
        sdb = SessionLocal()
        try:
            for k, v, nm, sy in sdb.query(
                ScripMaster.security_id, ScripMaster.tick_size, ScripMaster.name, ScripMaster.symbol
            ).all():
                label = f"{nm or ''} {sy or ''}".upper()
                _tick_cache[str(k)] = (_norm_tick(v), "ETF" in label or "BEES" in label)
        except Exception as e:
            print(f"[algo] tick-size load failed: {e}")
        finally:
            sdb.close()
    listed, is_etf = _tick_cache.get(sid, (DEFAULT_TICK, False))
    if ref_price and not is_etf:
        return max(listed, band_tick(float(ref_price)))
    return listed


def snap_to_tick(price: float, tick: float, mode: str = "nearest") -> float:
    """Snap a price to the tick grid. mode: 'up' (ceil), 'down' (floor) or 'nearest'."""
    if not tick or tick <= 0:
        return round(price, 2)
    q = price / tick
    n = math.ceil(q - 1e-6) if mode == "up" else math.floor(q + 1e-6) if mode == "down" else round(q)
    return round(n * tick, 4)


# ── Trail SL ──────────────────────────────────────────────────────────────────

def parse_trail_steps(raw) -> list[tuple[float, float]]:
    """
    Normalise trail SL steps to [(trigger_R, lock_R), ...] sorted ascending.
    Accepts a JSON string or list, with each step as [trigger, lock] OR
    {"r_trigger": x, "lock_r": y} (the master config form saves the latter).
    Bad entries are skipped instead of crashing the monitor loop.
    """
    if isinstance(raw, str):
        try:
            raw = json.loads(raw or "[]")
        except Exception:
            return []
    out: list[tuple[float, float]] = []
    for st in raw or []:
        try:
            if isinstance(st, dict):
                out.append((float(st.get("r_trigger", st.get("trigger"))), float(st.get("lock_r", st.get("lock")))))
            else:
                out.append((float(st[0]), float(st[1])))
        except Exception:
            continue
    return sorted(out, key=lambda x: x[0])


def _favourable_peak(stock: AlgoStock, ltp: float) -> float:
    """Best price reached since entry (highest for BUY, lowest for SELL)."""
    entry  = float(stock.entry_price or 0)
    stored = float(stock.peak_price) if getattr(stock, "peak_price", None) else entry
    return max(stored, ltp) if stock.entry_direction == "BUY" else min(stored, ltp)


def _trail_levels(stock: AlgoStock, ltp: float, strategy: AlgoStrategy, trail_steps) -> dict:
    """
    Trailing SL is a RATCHET: it is driven by the best price reached (peak),
    not the current price, so once a step locks in it never moves back.
    """
    entry  = float(stock.entry_price or 0)
    one_r  = entry * float(strategy.sl_pct)
    is_buy = stock.entry_direction == "BUY"
    sign   = 1 if is_buy else -1
    peak   = _favourable_peak(stock, ltp)
    pnl_r  = sign * (ltp  - entry) / one_r
    peak_r = sign * (peak - entry) / one_r
    locked_r = -1.0
    for trig, lock in parse_trail_steps(trail_steps)[::-1]:
        if peak_r >= trig:
            locked_r = lock
            break
    return {
        "entry": entry, "one_r": one_r, "sign": sign,
        "pnl_r": pnl_r, "peak": peak, "peak_r": peak_r, "locked_r": locked_r,
        # SL rounds toward the market (BUY up / SELL down): protective, never riskier than planned
        "sl_price": snap_to_tick(entry + sign * locked_r * one_r, _tick_for(stock.security_id, entry),
                                 "up" if is_buy else "down"),
    }


def _check_exit(stock: AlgoStock, ltp: float, strategy: AlgoStrategy, trail_steps: list) -> tuple[bool, str]:
    entry = float(stock.entry_price or 0)
    one_r = entry * float(strategy.sl_pct)
    if one_r <= 0 or entry <= 0:
        return False, ""

    t = _trail_levels(stock, ltp, strategy, trail_steps)

    # Target: reached now OR reached at any point since entry (e.g. missed during an outage).
    # Compared on the tick-snapped target PRICE (an R-multiple check would miss it after rounding).
    tgt = _target_price(stock, strategy)
    if (stock.entry_direction == "BUY" and t["peak"] >= tgt) or \
       (stock.entry_direction == "SELL" and t["peak"] <= tgt):
        return True, "TARGET"

    if stock.entry_direction == "BUY"  and ltp <= t["sl_price"]: return True, "SL"
    if stock.entry_direction == "SELL" and ltp >= t["sl_price"]: return True, "SL"
    return False, ""


def _target_price(stock: AlgoStock, strategy: AlgoStrategy) -> float:
    entry = float(stock.entry_price or 0)
    one_r = entry * float(strategy.sl_pct)
    is_buy = stock.entry_direction == "BUY"
    sign  = 1 if is_buy else -1
    # Target rounds toward entry (BUY down / SELL up) so the limit level is always tradable
    return snap_to_tick(entry + sign * float(strategy.target_r) * one_r,
                        _tick_for(stock.security_id, entry), "down" if is_buy else "up")


def _calc_pnl(stock: AlgoStock, exit_price: float) -> float:
    qty   = stock.quantity or 1
    entry = float(stock.entry_price or 0)
    return round(
        (exit_price - entry) * qty if stock.entry_direction == "BUY"
        else (entry - exit_price) * qty, 2
    )


def _update_daily_pnl(profile_id: str, pnl: float, db: Session):
    today = date.today()
    row   = db.query(DailyPnl).filter(
        DailyPnl.client_profile_id == profile_id, DailyPnl.date == today
    ).first()
    if row:
        row.closed_pnl  = float(row.closed_pnl  or 0) + pnl
        row.total_pnl   = float(row.total_pnl   or 0) + pnl
        row.trade_count = (row.trade_count or 0) + 1
    else:
        db.add(DailyPnl(
            client_profile_id=profile_id, date=today,
            closed_pnl=pnl, running_pnl=0, total_pnl=pnl, trade_count=1,
        ))
    db.commit()


# ── Monitor tick ──────────────────────────────────────────────────────────────

# ── Live position helpers (broker-style feel) ─────────────────────────────────

_last_live_log: dict[str, float] = {}   # stock.id → monotonic ts of last live log line
LIVE_LOG_ENTERED_SECS  = 30             # open position: P&L line every 30s
LIVE_LOG_WATCHING_SECS = 60             # waiting stock: LTP vs trigger every 60s


def _live_log_due(key: str, every: float) -> bool:
    import time as _t
    now = _t.monotonic()
    if now - _last_live_log.get(key, 0) >= every:
        _last_live_log[key] = now
        return True
    return False


def position_state(stock: AlgoStock, ltp: float, strategy: AlgoStrategy, trail_steps: list) -> dict:
    """Live numbers for an open position: P&L, R multiple, effective (ratcheted) SL, target."""
    entry = float(stock.entry_price or 0)
    qty   = stock.quantity or 1
    one_r = entry * float(strategy.sl_pct)
    if entry <= 0 or one_r <= 0:
        return {}
    t   = _trail_levels(stock, ltp, strategy, trail_steps)
    pnl = t["sign"] * (ltp - entry) * qty
    tgt = _target_price(stock, strategy)
    return {
        "pnl":       round(pnl, 2),
        "pnl_pct":   round(pnl / (entry * qty) * 100, 2) if qty else 0,
        "pnl_r":     round(t["pnl_r"], 2),
        "peak_r":    round(t["peak_r"], 2),
        "sl_price":  round(t["sl_price"], 2),
        "locked_r":  t["locked_r"],
        "target":    round(tgt, 2),
    }


# ══════════════════════════════════════════════════════════════════════════════
#  MONITOR — one loop for ALL clients, paper + live side by side
# ══════════════════════════════════════════════════════════════════════════════

# Per-client strategy / mode snapshot, refreshed every few seconds (plain values → safe to
# keep after the DB session that loaded them is closed).
_CTX_TTL   = 5.0
_ctx_cache = {"ts": 0.0, "map": {}}


def _load_ctx(db: Session, profile_ids: set) -> dict:
    now    = time.monotonic()
    cached = _ctx_cache["map"]
    if (now - _ctx_cache["ts"]) < _CTX_TTL and profile_ids.issubset(cached.keys()):
        return cached

    strats = {s.client_profile_id: s for s in
              db.query(AlgoStrategy).filter(AlgoStrategy.client_profile_id.in_(profile_ids)).all()}
    profs  = {p.id: p for p in
              db.query(ClientProfile).filter(ClientProfile.id.in_(profile_ids)).all()}
    m: dict = {}
    for pid in profile_ids:
        s = strats.get(pid)
        if s is None:
            m[pid] = None
            continue
        m[pid] = SimpleNamespace(
            sl_pct=s.sl_pct,
            target_r=s.target_r,
            trail=parse_trail_steps(s.trail_sl_steps),
            gap_direction_bias=bool(s.gap_direction_bias),
            missed_guard=bool(s.entry_missed_cancel) if s.entry_missed_cancel is not None else True,
            missed_r=float(s.entry_missed_cancel_r) if s.entry_missed_cancel_r is not None else 1.5,
            paper=_is_paper(profs.get(pid), s),
        )
    _ctx_cache.update(ts=now, map=m)
    return m


# ── Copy-master mirroring ─────────────────────────────────────────────────────
# One LIVE client (COPY_MASTER_EMAIL) is the master copy account. Every PAPER client's stock
# that the master also has today follows the master's REAL Dhan trade instead of simulating:
#   • enters only when the master's entry filled at Dhan, at the master's fill price, same side
#   • is skipped when the master's entry was cancelled / failed / never triggered
#   • exits when the master exits, at the master's Dhan exit fill, with the master's reason
# Each paper client keeps its own quantity (risk). Live clients are never mirrored. If the
# master is not set, not live, or has no row for that stock, paper simulates exactly as before.

MIRROR_EXIT_WAIT_SECS = 15          # wait this long for the master's Dhan exit fill, then use its signal price
_mirror_cache = {"ts": 0.0, "pid": None}


def _mirror_pid(db: Session) -> Optional[str]:
    now = time.monotonic()
    if now - _mirror_cache["ts"] < 60:
        return _mirror_cache["pid"]
    pid = None
    email = (get_settings().COPY_MASTER_EMAIL or "").strip().lower()
    if email:
        prof = (db.query(ClientProfile).join(User, User.id == ClientProfile.user_id)
                .filter(func.lower(User.email) == email).first())
        if prof is None:
            print(f"[algo] COPY_MASTER_EMAIL={email}: no client with that email — paper simulates on its own")
        else:
            strat = db.query(AlgoStrategy).filter(AlgoStrategy.client_profile_id == prof.id).first()
            if _is_paper(prof, strat):
                print(f"[algo] COPY_MASTER_EMAIL={email} is a PAPER client — mirroring off until it is set Live")
            else:
                pid = prof.id
    _mirror_cache.update(ts=now, pid=pid)
    return pid


def _mirror_leads(db: Session, today: date) -> tuple[Optional[str], dict]:
    """(master profile id, {security_id: master's AlgoStock today})"""
    pid = _mirror_pid(db)
    if not pid:
        return None, {}
    rows = (db.query(AlgoStock).join(AlgoRun, AlgoRun.id == AlgoStock.run_id)
            .filter(AlgoStock.client_profile_id == pid, AlgoRun.run_date == today).all())
    return pid, {str(r.security_id): r for r in rows}


def _mirror_follow(stock: AlgoStock, lead: AlgoStock, strat, ltp: float, trail_steps: list,
                   book: "_Book", res: "TickResult"):
    sid = str(stock.security_id)
    now = datetime.now(timezone.utc)
    lead_in = bool(lead.entry_price and lead.entry_direction)

    # ── waiting: do exactly what the master does ──────────────────────────────
    if stock.status == "watching":
        if lead.status == "cancelled" or (lead.status == "exited" and not lead_in):
            stock.status      = "cancelled"
            stock.exit_reason = "MIRROR_SKIP"
            book.log(stock.run_id, f"SKIP {stock.symbol}: master copy account did not trade it "
                                   f"({lead.exit_reason or lead.status}) — mirrored")
            return
        if not (lead_in and lead.live_status in ("ENTRY_OK", "EXIT_OK", "EXIT_FAILED")):
            res.open_count += 1                       # master not filled at Dhan yet
            return
        fill = float(lead.live_entry_price or lead.entry_price)
        stock.entry_direction = lead.entry_direction
        stock.status          = "entered"
        stock.entry_price     = fill
        stock.peak_price      = fill
        stock.entry_time      = lead.entry_time or now
        book.traded[stock.run_id] = book.traded.get(stock.run_id, 0) + 1
        sl_price  = _trail_levels(stock, fill, strat, trail_steps)["sl_price"]
        tgt_price = _target_price(stock, strat)
        qty       = int(stock.quantity or 1)
        book.intents.append(OrderIntent(
            mode=PAPER, kind="ENTRY", stock_id=stock.id, run_id=stock.run_id,
            profile_id=stock.client_profile_id, symbol=stock.symbol,
            security_id=sid, side=stock.entry_direction, qty=qty, signal_price=fill))
        book.log(stock.run_id,
                 f"PAPER {stock.entry_direction} {stock.symbol} @ ₹{fill:.2f} | mirrored from master live fill "
                 f"| SL=₹{sl_price:.2f} | target=₹{tgt_price:.2f} | qty={qty}")
        res.open_count += 1
        return

    # ── entered: exit only when the master exits ──────────────────────────────
    if not (stock.entry_price and stock.entry_direction):
        res.open_count += 1
        return
    if lead.live_entry_price and abs(float(stock.entry_price) - float(lead.live_entry_price)) > 1e-6:
        old = float(stock.entry_price)
        stock.entry_price = lead.live_entry_price    # master's Dhan fill arrived after we mirrored the entry
        book.log(stock.run_id, f"{stock.symbol}: entry corrected ₹{old:.2f} → ₹{float(lead.live_entry_price):.2f} "
                               f"(master's actual Dhan fill)")
    new_peak = _favourable_peak(stock, ltp)
    if stock.peak_price is None or float(stock.peak_price) != new_peak:
        stock.peak_price = new_peak

    if lead.status == "exited" and lead_in:
        fill = None
        if lead.live_status == "EXIT_OK" and lead.live_exit_price:
            fill = float(lead.live_exit_price)
        else:
            waited = 0.0
            try:
                if lead.exit_time:
                    et = lead.exit_time if lead.exit_time.tzinfo else lead.exit_time.replace(tzinfo=timezone.utc)
                    waited = (now - et).total_seconds()
            except Exception:
                waited = MIRROR_EXIT_WAIT_SECS
            if lead.live_status != "ENTRY_OK" or waited >= MIRROR_EXIT_WAIT_SECS:
                fill = float(lead.exit_price or ltp)  # no broker fill to copy — use master's exit price
        if fill is None:
            res.open_count += 1                       # master's exit order still at Dhan
            return
        book.exit(stock, strat, lead.exit_reason or "MIRROR", fill, ltp,
                  note=" | mirrored from master live fill")
        return
    if lead.status == "cancelled":                    # master's trade was voided after the fill
        book.exit(stock, strat, "MIRROR", ltp, ltp, note=" | master trade cancelled — closed at LTP")
        return

    res.open_count += 1
    if _live_log_due(f"e-{stock.id}-{stock.run_id}", LIVE_LOG_ENTERED_SECS):
        st = position_state(stock, ltp, strat, trail_steps)
        if st:
            book.log(stock.run_id,
                     f"OPEN {stock.entry_direction} {stock.symbol} LTP=₹{ltp:.2f} "
                     f"| entry=₹{float(stock.entry_price):.2f} | P&L=₹{st['pnl']:+.2f} "
                     f"({st['pnl_r']:+.2f}R) | following master copy account")


@dataclass
class TickResult:
    intents: list = field(default_factory=list)
    active_sids: set = field(default_factory=set)
    open_count: int = 0


class _Book:
    """
    Collects everything one tick changes so it is written with ONE commit:
    per-run log lines (SQL append), per-run counters, per-client daily P&L, live-order intents.
    """

    def __init__(self, db: Session, today: date):
        self.db      = db
        self.today   = today
        self.logs: dict[str, list[str]] = {}
        self.traded: dict[str, int]     = {}
        self.pnl: dict[str, float]      = {}
        self.intents: list[OrderIntent] = []
        self._daily: dict[str, DailyPnl] = {}

    def log(self, run_id: str, msg: str):
        self.logs.setdefault(run_id, []).append(f"[{_stamp()}] {msg}")
        print(f"[algo] {msg}")

    def add_daily(self, profile_id: str, pnl: float):
        row = self._daily.get(profile_id)
        if row is None:
            row = self.db.query(DailyPnl).filter(
                DailyPnl.client_profile_id == profile_id, DailyPnl.date == self.today
            ).first()
            if row is None:
                row = DailyPnl(client_profile_id=profile_id, date=self.today,
                               closed_pnl=0, running_pnl=0, total_pnl=0, trade_count=0)
                self.db.add(row)
            self._daily[profile_id] = row
        row.closed_pnl  = float(row.closed_pnl or 0) + pnl
        row.total_pnl   = float(row.total_pnl or 0) + pnl
        row.trade_count = (row.trade_count or 0) + 1

    def exit(self, stock: AlgoStock, strat, reason: str, fill: float, ltp: float,
             verify_position: bool = False, when: Optional[datetime] = None, note: str = "",
             broker_closed: bool = False):
        """Close one position (shared bookkeeping) and queue the exit on the route its ENTRY took."""
        if stock.live_entry_price and (broker_closed or stock.live_status in ("ENTRY_OK", "ENTRY_PENDING")):
            stock.entry_price = stock.live_entry_price   # live: book from the real Dhan entry fill
        pnl   = _calc_pnl(stock, fill)
        entry = float(stock.entry_price)
        one_r = entry * float(strat.sl_pct)
        rr    = round(pnl / (one_r * (stock.quantity or 1)), 2) if one_r > 0 else 0
        live_pos = stock.live_status in ("ENTRY_OK", "ENTRY_PENDING")

        stock.status      = "exited"
        stock.exit_price  = fill
        stock.exit_time   = when or datetime.now(timezone.utc)
        stock.exit_reason = reason
        stock.pnl         = pnl
        self.pnl[stock.run_id] = self.pnl.get(stock.run_id, 0.0) + pnl

        seen = f" (LTP seen ₹{ltp:.2f})" if abs(fill - ltp) > 1e-9 else ""
        self.log(stock.run_id,
                 f"EXIT {stock.symbol} [{reason}] @ ₹{fill:.2f}{seen} "
                 f"| entry=₹{entry:.2f} | P&L=₹{pnl:+.2f} | R:R={rr:+.2f}R{note}")
        self.add_daily(stock.client_profile_id, pnl)

        self.intents.append(OrderIntent(
            mode=LIVE if live_pos else PAPER,
            kind="EXIT", stock_id=stock.id, run_id=stock.run_id, profile_id=stock.client_profile_id,
            symbol=stock.symbol, security_id=str(stock.security_id),
            side="SELL" if stock.entry_direction == "BUY" else "BUY",
            qty=int(stock.quantity or 1), reason=reason, signal_price=ltp,
            verify_position=True))
        if not live_pos and not strat.paper and not broker_closed:
            self.log(stock.run_id,
                     f"LIVE client: {stock.symbol} has no broker position for this trade — exit recorded in the algo only, no order sent")

    def flush(self):
        # ONE pass over run rows in a fixed (sorted) order: concurrent writers (candle workers, live-order
        # tasks, the log helper) all lock run rows in the same order, so Postgres can never deadlock them.
        for rid in sorted(set(self.traded) | set(self.pnl) | set(self.logs)):
            vals = {}
            if rid in self.traded:
                vals["stocks_traded"] = func.coalesce(AlgoRun.stocks_traded, 0) + self.traded[rid]
            if rid in self.pnl:
                vals["total_pnl"] = func.coalesce(AlgoRun.total_pnl, 0) + self.pnl[rid]
            if rid in self.logs and self.logs[rid]:
                vals["log"] = func.coalesce(AlgoRun.log, "") + "".join(l + "\n" for l in self.logs[rid])
            if vals:
                self.db.execute(update(AlgoRun).where(AlgoRun.id == rid).values(**vals))
        self.db.commit()


def _process_tick(ltp_map: dict) -> TickResult:
    """
    One monitor pass over every client's watching / entered stock (worker thread).
    Fresh session each tick; one commit; broker orders are returned as intents and sent by
    the caller AFTER the commit, in their own tasks.
    """
    db = SessionLocal()
    try:
        today  = date.today()
        res    = TickResult()
        stocks = (
            db.query(AlgoStock)
            .join(AlgoRun, AlgoRun.id == AlgoStock.run_id)
            .filter(AlgoStock.status.in_(("watching", "entered")), AlgoRun.run_date == today)
            .all()
        )
        if not stocks:
            return res

        # Open positions first — nothing about a pending entry may delay an SL / target exit.
        stocks.sort(key=lambda x: 0 if x.status == "entered" else 1)
        ctx  = _load_ctx(db, {s.client_profile_id for s in stocks})
        book = _Book(db, today)
        master_pid, leads = _mirror_leads(db, today)

        for stock in stocks:
            sid = str(stock.security_id)
            res.active_sids.add(sid)
            strat = ctx.get(stock.client_profile_id)
            ltp   = ltp_map.get(sid)
            if not strat or not ltp:
                res.open_count += 1
                continue

            trail_steps = strat.trail

            # PAPER client + master copy account has this stock → follow the master's real trade
            lead = leads.get(sid) if leads else None
            if (lead is not None and strat.paper and stock.client_profile_id != master_pid
                    and stock.live_status is None):
                _mirror_follow(stock, lead, strat, ltp, trail_steps, book, res)
                continue

            # ── WATCHING: wait for the trigger ────────────────────────────────
            if stock.status == "watching":
                buy_t  = float(stock.buy_trigger  or 0)
                sell_t = float(stock.sell_trigger or 0)
                if not buy_t and not sell_t:          # first candle not applied yet
                    res.open_count += 1
                    continue

                direction = None
                if not strat.gap_direction_bias:
                    if buy_t and ltp >= buy_t:
                        direction = "BUY"
                    elif sell_t and ltp <= sell_t:
                        direction = "SELL"
                else:
                    if stock.direction == "UP" and buy_t and ltp >= buy_t:
                        direction = "BUY"
                    elif stock.direction == "DOWN" and sell_t and ltp <= sell_t:
                        direction = "SELL"

                # A resting entry order already FILLED at Dhan (a spike between our LTP samples):
                # the exchange fill is the truth — enter on that side, at that fill.
                broker_fill = BROKER_ENTRIES.pop(stock.id, None) if stock.live_status == "ARMED" else None
                if broker_fill:
                    direction = broker_fill[0]
                    if broker_fill[1]:
                        ltp = float(broker_fill[1])
                    book.log(stock.run_id, f"{stock.symbol}: {direction} entry order filled at Dhan before LTP "
                                           f"showed the trigger — entering {direction}")

                if not direction:
                    res.open_count += 1
                    if _live_log_due(f"w-{stock.id}-{stock.run_id}", LIVE_LOG_WATCHING_SECS):
                        buy_txt  = f"BUY ≥₹{buy_t:.2f} ({(buy_t - ltp) / ltp * 100:+.2f}% away)"  if buy_t  else "BUY n/a"
                        sell_txt = f"SELL ≤₹{sell_t:.2f} ({(ltp - sell_t) / ltp * 100:+.2f}% away)" if sell_t else "SELL n/a"
                        book.log(stock.run_id, f"WATCH {stock.symbol} LTP=₹{ltp:.2f} | {buy_txt} | {sell_txt}")
                    continue

                # Missed-move guard: price is already far beyond the trigger when we first
                # act (late start / outage) → the setup is gone; do not chase it.
                trig   = buy_t if direction == "BUY" else sell_t
                moved  = (ltp - trig) if direction == "BUY" else (trig - ltp)
                one_rt = trig * float(strat.sl_pct)
                moved_r = moved / one_rt if one_rt > 0 else 0.0
                armed    = stock.live_status == "ARMED"
                is_live  = (not strat.paper) or armed       # a stock armed at Dhan stays on the live route
                resting  = armed and bool(stock.buy_order_id if direction == "BUY" else stock.sell_order_id)
                if strat.missed_guard and moved_r > strat.missed_r and not resting:
                    stock.status      = "cancelled"
                    stock.exit_reason = "ENTRY_MISSED"
                    book.log(stock.run_id,
                             f"SKIP {stock.symbol}: {direction} trigger ₹{trig:.2f} is already {moved_r:.1f}R behind "
                             f"LTP ₹{ltp:.2f} (missed-move guard {strat.missed_r:g}R) — entry cancelled")
                    if is_live:
                        book.intents.append(OrderIntent(
                            mode=LIVE, kind="CANCEL", stock_id=stock.id, run_id=stock.run_id,
                            profile_id=stock.client_profile_id, symbol=stock.symbol,
                            security_id=sid, side=direction, qty=int(stock.quantity or 1),
                            reason="ENTRY_MISSED"))
                    continue

                # ── ENTER ─────────────────────────────────────────────────────
                stock.entry_direction = direction
                stock.status          = "entered"
                stock.entry_price     = ltp
                stock.peak_price      = ltp
                stock.entry_time      = datetime.now(timezone.utc)
                book.traded[stock.run_id] = book.traded.get(stock.run_id, 0) + 1
                sl_price  = _trail_levels(stock, ltp, strat, trail_steps)["sl_price"]
                tgt_price = _target_price(stock, strat)
                qty       = int(stock.quantity or 1)
                if not is_live:
                    mode_label, order_note = "PAPER", ""
                else:
                    mode_label = "LIVE"
                    order_note = (" | resting SL-M order at Dhan" if resting else " | MARKET order → Dhan")
                    stock.live_status = "ENTRY_PENDING"     # committed with this tick, before the order is sent
                book.intents.append(OrderIntent(
                    mode=LIVE if is_live else PAPER,
                    kind="ENTRY", stock_id=stock.id, run_id=stock.run_id,
                    profile_id=stock.client_profile_id, symbol=stock.symbol,
                    security_id=sid, side=direction, qty=qty, signal_price=ltp,
                    stop_price=sl_price if is_live else 0.0,
                    target_price=tgt_price if is_live else 0.0))
                book.log(stock.run_id,
                         f"{mode_label} {direction} {stock.symbol} @ ₹{ltp:.2f} "
                         f"| trigger=₹{trig:.2f} | SL=₹{sl_price:.2f} | target=₹{tgt_price:.2f} "
                         f"| qty={qty}{order_note}")
                res.open_count += 1
                continue

            # ── ENTERED: ratchet peak, check SL / target ──────────────────────
            if stock.entry_price and stock.entry_direction and stock.live_status == "EXIT_OK":
                # the resting SL / target order at Dhan closed it (OCO watcher) — book it, send nothing
                info   = BROKER_EXITS.pop(stock.id, None)
                reason = info[0] if info else "BROKER"
                fill   = float(stock.live_exit_price or 0) or (info[1] if info and info[1] else ltp)
                book.exit(stock, strat, reason, fill, ltp, note=" | closed by resting order at Dhan",
                          broker_closed=True)
                continue

            if stock.entry_price and stock.entry_direction:
                new_peak = _favourable_peak(stock, ltp)
                if stock.peak_price is None or float(stock.peak_price) != new_peak:
                    stock.peak_price = new_peak
                should_exit, reason = _check_exit(stock, ltp, strat, trail_steps)
                if not should_exit:
                    res.open_count += 1
                    if stock.live_status in ("ENTRY_OK", "ENTRY_PENDING"):
                        # keep the protective stop at Dhan on the (trailed) SL — live.py acts only on a change
                        book.intents.append(OrderIntent(
                            mode=LIVE, kind="SL_UPDATE", stock_id=stock.id, run_id=stock.run_id,
                            profile_id=stock.client_profile_id, symbol=stock.symbol, security_id=sid,
                            side="SELL" if stock.entry_direction == "BUY" else "BUY",
                            qty=int(stock.quantity or 1),
                            signal_price=float(stock.entry_price),   # entry this SL was computed from (stale-tick check)
                            stop_price=_trail_levels(stock, ltp, strat, trail_steps)["sl_price"]))
                    if _live_log_due(f"e-{stock.id}-{stock.run_id}", LIVE_LOG_ENTERED_SECS):
                        st = position_state(stock, ltp, strat, trail_steps)
                        if st:
                            tag = "LIVE" if stock.live_status in ("ENTRY_OK", "ENTRY_PENDING") else "OPEN"
                            book.log(stock.run_id,
                                     f"{tag} {stock.entry_direction} {stock.symbol} LTP=₹{ltp:.2f} "
                                     f"| entry=₹{float(stock.entry_price):.2f} | P&L=₹{st['pnl']:+.2f} "
                                     f"({st['pnl_r']:+.2f}R) | SL=₹{st['sl_price']:.2f} | target=₹{st['target']:.2f}")
                    continue

                # TARGET behaves like a resting limit order: it fills AT the target price even
                # if our tick only sees the price after it ran past it (paper). SL is a
                # stop-market: fills at the prevailing LTP. Live positions get a market order,
                # so their recorded price is LTP (the real fill is stored in live_exit_price).
                live_pos = stock.live_status in ("ENTRY_OK", "ENTRY_PENDING")
                fill = ltp
                if reason == "TARGET" and not live_pos:
                    fill = _target_price(stock, strat)
                book.exit(stock, strat, reason, fill, ltp)
                continue

            res.open_count += 1

        book.flush()
        res.intents = book.intents
        return res
    except Exception:
        try:
            db.rollback()
        except Exception:
            pass
        raise
    finally:
        db.close()


def _active_sids_sync() -> set:
    db = SessionLocal()
    try:
        rows = (
            db.query(AlgoStock.security_id)
            .join(AlgoRun, AlgoRun.id == AlgoStock.run_id)
            .filter(AlgoStock.status.in_(("watching", "entered")), AlgoRun.run_date == date.today())
            .distinct().all()
        )
        return {str(r[0]) for r in rows}
    finally:
        db.close()


# ── Prices ────────────────────────────────────────────────────────────────────

_last_rest_ltp_ts: float = 0.0
REST_MIN_GAP = 1.5
_last_price_warn = 0.0


async def _gather_prices(sec_ids: list[str], jwt: str, api_key: str, client_id: str) -> dict[str, float]:
    """WebSocket cache first (instant); REST only tops up what is missing (≥1.5s apart)."""
    global _last_rest_ltp_ts, _last_price_warn
    ltp = get_live_prices(sec_ids, max_age=5) if is_ws_connected() else {}
    missing = [s for s in sec_ids if s not in ltp]
    if missing and (time.monotonic() - _last_rest_ltp_ts) >= REST_MIN_GAP:
        _last_rest_ltp_ts = time.monotonic()
        try:
            rest = await asyncio.wait_for(angel_fetch_ltp(jwt, api_key, client_id, missing), 6.0)
            for k, v in (rest or {}).items():
                ltp.setdefault(str(k), v)
        except Exception as e:
            if time.monotonic() - _last_price_warn > 10:
                _last_price_warn = time.monotonic()
                print(f"[algo] REST LTP fallback failed: {type(e).__name__}: {e}")
    return ltp


async def _ws_creds() -> tuple[str, str, str, str]:
    """(jwt, feed_token, client_id, api_key) for the WebSocket — re-read on every reconnect."""
    try:
        await _fresh_master_token()          # refreshes the stored jwt + feed token when due
    except Exception as e:
        print(f"[algo] ws creds: master token refresh failed: {type(e).__name__}: {e}")

    def _read():
        from app.models.master_account import MasterDataAccount
        db = SessionLocal()
        try:
            acc = db.query(MasterDataAccount).first()
            if not acc:
                return "", "", "", ""
            jwt = decrypt(acc.angel_jwt_token) if acc.angel_jwt_token else ""
            cid = decrypt(acc.angel_client_id) if acc.angel_client_id else ""
            key = decrypt(acc.angel_api_key)   if acc.angel_api_key   else ""
            return jwt, (acc.angel_feed_token or ""), cid, key
        finally:
            db.close()

    return await asyncio.to_thread(_read)


# ── EOD force exit ────────────────────────────────────────────────────────────

def _eod_collect_sync() -> list[str]:
    return sorted(_active_sids_sync())


def _eod_apply_sync(ltp_map: dict) -> list[OrderIntent]:
    db = SessionLocal()
    try:
        today  = date.today()
        stocks = (
            db.query(AlgoStock)
            .join(AlgoRun, AlgoRun.id == AlgoStock.run_id)
            .filter(AlgoStock.status.in_(("watching", "entered")), AlgoRun.run_date == today)
            .all()
        )
        if not stocks:
            return []
        ctx  = _load_ctx(db, {s.client_profile_id for s in stocks})
        book = _Book(db, today)
        for stock in stocks:
            strat = ctx.get(stock.client_profile_id) or SimpleNamespace(sl_pct=0.004, paper=True)
            if stock.status == "entered" and stock.entry_price and stock.entry_direction:
                ltp = ltp_map.get(str(stock.security_id)) or float(stock.entry_price)
                book.exit(stock, strat, "EOD", ltp, ltp, verify_position=True)
            else:
                stock.status      = "cancelled"
                stock.exit_reason = "NO_ENTRY"
                book.log(stock.run_id, f"EOD: {stock.symbol} never triggered — closed without a trade")
                if stock.live_status == "ARMED" or stock.buy_order_id or stock.sell_order_id:
                    book.intents.append(OrderIntent(
                        mode=LIVE, kind="CANCEL", stock_id=stock.id, run_id=stock.run_id,
                        profile_id=stock.client_profile_id, symbol=stock.symbol,
                        security_id=str(stock.security_id), side="BUY", qty=int(stock.quantity or 1),
                        reason="EOD"))
        book.flush()
        return book.intents
    except Exception:
        try:
            db.rollback()
        except Exception:
            pass
        raise
    finally:
        db.close()


async def _force_exit_all(jwt: str, api_key: str, client_id: str):
    sids = await asyncio.to_thread(_eod_collect_sync)
    if not sids:
        return
    ltp_map = get_live_prices(sids, max_age=15) if is_ws_connected() else {}
    missing = [s for s in sids if s not in ltp_map]
    if missing:
        try:
            rest = await asyncio.wait_for(angel_fetch_ltp(jwt, api_key, client_id, missing), 12)
            for k, v in (rest or {}).items():
                ltp_map.setdefault(str(k), v)
        except Exception as e:
            print(f"[algo] EOD REST LTP failed: {type(e).__name__}: {e}")
    intents = await asyncio.to_thread(_eod_apply_sync, ltp_map)
    dispatch(intents)


# ── Heartbeat / finish ────────────────────────────────────────────────────────

def _heartbeat_sync(run_ids: list[str], elapsed_min: int):
    db = SessionLocal()
    try:
        for rid in run_ids:
            n = db.query(AlgoStock).filter(
                AlgoStock.run_id == rid, AlgoStock.status.in_(("watching", "entered"))
            ).count()
            _append_run_log(db, rid, [f"[{_stamp()}] Heartbeat: {elapsed_min}min elapsed | {n} position(s) open"])
        db.commit()
    except Exception as e:
        print(f"[algo] heartbeat failed: {type(e).__name__}: {e}")
        db.rollback()
    finally:
        db.close()


def _finish_runs_sync(run_ids: list[str]):
    db = SessionLocal()
    try:
        for rid in run_ids:
            row = db.query(AlgoRun.total_pnl, AlgoRun.stocks_scanned,
                           AlgoRun.stocks_selected, AlgoRun.stocks_traded).filter(AlgoRun.id == rid).first()
            if not row:
                continue
            winners = db.query(AlgoStock).filter(
                AlgoStock.run_id == rid, AlgoStock.status == "exited", AlgoStock.pnl > 0).count()
            losers = db.query(AlgoStock).filter(
                AlgoStock.run_id == rid, AlgoStock.status == "exited", AlgoStock.pnl <= 0).count()
            sep = f"{'─' * 10} RUN COMPLETE {'─' * 10}"
            _append_run_log(db, rid, [
                f"[{_stamp()}] {sep}",
                f"[{_stamp()}] Total P&L: ₹{float(row[0] or 0):.2f}",
                f"[{_stamp()}] Stocks: scanned={row[1]} | selected={row[2]} | traded={row[3]}",
                f"[{_stamp()}] Trades: {winners} winners | {losers} losers | "
                f"Win rate: {round(winners / (winners + losers) * 100, 1) if (winners + losers) > 0 else 0}%",
            ])
            db.execute(update(AlgoRun).where(AlgoRun.id == rid).values(
                status="done", finished_at=datetime.now(timezone.utc)))
        db.commit()
    except Exception as e:
        print(f"[algo] finish_runs failed: {type(e).__name__}: {e}")
        db.rollback()
    finally:
        db.close()


# ── Main daily run ────────────────────────────────────────────────────────────

async def _fresh_master_token() -> tuple[str, str, str]:
    """
    Return (jwt_token, api_key, client_id) for Angel One master account.
    Reads from DB — no in-memory cache.
    """
    db = SessionLocal()
    try:
        return await get_master_token(db)
    finally:
        db.close()


async def _keep_token_alive_until(
    hour: int, minute: int, second: int,
    jwt: str, api_key: str, client_id: str
):
    """
    Ping Dhan LTP every 20 minutes to prevent session timeout.
    Dhan market data tokens expire after ~30 min of inactivity.
    Uses a single stock (security_id=1333 = HDFCBANK) as heartbeat.
    """
    PING_INTERVAL = 20 * 60   # 20 minutes
    HEARTBEAT_SID = ["1333"]  # HDFCBANK — always in NSE_EQ

    while True:
        now_ist = datetime.now(IST)
        target  = now_ist.replace(
            hour=hour, minute=minute, second=second, microsecond=0
        )
        remaining = (target - now_ist).total_seconds()

        if remaining <= 0:
            break

        if remaining <= PING_INTERVAL:
            # Close enough — just wait out the rest
            print(f"[algo] Waiting {remaining:.0f}s until {hour:02d}:{minute:02d}:{second:02d} IST")
            await asyncio.sleep(remaining)
            break

        # Sleep 20 min then ping
        print(f"[algo] Token keep-alive: {remaining:.0f}s to go — "
              f"pinging in {PING_INTERVAL}s")
        await asyncio.sleep(PING_INTERVAL)

        # Ping with single stock LTP to keep session alive
        try:
            prices = await angel_fetch_ltp(jwt, api_key, client_id, HEARTBEAT_SID)
            if prices:
                print(f"[algo] Token keep-alive ping OK "
                      f"(HDFCBANK LTP=₹{list(prices.values())[0]:.2f})")
            else:
                print("[algo] Token keep-alive ping returned empty — "
                      "token may have expired, will refresh at step 2")
        except Exception as e:
            print(f"[algo] Token keep-alive ping error: {e}")




# ── Outage recovery (used on resume) ──────────────────────────────────────────

def replay_first_exit(entry_price: float, direction: str, peak_price: Optional[float],
                      security_id: str, strat, candles: list[dict]) -> dict:
    """
    Walk 1-min candles (oldest first) after an entry and find the FIRST SL / target breach.
    Order inside a candle is unknown, so it is replayed pessimistically:
    open → adverse extreme → favourable extreme → close (an SL breach is seen before a target).
    Returns {"reason": "SL"|"TARGET"|None, "price": float, "time": str, "peak": float}.
    """
    is_buy = direction == "BUY"
    fs = SimpleNamespace(entry_price=entry_price, entry_direction=direction,
                         peak_price=peak_price or entry_price, security_id=security_id)
    for c in candles:
        adverse = c["low"]  if is_buy else c["high"]
        fav     = c["high"] if is_buy else c["low"]
        for px in (c["open"], adverse, fav, c["close"]):
            fs.peak_price = _favourable_peak(fs, px)
            hit, reason = _check_exit(fs, px, strat, strat.trail)
            if hit:
                price = _target_price(fs, strat) if reason == "TARGET" \
                    else _trail_levels(fs, px, strat, strat.trail)["sl_price"]
                return {"reason": reason, "price": price, "time": c["timestamp"], "peak": fs.peak_price}
    return {"reason": None, "price": 0.0, "time": "", "peak": fs.peak_price}


def _recovery_candidates_sync(run_ids: list[str]) -> list[dict]:
    db = SessionLocal()
    try:
        out = []
        rows = db.query(AlgoStock).filter(
            AlgoStock.run_id.in_(run_ids), AlgoStock.status == "entered").all()
        for s in rows:
            if not (s.entry_price and s.entry_direction and s.entry_time):
                continue
            et = s.entry_time if s.entry_time.tzinfo else s.entry_time.replace(tzinfo=timezone.utc)
            out.append({
                "stock_id": s.id, "sid": str(s.security_id), "entry_time": et.astimezone(IST),
            })
        return out
    finally:
        db.close()


def _recovery_apply_sync(run_ids: list[str], candles_by_sid: dict, ltp_map: dict) -> int:
    """Apply the replay to every open position. Returns how many were closed."""
    db = SessionLocal()
    try:
        today = date.today()
        stocks = db.query(AlgoStock).filter(
            AlgoStock.run_id.in_(run_ids), AlgoStock.status == "entered").all()
        if not stocks:
            return 0
        ctx  = _load_ctx(db, {s.client_profile_id for s in stocks})
        book = _Book(db, today)
        closed = 0
        for s in stocks:
            strat   = ctx.get(s.client_profile_id)
            candles = candles_by_sid.get(str(s.security_id)) or []
            if not strat or not candles or not (s.entry_price and s.entry_direction and s.entry_time):
                continue
            et = s.entry_time if s.entry_time.tzinfo else s.entry_time.replace(tzinfo=timezone.utc)
            # candles that start after the entry minute
            after = []
            for c in candles:
                try:
                    ct = datetime.fromisoformat(str(c["timestamp"]))
                    if ct.tzinfo is None:
                        ct = ct.replace(tzinfo=IST)
                except Exception:
                    continue
                if ct > et.astimezone(IST).replace(second=0, microsecond=0):
                    after.append(c)
            if not after:
                continue
            r = replay_first_exit(float(s.entry_price), s.entry_direction,
                                  float(s.peak_price) if s.peak_price else None,
                                  str(s.security_id), strat, after)
            live_pos = s.live_status in ("ENTRY_OK", "ENTRY_PENDING")
            if r["reason"]:
                hh = str(r["time"])[11:16]
                if live_pos:
                    # a REAL position: the breach is in the past, the only honest action is to close it now
                    ltp = ltp_map.get(str(s.security_id)) or float(after[-1]["close"])
                    book.exit(s, strat, r["reason"], ltp, ltp,
                              note=f" | RECOVERED: {r['reason']} level was breached at {hh} while the engine was down — closing at market now")
                else:
                    # paper: book it where the rule would have closed it
                    ltp = ltp_map.get(str(s.security_id)) or r["price"]
                    try:
                        when = datetime.fromisoformat(str(r["time"])).astimezone(timezone.utc)
                    except Exception:
                        when = None
                    book.exit(s, strat, r["reason"], r["price"], ltp, when=when,
                              note=f" | RECOVERED: {r['reason']} was breached at {hh} while the engine was down — booked at the rule price")
                closed += 1
            else:
                # no breach — but keep the best price reached during the outage (trail ratchet)
                if r["peak"] and (s.peak_price is None or float(s.peak_price) != r["peak"]):
                    s.peak_price = r["peak"]
        book.flush()
        _dispatch_later.extend(book.intents)
        return closed
    except Exception:
        try:
            db.rollback()
        except Exception:
            pass
        raise
    finally:
        db.close()


_dispatch_later: list = []        # intents produced in worker threads, dispatched on the event loop


async def _recover_outage(run_ids: list[str], jwt: str, api_key: str, client_id: str):
    """
    The engine was down for a while (crash / redeploy). Positions that touched SL or target in
    the meantime are closed now; the rest get their trailing-SL peak restored.
    """
    cands = await asyncio.to_thread(_recovery_candidates_sync, run_ids)
    now   = datetime.now(IST)
    cands = [c for c in cands if (now - c["entry_time"]).total_seconds() > 120]
    if not cands:
        return
    sids = sorted({c["sid"] for c in cands})
    earliest = min(c["entry_time"] for c in cands)
    from_dt = earliest.strftime("%Y-%m-%d %H:%M")
    to_dt   = now.strftime("%Y-%m-%d %H:%M")

    candles_by_sid: dict[str, list] = {}
    for sid in sids:
        try:
            candles_by_sid[sid] = await asyncio.wait_for(
                angel_fetch_candle(jwt, api_key, client_id, sid, from_dt, to_dt), 15)
        except Exception as e:
            print(f"[algo] recovery candles {sid} failed: {type(e).__name__}: {e}")

    ltp_map = await _gather_prices(sids, jwt, api_key, client_id)
    closed = await asyncio.to_thread(_recovery_apply_sync, run_ids, candles_by_sid, ltp_map)
    if _dispatch_later:
        pending = list(_dispatch_later)
        _dispatch_later.clear()
        dispatch(pending)
    print(f"[algo] Outage recovery: {closed} position(s) closed from {len(cands)} checked")


# ── Monitor supervisor ────────────────────────────────────────────────────────

ORDER_SWEEP_SECS = 30.0           # mid-day leftover-order sweep interval (live clients)

_algo_running = False             # guard against double-runs (also set while resumed)
_monitor_last_tick: float = 0.0
_monitor_active = False
_monitor_started_at: Optional[datetime] = None
_monitor_errors = 0


async def _monitor_and_finish(run_ids: list[str], now_ist: datetime, background: list = ()):
    """
    Monitor loop (every 0.5s until 3:20 PM) → EOD force exit → run summary.
    Shared by the normal daily run and by resume-after-restart.

    This loop is built NOT to die: every tick runs on its own DB session and any exception is
    logged and survived. (The old loop shared one long-lived session; one DB error poisoned it,
    the error handler's own log-write then raised, and the engine stopped silently at 9:16:40
    with positions still open.)
    """
    global _monitor_last_tick, _monitor_active, _monitor_started_at, _monitor_errors
    _monitor_active     = True
    _monitor_started_at = datetime.now(IST)

    try:
        await asyncio.to_thread(_log_runs_sync, run_ids, f"{'─' * 10} STEP 4: MONITORING {'─' * 10}")
        await asyncio.to_thread(
            _log_runs_sync, run_ids,
            "Monitor loop started — entries / SL / target checked every 0.5s until 3:20 PM (paper + live in one loop)")

        eod_ist = datetime.now(IST).replace(hour=15, minute=20, second=0, microsecond=0)
        FAST_TICK, REST_TICK, TOKEN_REFRESH_SECS = 0.5, 1.5, 120
        jwt = api_key = master_cid = ""
        last_token_ts = 0.0
        last_sweep_ts = 0.0
        last_hb_ts    = time.monotonic()
        last_order_sweep = time.monotonic()
        sweep_task: Optional[asyncio.Task] = None
        last_err_log  = 0.0
        active_sids: Optional[set] = None
        consec_err    = 0

        while datetime.now(IST) < eod_ist:
            t0 = time.monotonic()
            _monitor_last_tick = t0
            try:
                if not jwt or t0 - last_token_ts > TOKEN_REFRESH_SECS:
                    jwt, api_key, master_cid = await asyncio.wait_for(_fresh_master_token(), 30)
                    last_token_ts = t0
                if active_sids is None:
                    active_sids = await asyncio.wait_for(asyncio.to_thread(_active_sids_sync), 15)

                ltp_map = await _gather_prices(sorted(active_sids), jwt, api_key, master_cid) if active_sids else {}
                if ltp_map or not active_sids:
                    res = await asyncio.wait_for(asyncio.to_thread(_process_tick, ltp_map), 20)
                    active_sids = res.active_sids
                    if res.intents:
                        dispatch(res.intents)
                    # any stock that missed its trade (guard / live rejection / mirror skip …) → standby
                    if _standby_left() and (t0 - last_sweep_ts >= 1.0 or res.open_count == 0):
                        last_sweep_ts = t0
                        new_ids = await asyncio.wait_for(asyncio.to_thread(_standby_sweep_sync), 15)
                        if new_ids:
                            arm_entries(new_ids)
                            active_sids = None          # include the new security from the next tick
                            res.open_count += len(new_ids)
                    if res.open_count == 0:
                        await asyncio.to_thread(
                            _log_runs_sync, run_ids, "All positions closed — stopping monitor loop early")
                        break
                consec_err = 0

            except asyncio.CancelledError:
                raise
            except Exception as e:
                consec_err += 1
                _monitor_errors += 1
                last_token_ts = 0.0          # force a token re-read
                active_sids   = None         # force a re-query
                if time.monotonic() - last_err_log > 5:
                    last_err_log = time.monotonic()
                    print(f"[algo] Monitor tick error ({consec_err}x): {type(e).__name__}: {e}\n{traceback.format_exc()}")
                    try:
                        await asyncio.wait_for(asyncio.to_thread(
                            _log_runs_sync, run_ids,
                            f"Monitor tick error ({consec_err}x): {type(e).__name__}: {e} — retrying"), 10)
                    except Exception:
                        pass
                await asyncio.sleep(min(2.0, 0.25 * consec_err))
                continue

            # every ~30 s: cancel pending Dhan orders left behind by stocks that are already finished
            # (runs in the background — never delays an SL / target check)
            if time.monotonic() - last_order_sweep >= ORDER_SWEEP_SECS and (sweep_task is None or sweep_task.done()):
                last_order_sweep = time.monotonic()
                sweep_task = asyncio.create_task(sweep_orders(final=False))

            if time.monotonic() - last_hb_ts >= 300:
                last_hb_ts = time.monotonic()
                elapsed = int((datetime.now(IST) - now_ist).total_seconds() // 60)
                print(f"[algo] Heartbeat: {elapsed}min elapsed | ws={ws_stats()}")
                try:
                    await asyncio.wait_for(asyncio.to_thread(_heartbeat_sync, run_ids, elapsed), 15)
                except Exception:
                    pass

            # Sleep only the remainder of the interval (processing time counts)
            interval = FAST_TICK if is_ws_connected() else REST_TICK / 3
            await asyncio.sleep(max(0.05, interval - (time.monotonic() - t0)))

        # candle workers must be finished before the EOD sweep
        for t in background:
            try:
                await asyncio.wait_for(asyncio.shield(t), 60)
            except Exception:
                pass

        # ── EOD force exit ───────────────────────────────────────────────
        try:
            await asyncio.to_thread(_log_runs_sync, run_ids, f"{'─' * 10} STEP 5: EOD FORCE EXIT (3:20 PM) {'─' * 10}")
            try:
                jwt, api_key, master_cid = await asyncio.wait_for(_fresh_master_token(), 30)
            except Exception as e:
                print(f"[algo] EOD token refresh failed: {type(e).__name__}: {e}")
            await _force_exit_all(jwt, api_key, master_cid)
        except Exception as e:
            print(f"[algo] EOD force exit error: {type(e).__name__}: {e}\n{traceback.format_exc()}")

        await wait_pending(45)

        # ── Final order sweep: nothing of the algo may stay pending at Dhan once we stop ──
        try:
            if sweep_task is not None and not sweep_task.done():
                await asyncio.wait({sweep_task}, timeout=20)
            await asyncio.to_thread(_log_runs_sync, run_ids, f"{'─' * 10} STEP 6: PENDING ORDER SWEEP {'─' * 10}")
            await asyncio.wait_for(sweep_orders(final=True), 120)
            await wait_pending(30)
        except Exception as e:
            print(f"[algo] final order sweep error: {type(e).__name__}: {e}\n{traceback.format_exc()}")
            try:
                await asyncio.to_thread(_log_runs_sync, run_ids,
                                        f"⚠ Pending order sweep failed ({type(e).__name__}: {e}) — "
                                        f"CHECK PENDING ORDERS IN THE DHAN APP")
            except Exception:
                pass

        await asyncio.to_thread(_finish_runs_sync, run_ids)
    finally:
        _monitor_active = False


async def resume_monitoring_if_needed() -> bool:
    """
    Called at server start AND by the watchdog. If today's run died while monitoring (deploy,
    crash, error) nothing would be watching open positions — SL / target / trailing would silently
    stop. Pick them back up from the DB, recover anything that was breached while we were down,
    re-derive triggers that never got written, and carry on. Returns True if monitoring ran.
    """
    global _algo_running
    if _algo_running:
        return False
    now = datetime.now(IST)
    if now.weekday() >= 5 or now < now.replace(hour=9, minute=16, second=0, microsecond=0):
        return False

    def _plan():
        db = SessionLocal()
        try:
            today = date.today()
            runs = db.query(AlgoRun.id, AlgoRun.status).filter(
                AlgoRun.run_date == today, AlgoRun.status.in_(("running", "error"))).all()
            if not runs:
                return None
            run_ids = [r[0] for r in runs]
            open_rows = db.query(AlgoStock.id, AlgoStock.security_id, AlgoStock.status,
                                 AlgoStock.buy_trigger, AlgoStock.sell_trigger).filter(
                AlgoStock.run_id.in_(run_ids), AlgoStock.status.in_(("watching", "entered"))).all()
            if not open_rows:
                return None
            missing: dict[str, list[str]] = {}
            for sid_row, sec, st, bt, sl in open_rows:
                if st == "watching" and bt is None and sl is None:
                    missing.setdefault(str(sec), []).append(sid_row)
            return {"run_ids": run_ids, "sec_ids": sorted({str(r[1]) for r in open_rows}), "missing": missing}
        finally:
            db.close()

    took_lock = False
    try:
        plan = await asyncio.to_thread(_plan)
        if not plan or _algo_running:
            return False
        _algo_running = True
        took_lock = True

        run_ids = plan["run_ids"]
        print(f"[algo] RESUME — {len(plan['sec_ids'])} open/watching stock(s), {len(run_ids)} run(s)")
        jwt, api_key, master_cid = await _fresh_master_token()

        await ensure_ws_running(_ws_creds, plan["sec_ids"])
        print(f"[algo] WebSocket (resume): {ws_stats()}")

        def _mark():
            db = SessionLocal()
            try:
                db.execute(update(AlgoRun).where(AlgoRun.id.in_(run_ids), AlgoRun.status == "error")
                           .values(status="running"))
                db.commit()
            finally:
                db.close()
        await asyncio.to_thread(_mark)
        await asyncio.to_thread(_log_runs_sync, run_ids, f"{'─' * 10} RESUMED {'─' * 10}")
        await asyncio.to_thread(_log_runs_sync, run_ids,
                                "Engine was not monitoring (restart / crash) — resumed; checking for SL / target hits while it was down")

        await _recover_outage(run_ids, jwt, api_key, master_cid)

        tasks = []
        for sid, stock_ids in plan["missing"].items():
            tasks.append(asyncio.create_task(_candle_worker(sid, stock_ids, jwt, api_key, master_cid)))

        await _monitor_and_finish(run_ids, now, background=tasks)
        return True
    except Exception as e:
        print(f"[algo] Resume error: {type(e).__name__}: {e}")
        traceback.print_exc()
        return False
    finally:
        if took_lock:
            _algo_running = False


async def engine_watchdog():
    """
    Every 15s during market hours: if the engine is NOT running but today's run still has open
    / watching stocks (it crashed), restart monitoring. Complements the on-boot resume.
    """
    await asyncio.sleep(20)
    while True:
        try:
            now   = datetime.now(IST)
            start = now.replace(hour=9, minute=16, second=30, microsecond=0)
            end   = now.replace(hour=15, minute=20, second=0, microsecond=0)
            if now.weekday() < 5 and start <= now < end and not _algo_running:
                if await resume_monitoring_if_needed():
                    print("[watchdog] monitoring was restarted and has now finished")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            print(f"[watchdog] error: {type(e).__name__}: {e}")
        await asyncio.sleep(15)


async def catchup_run_if_needed():
    """
    Server (re)started on a trading morning AFTER the 8:00 scheduler slot but before the
    opening scan (9:12): the scheduler already scheduled "tomorrow", so today's run would never
    start. Start it now (run_daily_algo waits for 8:45 / 9:12:30 / 9:16 on its own).
    """
    global _algo_running
    await asyncio.sleep(8)
    now = datetime.now(IST)
    if now.weekday() >= 5 or _algo_running:
        return
    if not (now.replace(hour=8, minute=0, second=0, microsecond=0) <= now < now.replace(hour=9, minute=12, second=0, microsecond=0)):
        return

    def _has_run():
        db = SessionLocal()
        try:
            return db.query(AlgoRun).filter(
                AlgoRun.run_date == date.today(), AlgoRun.status.in_(("running", "done"))).count() > 0
        finally:
            db.close()

    if await asyncio.to_thread(_has_run):
        return
    print("[algo] CATCH-UP: server started after 8:00 AM — starting today's run now")

    # Live clients' Dhan tokens are normally refreshed by the 8:00 job we just missed
    try:
        from app.services.token_manager import _refresh_one_profile
        def _live_profiles():
            db = SessionLocal()
            try:
                return [p for p, s in _subscribed_clients(db) if not _is_paper(p, s)]
            finally:
                db.close()
        for p in await asyncio.to_thread(_live_profiles):
            db = SessionLocal()
            try:
                prof = db.query(ClientProfile).filter(ClientProfile.id == p.id).first()
                if prof:
                    await _refresh_one_profile(prof, db)
            finally:
                db.close()
    except Exception as e:
        print(f"[algo] catch-up live token refresh failed: {type(e).__name__}: {e}")

    await run_daily_algo()


def todays_run_exists() -> bool:
    db = SessionLocal()
    try:
        return db.query(AlgoRun).filter(AlgoRun.run_date == date.today()).count() > 0
    finally:
        db.close()


async def algo_start_guard():
    """
    Independent of the 8:00 scheduler: if nothing has started today's run by 8:46 (scheduler stuck
    on a slow scrip download / token retry, crashed, or the server restarted), start it — but only
    while the 9:12:30 opening scan can still happen on time.
    """
    while True:
        try:
            await asyncio.sleep(20)
            now = datetime.now(IST)
            if now.weekday() >= 5 or _algo_running:
                continue
            if not (now.replace(hour=8, minute=46, second=0, microsecond=0) <= now
                    < now.replace(hour=9, minute=12, second=0, microsecond=0)):
                continue
            if await asyncio.to_thread(todays_run_exists):
                continue
            print("[algo] START GUARD: no run started by 8:46 — starting today's run now")
            await run_daily_algo()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            print(f"[algo] start guard error: {type(e).__name__}: {e}")


async def trigger_or_resume() -> str:
    """Manual 'Trigger Run Now': before 9:16 start the normal run; after 9:16 restart monitoring."""
    now = datetime.now(IST)
    if now >= now.replace(hour=9, minute=16, second=0, microsecond=0):
        if _algo_running:
            return "engine already running"
        ok = await resume_monitoring_if_needed()
        return "monitoring resumed" if ok else "nothing to resume (no open positions / run not started today)"
    await run_daily_algo()
    return "run started"


def engine_status() -> dict:
    now = time.monotonic()
    return {
        "running":              _algo_running,
        "monitor_active":       _monitor_active,
        "monitor_started_at":   _monitor_started_at.isoformat() if _monitor_started_at else None,
        "last_tick_ago_secs":   round(now - _monitor_last_tick, 1) if _monitor_last_tick else None,
        "tick_errors":          _monitor_errors,
        "live_orders_in_flight": live_in_flight(),
        "ws":                   ws_stats(),
    }



def _log_mode(run: AlgoRun, profile: ClientProfile, strategy: AlgoStrategy, db: Session):
    """Say clearly in the client's log whether this run places REAL orders, and why not if it can't."""
    paper = _is_paper(profile, strategy)
    if paper:
        _log(run, "Mode: PAPER — simulated trades only, no orders are sent", db)
    else:
        _log(run, "Mode: LIVE — real orders at Dhan: entry stops at 9:16, protective stop after fill", db)
        from app.services.execution.live import preflight_problems
        for pr in preflight_problems(profile):
            _log(run, f"LIVE pre-flight warning: {pr}", db)
    if profile.paper_trading != strategy.paper_trading:
        _log(run, f"Note: profile flag paper_trading={profile.paper_trading} differs from algo flag "
                  f"paper_trading={strategy.paper_trading} — the ALGO flag (Clients page badge) is used", db)



async def run_daily_algo():
    global _algo_running
    if _algo_running:
        print("[algo] Already running — skipping duplicate trigger")
        return
    _algo_running = True
    # Do NOT clear token cache here — master token was refreshed at 8:00 AM
    # and is still valid. Clearing would force a new TOTP login at 8:45
    # which would invalidate the master token and cause 401 errors.

    db = SessionLocal()
    runs = {}
    try:
        now_ist = datetime.now(IST)
        print(f"[algo] ═══════════════════════════════════════")
        print(f"[algo] WOI Algo Engine starting — {now_ist.strftime('%Y-%m-%d %H:%M:%S IST')}")
        print(f"[algo] ═══════════════════════════════════════")

        clients = _subscribed_clients(db)
        if not clients:
            print("[algo] No subscribed clients — nothing to do")
            return

        print(f"[algo] Subscribed clients: {len(clients)}")
        try:
            synced = _sync_master_config(db, clients)
        except Exception as e:
            db.rollback()
            synced = {}
            print(f"[algo] Master config sync failed ({type(e).__name__}: {e}) — client settings used as they are")

        print("[algo] Getting master data account token...")
        jwt, api_key, master_client_id = await _fresh_master_token()
        print(f"[algo] Master token OK (client_id: {master_client_id})")

        # Get feed token for WebSocket from DB
        from app.models.master_account import MasterDataAccount
        _acc = db.query(MasterDataAccount).first()
        _feed_token = _acc.angel_feed_token if _acc and _acc.angel_feed_token else ""
        if _feed_token:
            print(f"[algo] Feed token available for WebSocket")
        else:
            print("[algo] WARNING: No feed token — WebSocket will not start. Run Test in Settings.")

        # Create/reuse today's run for each client
        for profile, strategy in clients:
            run = _get_or_create_run(profile.id, strategy.id, db)
            run.status     = "scanning"
            run.started_at = datetime.now(timezone.utc)
            db.commit()
            runs[profile.id] = (run, strategy)
            _log(run, f"═══ WOI Algo run started — {now_ist.strftime('%Y-%m-%d')} ═══", db)
            _log_mode(run, profile, strategy, db)
            if synced.get(profile.id):
                _log(run, "Master config applied — corrected: " + ", ".join(synced[profile.id]), db)
            _log(run,
                f"Strategy: {strategy.name} | Gap: {strategy.gap_min}–{strategy.gap_max}% | "
                f"Risk: ₹{effective_risk(strategy):.0f} (₹{float(strategy.risk_per_trade or 0):.0f} × "
                f"{float(strategy.risk_multiplier or 1):g}) | Target: 1:{strategy.target_r}R | "
                f"Max stocks: {strategy.max_stocks_per_day}", db)

        # Load universes
        client_universes: dict[str, list[dict]] = {}
        all_meta: dict[str, dict] = {}
        for profile, strategy in clients:
            universe = _load_universe(strategy, db)
            client_universes[profile.id] = universe
            for u in universe:
                all_meta[u["security_id"]] = u
            run, _ = runs[profile.id]
            _log(run, f"Universe loaded: {len(universe)} active stocks", db)

        combined_universe = list(all_meta.values())
        print(f"[algo] Combined universe: {len(combined_universe)} unique stocks across all clients")

        # ── Start WebSocket stream for live prices ─────────────────────────
        # Subscribe all 501 stocks once — continuous LTP stream
        # Used during monitor loop instead of repeated REST calls
        if _feed_token:
            sid_list = [u["security_id"] for u in combined_universe]
            await ensure_ws_running(_ws_creds, sid_list)
            print(f"[algo] WebSocket: {ws_stats()}")
        else:
            print("[algo] Skipping WebSocket — no feed token")

        # ══════════════════════════════════════════════════════════════════
        # CENTRAL MARKET DATA STEPS — run ONCE for all subscribers
        # Steps 1–2 are master-account operations; no per-client logging
        # ══════════════════════════════════════════════════════════════════

        # ── STEP 1: 8:45 AM — prev close snapshot → DB ─────────────────
        print("[algo] ─── STEP 1: PREV CLOSE SNAPSHOT (8:45 AM) ───")
        await _wait_until(8, 45, 0, "prev close snapshot")
        jwt, api_key, master_client_id = await _fresh_master_token()

        existing = db.query(DailyPriceSnapshot).filter(
            DailyPriceSnapshot.trade_date == date.today(),
            DailyPriceSnapshot.prev_close != None,
        ).count()

        if existing < len(combined_universe) * 0.9:
            print(f"[algo] Fetching prev close LTP for {len(combined_universe)} stocks...")
            # Non-fatal: the 9:12:30 scan replaces this provisional prev close with the
            # official one anyway, so a failure here must not stop the day's trading.
            try:
                saved = await _fetch_and_save_prev_close(jwt, api_key, master_client_id, combined_universe, db)
            except Exception as e:
                print(f"[algo] STEP 1 failed ({type(e).__name__}: {e}) — continuing; "
                      f"9:12:30 scan will fill the official prev close")
                saved = 0
            print(f"[algo] Prev close snapshot: {saved}/{len(combined_universe)} stocks saved")
            if saved < len(combined_universe) * 0.9:
                print(f"[algo] WARNING: Only {saved} of {len(combined_universe)} returned LTP")
        else:
            print(f"[algo] Prev close already in DB ({existing} rows) — skipping fetch")

        prev_in_db = db.query(DailyPriceSnapshot).filter(
            DailyPriceSnapshot.trade_date == date.today(),
            DailyPriceSnapshot.prev_close != None,
        ).count()

        # Log once to each client's run (summary only)
        for _, (run, _) in runs.items():
            _log_separator(run, "STEP 1: PREV CLOSE SNAPSHOT", db)
            _log(run, f"Master: prev close snapshot done — {prev_in_db} stocks in DB", db)

        # ── STEP 2: 9:12:30 — opening price → DB → compute gaps ────────
        print("[algo] ─── STEP 2: OPENING PRICE SCAN (9:12:30) ───")
        await _keep_token_alive_until(9, 12, 30, jwt, api_key, master_client_id)
        jwt, api_key, master_client_id = await _fresh_master_token()

        print(f"[algo] Fetching opening LTP for {len(combined_universe)} stocks...")
        open_saved = await _fetch_and_save_open_price(jwt, api_key, master_client_id, combined_universe, db)

        # Load gap results from DB (single source of truth)
        all_gaps = _load_gaps_from_db(combined_universe, db)

        bands = {"0–1%": 0, "1–3%": 0, "3–8%": 0, "8%+": 0}
        for d in all_gaps.values():
            g = abs(d["gap_pct"])
            if g < 1:   bands["0–1%"] += 1
            elif g < 3: bands["1–3%"] += 1
            elif g < 8: bands["3–8%"] += 1
            else:       bands["8%+"]  += 1
        print(f"[algo] Opening prices: {open_saved} stocks | Gap distribution: {bands}")

        # Log once to each client's run (summary only)
        for _, (run, _) in runs.items():
            _log_separator(run, "STEP 2: OPENING PRICE SCAN", db)
            _log(run, f"Master: {open_saved} opening prices fetched | Gap computed for {len(all_gaps)} stocks", db)
            _log(run, f"Gap distribution: {bands}", db)

        # ── STEP 3: Filter & select ─────────────────────────────────────
        # One client's failure (DB hiccup, bad config) must never stop the other clients.
        # Failed clients are retried once; anything still failing is noted in that client's log only.
        async def _select_for_client(profile, strategy):
            run, strat = runs[profile.id]
            client_sids = {u["security_id"] for u in client_universes[profile.id]}
            client_gaps = {sid: d for sid, d in all_gaps.items() if sid in client_sids}
            run.stocks_scanned = len(client_sids)
            selected = _apply_filters(client_gaps, strat, run, db)   # top max_n + standby
            max_n = int(strat.max_stocks_per_day)
            run.stocks_selected = min(max_n, len(selected))
            db.commit()

            if not selected:
                _log(run, "No stocks selected — algo will idle until 3:20 PM then exit", db)
            else:
                # Circuit limit filter — remove stocks at upper/lower circuit
                _log(run, f"Checking circuit limits for {len(selected)} stocks via Angel One FULL quote...", db)
                try:
                    sids_to_check = [s["security_id"] for s in selected]
                    full_data = await angel_fetch_full_quote(
                        jwt, api_key, master_client_id, sids_to_check
                    )
                    circuit_passed = []
                    for item in selected:
                        sid  = item["security_id"]
                        quot = full_data.get(str(sid))
                        if not quot:
                            circuit_passed.append(item)
                            continue
                        ltp   = quot.get("ltp", 0)
                        upper = quot.get("upper_circuit", 0)
                        lower = quot.get("lower_circuit", 0)
                        at_upper = upper > 0 and ltp >= upper * 0.999
                        at_lower = lower > 0 and ltp <= lower * 1.001
                        if at_upper:
                            _log(run, f"  REMOVED {item['symbol']}: at UPPER circuit ₹{upper} — cannot buy", db)
                        elif at_lower:
                            _log(run, f"  REMOVED {item['symbol']}: at LOWER circuit ₹{lower} — cannot sell", db)
                        else:
                            item["upper_circuit"] = upper
                            item["lower_circuit"] = lower
                            _circuits[str(sid)] = (float(upper or 0), float(lower or 0))
                            circuit_passed.append(item)
                            _log(run, f"  OK {item['symbol']}: LTP=₹{ltp} UC=₹{upper} LC=₹{lower}", db)
                    _log(run, f"Circuit filter: {len(circuit_passed)}/{len(selected)} stocks passed", db)
                    selected = circuit_passed
                except Exception as e:
                    _log(run, f"Circuit limit check failed: {e} — proceeding without filter", db)

                # first max_n trade; the next STANDBY_STOCKS wait as standby (circuit removals back-filled)
                standby  = selected[max_n:max_n + STANDBY_STOCKS]
                selected = selected[:max_n]
                with _standby_lock:
                    _standby[run.id] = [{**s, "profile_id": profile.id} for s in standby]
                if standby:
                    _log(run, f"Trading {len(selected)} stocks: {', '.join(s['symbol'] for s in selected)} | "
                              f"standby: {', '.join(s['symbol'] for s in standby)}", db)

                for item in selected:
                    exists = db.query(AlgoStock).filter(
                        AlgoStock.run_id      == run.id,
                        AlgoStock.security_id == item["security_id"],
                    ).first()
                    if not exists:
                        db.add(AlgoStock(
                            run_id=run.id,
                            client_profile_id=profile.id,
                            symbol=item["symbol"],
                            security_id=item["security_id"],
                            gap_pct=item["gap_pct"],
                            direction="UP" if item["gap_pct"] > 0 else "DOWN",
                            prev_close=item["prev_close"],
                            status="watching",
                            source="preopen",
                        ))
                db.commit()

        _reset_standby()
        pending = list(clients)
        for _attempt in (1, 2):
            failed = []
            for profile, strategy in pending:
                try:
                    await _select_for_client(profile, strategy)
                except Exception as e:
                    print(f"[algo] Stock selection failed for client {profile.id} (attempt {_attempt}): {type(e).__name__}: {e}")
                    try:
                        db.rollback()
                    except Exception:
                        pass
                    failed.append((profile, strategy))
            pending = failed
            if not pending:
                break
            await asyncio.sleep(2)
        for profile, strategy in pending:
            try:
                _log(runs[profile.id][0], "Stock selection failed twice — no stocks for this client today (other clients unaffected)", db)
            except Exception:
                try:
                    db.rollback()
                except Exception:
                    pass

        # ── STEP 4: 9:16:00 first candle ───────────────────────────────
        # ONE candle fetch per unique security_id, ALL in parallel; the monitor loop starts
        # immediately and each stock becomes tradable the moment its own candle lands.
        print("[algo] ─── STEP 3: FIRST CANDLE (9:16:00) ───")
        await _wait_until(9, 16, 0, "first candle")
        jwt, api_key, master_client_id = await _fresh_master_token()

        all_watching: dict[str, list[str]] = {}        # security_id → [AlgoStock.id, ...]
        for profile, _ in clients:
            run, strat = runs[profile.id]
            run.status = "running"
            db.commit()
            for stock in db.query(AlgoStock).filter(
                AlgoStock.run_id == run.id, AlgoStock.status == "watching"
            ).all():
                all_watching.setdefault(stock.security_id, []).append(stock.id)

        print(f"[algo] Fetching first candle for {len(all_watching)} unique stocks in parallel (across all clients)...")
        candle_tasks = [
            asyncio.create_task(_candle_worker(sid, ids, jwt, api_key, master_client_id))
            for sid, ids in all_watching.items()
        ]
        # standby-only securities: fetch their candle too, so a replacement is ready at once
        with _standby_lock:
            standby_sids = {str(c["security_id"]) for lst in _standby.values() for c in lst}
        for sid in sorted(standby_sids - {str(s) for s in all_watching}):
            candle_tasks.append(asyncio.create_task(
                _standby_candle_worker(sid, jwt, api_key, master_client_id)))
        if standby_sids:
            print(f"[algo] Standby candles: {len(standby_sids)} securities ready for CIRCUIT_ROOM replacement")

        run_ids = [runs[p.id][0].id for p, _ in clients]
        # (the monitor works on its own short-lived sessions — this one stays idle until the end)

        await _monitor_and_finish(run_ids, now_ist, background=candle_tasks)

        print("[algo] ═══ Daily run complete ═══")

    except Exception as e:
        print(f"[algo] FATAL ERROR: {e}")
        import traceback; traceback.print_exc()
        try:
            db.rollback()
        except Exception:
            pass
        for _, (run, _) in (runs.items() if runs else []):
            try:
                _log(run, f"FATAL ERROR: {type(e).__name__}: {e}", db)
                db.execute(update(AlgoRun).where(AlgoRun.id == run.id).values(status="error"))
                db.commit()
            except Exception:
                try:
                    db.rollback()
                except Exception:
                    pass
    finally:
        _algo_running = False
        db.close()
