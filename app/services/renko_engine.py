"""
app/services/renko_engine.py — Strategy 2: Renko (admin only, PAPER only)

Shared with Strategy 1 (read-only use): daily price snapshot, master data account,
WebSocket prices, 9:15 candle, stock filters and SL / target / trailing maths.
Nothing here imports the execution package, so no broker order can ever be sent.

  9:14  selection — same universe + gap / price / BE / circuit filters as Strategy 1
  9:16  bricks = prev close → open, then open → 9:15 close
        side   = direction of the LAST closed brick, limit order at that brick's close
  then  paper fill when LTP touches the limit → SL / target / trailing → 3:20 exit

Brick size = opening price × brick_pct. The second leg is measured from the opening
price itself (not from the last gap brick), and one full brick is enough to flip side.
"""
import asyncio
import json
import math
import time
import traceback
from datetime import datetime, date, timezone
from types import SimpleNamespace
from typing import Optional

from sqlalchemy import update, func

from app.core.database import EngineSessionLocal as SessionLocal
from app.models.renko import RenkoConfig, RenkoRun, RenkoTrade
from app.models.trading import MasterAlgoConfig, DailyPriceSnapshot
from app.services import algo_engine as ae
from app.services.angel_one import angel_fetch_full_quote, angel_fetch_first_candle, angel_fetch_ltp
from app.services.angel_ws import ensure_ws_running, get_live_prices, is_ws_connected

SELECT_AT        = (9, 14, 0)
SIGNAL_AT        = (9, 16, 1)    # 1s after Strategy 1, so its candle requests queue first
LAST_PLACE_AT    = (9, 20, 0)    # never place the opening orders later than this
EOD_AT           = (15, 20, 0)
SPARE_CANDIDATES = 5             # replacements for no-candle / no-brick / circuit-room stocks
REST_GAP         = 3.0           # own REST fallback, spaced out so Strategy 1 keeps priority

_first_tick_done: set = set()    # trade ids whose limit order has already met the market once
_last_rest_ts = 0.0


def _now() -> datetime:
    return datetime.now(ae.IST)


def _at(t: tuple) -> datetime:
    return _now().replace(hour=t[0], minute=t[1], second=t[2], microsecond=0)


def _append(db, run_id: str, lines: list):
    if lines:
        db.execute(update(RenkoRun).where(RenkoRun.id == run_id).values(
            log=func.coalesce(RenkoRun.log, "") + "".join(f"[{ae._stamp()}] {l}\n" for l in lines)))


def _log(run_id: str, *lines: str):
    db = SessionLocal()
    try:
        _append(db, run_id, list(lines))
        db.commit()
    finally:
        db.close()
    for l in lines:
        print(f"[renko] {l}")


def _set_status(run_id: str, status: str):
    db = SessionLocal()
    try:
        vals = {"status": status}
        if status in ("done", "skipped"):
            vals["finished_at"] = datetime.now(timezone.utc)
        db.execute(update(RenkoRun).where(RenkoRun.id == run_id).values(**vals))
        db.commit()
    finally:
        db.close()


def get_config(db) -> RenkoConfig:
    cfg = db.query(RenkoConfig).filter(RenkoConfig.id == 1).first()
    if not cfg:
        cfg = RenkoConfig(id=1)
        db.add(cfg)
        db.commit()
        db.refresh(cfg)
    return cfg


def _selection_config(db):
    """Strategy 1's master config (stock filters are identical for both strategies)."""
    cfg = db.query(MasterAlgoConfig).filter(MasterAlgoConfig.id == 1).first()
    if cfg:
        return cfg
    from app.routers.algo import _ABSOLUTE_DEFAULTS
    return SimpleNamespace(**_ABSOLUTE_DEFAULTS)


# ── Renko signal ──────────────────────────────────────────────────────────────

def _bricks(start: float, end: float, size: float) -> int:
    """Signed number of whole bricks closed between two prices."""
    n = int(math.floor(abs(end - start) / size + 1e-9))
    return n if end >= start else -n


def renko_signal(prev_close: float, open_price: float, candle_close: float, brick_pct: float) -> dict:
    """direction is None when neither leg closed a brick."""
    size = open_price * brick_pct
    gap_n    = _bricks(prev_close, open_price, size) if size > 0 else 0
    candle_n = _bricks(open_price, candle_close, size) if size > 0 else 0
    direction, level = None, None
    if candle_n:
        direction, level = ("BUY" if candle_n > 0 else "SELL"), open_price + candle_n * size
    elif gap_n:
        direction, level = ("BUY" if gap_n > 0 else "SELL"), prev_close + gap_n * size
    return {"brick_size": size, "gap_bricks": gap_n, "candle_bricks": candle_n,
            "direction": direction, "level": level}


# ── Step 1: selection ─────────────────────────────────────────────────────────

def _snapshot_count(sids: list) -> int:
    db = SessionLocal()
    try:
        return db.query(DailyPriceSnapshot).filter(
            DailyPriceSnapshot.trade_date == date.today(),
            DailyPriceSnapshot.security_id.in_(sids),
            DailyPriceSnapshot.gap_pct.isnot(None)).count()
    finally:
        db.close()


async def _ensure_snapshot(run_id: str, universe: list, jwt: str, api_key: str, client_id: str):
    """Use Strategy 1's 9:12:30 snapshot. Fetch it here only if Strategy 1 did not run today."""
    sids = [u["security_id"] for u in universe]
    if _snapshot_count(sids):
        return
    while ae._algo_running and _now() < _at((9, 15, 30)):     # Strategy 1 may still be writing it
        await asyncio.sleep(5)
        if _snapshot_count(sids):
            return
    _log(run_id, "No price snapshot from Strategy 1 — fetching it with the master account")
    quotes = await angel_fetch_full_quote(jwt, api_key, client_id, sids)
    closes = {s: q["close"] for s, q in quotes.items() if (q.get("close") or 0) > 0}
    opens  = {s: (q.get("open") or q.get("ltp")) for s, q in quotes.items()}
    db = SessionLocal()
    try:
        ae._upsert_prev_close(closes, universe, db)
        ae._upsert_open_price(opens, db, closes=closes)
    finally:
        db.close()


async def _select(run_id: str):
    jwt, api_key, client_id = await ae._fresh_master_token()
    db = SessionLocal()
    try:
        cfg = _selection_config(db)
        max_n = int(cfg.max_stocks_per_day)
        universe = ae._load_universe(cfg, db)
        await _ensure_snapshot(run_id, universe, jwt, api_key, client_id)
        db.rollback()                                           # fresh read after the wait
        gaps = ae._load_gaps_from_db(universe, db)
        sids = {u["security_id"] for u in universe}
        gaps = {s: d for s, d in gaps.items() if s in sids}
        passed = ae._filter_gaps(gaps, cfg)[0]
        ranked = passed[:max_n + SPARE_CANDIDATES + 3]          # +3: room for circuit removals

        lines = [f"Universe {len(gaps)} | {len(passed)} passed the filters "
                 f"(gap {float(cfg.gap_min)}–{float(cfg.gap_max)}%)"]
        if ranked:
            try:
                full = await angel_fetch_full_quote(jwt, api_key, client_id, [c["security_id"] for c in ranked])
                kept = []
                for c in ranked:
                    q = full.get(str(c["security_id"])) or {}
                    ltp, uc, lc = q.get("ltp", 0), q.get("upper_circuit", 0), q.get("lower_circuit", 0)
                    if (uc > 0 and ltp >= uc * 0.999) or (lc > 0 and ltp <= lc * 1.001):
                        lines.append(f"REMOVED {c['symbol']}: at circuit limit")
                        continue
                    c["upper_circuit"], c["lower_circuit"] = uc, lc
                    kept.append(c)
                ranked = kept
            except Exception as e:
                lines.append(f"Circuit limit check failed: {e} — proceeding without it")
        ranked = ranked[:max_n + SPARE_CANDIDATES]
        lines.append("Candidates: " + (", ".join(f"{c['symbol']}({c['gap_pct']:+.2f}%)" for c in ranked) or "none"))

        run = db.query(RenkoRun).filter(RenkoRun.id == run_id).first()
        run.candidates, run.max_stocks, run.status = json.dumps(ranked), max_n, "selected"
        _append(db, run_id, lines)
        db.commit()
    finally:
        db.close()
    if ranked:
        await ensure_ws_running(ae._ws_creds, [str(c["security_id"]) for c in ranked])


# ── Step 2: 9:16 signal + limit orders ────────────────────────────────────────

def _freeze_settings(run_id: str) -> bool:
    """Copy today's settings onto the run. False = the strategy was switched off before 9:16."""
    db = SessionLocal()
    try:
        cfg = get_config(db)
        run = db.query(RenkoRun).filter(RenkoRun.id == run_id).first()
        if not cfg.enabled:
            return False
        run.brick_pct, run.sl_pct, run.target_r = cfg.brick_pct, cfg.sl_pct, cfg.target_r
        run.trail_sl_steps, run.risk_per_trade = cfg.trail_sl_steps, cfg.risk_per_trade
        run.status = "running"
        _append(db, run_id, [
            f"Settings: brick {float(cfg.brick_pct) * 100:g}% | SL {float(cfg.sl_pct) * 100:g}% | "
            f"target 1:{float(cfg.target_r):g} | risk ₹{float(cfg.risk_per_trade):.0f} | trail {cfg.trail_sl_steps}"])
        db.commit()
        return True
    finally:
        db.close()


def _place_one(run_id: str, rank: int, c: dict, candle: Optional[dict]) -> bool:
    """Create the paper limit order for one candidate. True if it counts towards max stocks."""
    sid = str(c["security_id"])
    db = SessionLocal()
    try:
        run = db.query(RenkoRun).filter(RenkoRun.id == run_id).first()
        old = db.query(RenkoTrade).filter(RenkoTrade.run_id == run_id, RenkoTrade.security_id == sid).first()
        if old:
            return old.status != "cancelled"
        t = RenkoTrade(run_id=run_id, symbol=c["symbol"], security_id=sid, rank=rank,
                       gap_pct=c["gap_pct"], prev_close=c["prev_close"], open_price=c["open_price"])
        db.add(t)

        def skip(reason: str, why: str) -> bool:
            t.status, t.exit_reason = "cancelled", reason
            _append(db, run_id, [f"SKIP {t.symbol}: {why}"])
            db.commit()
            return False

        if not candle:
            return skip("NO_CANDLE", "no 9:15 candle")
        sig = renko_signal(float(c["prev_close"]), float(c["open_price"]), float(candle["close"]),
                           float(run.brick_pct))
        t.candle_close  = candle["close"]
        t.brick_size    = sig["brick_size"]
        t.gap_bricks    = sig["gap_bricks"]
        t.candle_bricks = sig["candle_bricks"]
        if not sig["direction"]:
            return skip("NO_BRICK", f"no full brick (size ₹{sig['brick_size']:.2f})")

        side = sig["direction"]
        # snapped so the order is never worse than the brick level
        limit = ae.snap_to_tick(sig["level"], ae._tick_for(sid, sig["level"]), "down" if side == "BUY" else "up")
        sl_pct, move = float(run.sl_pct), float(run.target_r) * float(run.sl_pct)
        uc, lc = c.get("upper_circuit") or 0, c.get("lower_circuit") or 0
        if side == "BUY" and uc and limit * (1 + move) > uc:
            return skip("CIRCUIT_ROOM", f"target above upper circuit ₹{uc}")
        if side == "SELL" and lc and limit * (1 - move) < lc:
            return skip("CIRCUIT_ROOM", f"target below lower circuit ₹{lc}")

        rps = limit * sl_pct
        t.entry_direction, t.limit_price, t.status = side, limit, "pending"
        t.quantity = max(1, int(float(run.risk_per_trade) / rps)) if rps > 0 else 1
        _append(db, run_id, [
            f"ORDER {side} {t.symbol} LIMIT ₹{limit:.2f} qty={t.quantity} | prev ₹{float(c['prev_close']):.2f} → "
            f"open ₹{float(c['open_price']):.2f} → 9:15 close ₹{float(candle['close']):.2f} | "
            f"brick ₹{sig['brick_size']:.2f} | gap {sig['gap_bricks']:+d}, candle {sig['candle_bricks']:+d}"])
        db.commit()
        return True
    finally:
        db.close()


async def _place_orders(run_id: str):
    """Candles are fetched in parallel; orders are decided in rank order until max stocks."""
    db = SessionLocal()
    try:
        run = db.query(RenkoRun).filter(RenkoRun.id == run_id).first()
        candidates, max_n = json.loads(run.candidates or "[]"), int(run.max_stocks or 5)
    finally:
        db.close()
    if not candidates:
        return
    jwt, api_key, client_id = await ae._fresh_master_token()
    tasks = [asyncio.create_task(angel_fetch_first_candle(jwt, api_key, client_id, str(c["security_id"])))
             for c in candidates]
    placed = 0
    try:
        for rank, (c, task) in enumerate(zip(candidates, tasks), 1):
            if placed >= max_n:
                break
            try:
                candle = await task
            except Exception as e:
                candle = None
                _log(run_id, f"{c['symbol']}: candle error {type(e).__name__}: {e}")
            placed += await asyncio.to_thread(_place_one, run_id, rank, c, candle)
        _log(run_id, f"{placed} limit order(s) placed (paper)")
    finally:
        for task in tasks:
            task.cancel()


# ── Step 3: monitor ───────────────────────────────────────────────────────────

def _strategy_of(run: RenkoRun):
    return SimpleNamespace(sl_pct=float(run.sl_pct or 0), target_r=float(run.target_r or 0),
                           trail=ae.parse_trail_steps(run.trail_sl_steps))


def _close(t: RenkoTrade, price: float, reason: str, lines: list) -> float:
    pnl = ae._calc_pnl(t, price)
    t.status, t.exit_price, t.exit_reason, t.pnl = "exited", price, reason, pnl
    t.exit_time = datetime.now(timezone.utc)
    lines.append(f"EXIT {t.symbol} [{reason}] @ ₹{price:.2f} | entry ₹{float(t.entry_price):.2f} | P&L ₹{pnl:+.2f}")
    return pnl


def _tick(run_id: str, ltp_map: dict, eod: bool = False) -> set:
    """One pass over open orders / positions. Returns the security ids still open."""
    db = SessionLocal()
    try:
        run = db.query(RenkoRun).filter(RenkoRun.id == run_id).first()
        strat = _strategy_of(run)
        trades = db.query(RenkoTrade).filter(
            RenkoTrade.run_id == run_id, RenkoTrade.status.in_(("pending", "entered"))).all()
        lines, pnl, still = [], 0.0, set()
        for t in trades:
            ltp = ltp_map.get(str(t.security_id))
            if eod:
                if t.status == "entered":
                    pnl += _close(t, ltp or float(t.entry_price), "EOD", lines)
                else:
                    t.status, t.exit_reason = "cancelled", "NOT_FILLED"
                    lines.append(f"EOD: {t.symbol} limit ₹{float(t.limit_price):.2f} never filled — cancelled")
                continue
            still.add(str(t.security_id))
            if not ltp:
                continue
            if t.status == "pending":
                limit = float(t.limit_price)
                first = t.id not in _first_tick_done
                _first_tick_done.add(t.id)
                if (t.entry_direction == "BUY" and ltp <= limit) or (t.entry_direction == "SELL" and ltp >= limit):
                    # marketable when it reaches the market → fills at LTP; resting order → at its limit
                    fill = ltp if first else limit
                    t.status, t.entry_price, t.peak_price = "entered", fill, fill
                    t.entry_time = datetime.now(timezone.utc)
                    lines.append(f"FILLED {t.entry_direction} {t.symbol} @ ₹{fill:.2f} (limit ₹{limit:.2f})")
                continue
            peak = ae._favourable_peak(t, ltp)
            if t.peak_price is None or float(t.peak_price) != peak:
                t.peak_price = peak
            hit, reason = ae._check_exit(t, ltp, strat, strat.trail)
            if hit:
                pnl += _close(t, ae._target_price(t, strat) if reason == "TARGET" else ltp, reason, lines)
                still.discard(str(t.security_id))
        if pnl:
            db.execute(update(RenkoRun).where(RenkoRun.id == run_id).values(
                total_pnl=func.coalesce(RenkoRun.total_pnl, 0) + pnl))
        _append(db, run_id, lines)
        db.commit()
        for l in lines:
            print(f"[renko] {l}")
        return still
    finally:
        db.close()


def _open_sids(run_id: str) -> list:
    db = SessionLocal()
    try:
        rows = db.query(RenkoTrade.security_id).filter(
            RenkoTrade.run_id == run_id, RenkoTrade.status.in_(("pending", "entered"))).all()
        return sorted({str(r[0]) for r in rows})
    finally:
        db.close()


async def _prices(sids: list, max_age: int = 5) -> dict:
    """WebSocket cache first; a spaced-out REST call only for what is missing."""
    global _last_rest_ts
    ltp = get_live_prices(sids, max_age=max_age) if is_ws_connected() else {}
    missing = [s for s in sids if s not in ltp]
    if missing and time.monotonic() - _last_rest_ts >= REST_GAP:
        _last_rest_ts = time.monotonic()
        try:
            jwt, api_key, client_id = await ae._fresh_master_token()
            rest = await asyncio.wait_for(angel_fetch_ltp(jwt, api_key, client_id, missing), 8)
            for k, v in (rest or {}).items():
                ltp.setdefault(str(k), v)
        except Exception as e:
            print(f"[renko] REST LTP failed: {type(e).__name__}: {e}")
    return ltp


async def _monitor(run_id: str, placing: Optional[asyncio.Task]):
    sids = _open_sids(run_id)
    if sids:
        await ensure_ws_running(ae._ws_creds, sids)
    while _now() < _at(EOD_AT):
        try:
            sids = await asyncio.to_thread(_open_sids, run_id)
            still_placing = placing is not None and not placing.done()
            if not sids and not still_placing:
                break
            if sids:
                await asyncio.to_thread(_tick, run_id, await _prices(sids))
        except asyncio.CancelledError:
            raise
        except Exception as e:
            print(f"[renko] tick error: {type(e).__name__}: {e}\n{traceback.format_exc()}")
            await asyncio.sleep(2)
        await asyncio.sleep(0.5 if is_ws_connected() else 1.0)

    if placing is not None:
        await placing
    sids = _open_sids(run_id)
    if sids:                                                    # 3:20 square-off
        global _last_rest_ts
        _last_rest_ts = 0.0
        _tick(run_id, await _prices(sids, max_age=15), eod=True)
    db = SessionLocal()
    try:
        total = db.query(RenkoRun.total_pnl).filter(RenkoRun.id == run_id).scalar()
    finally:
        db.close()
    _log(run_id, f"RUN COMPLETE | total P&L ₹{float(total or 0):+.2f}")
    _set_status(run_id, "done")


# ── Scheduler ─────────────────────────────────────────────────────────────────

def _today_run() -> tuple:
    """(run_id, status) for today, creating the run if it is time to start one."""
    db = SessionLocal()
    try:
        run = db.query(RenkoRun).filter(RenkoRun.run_date == date.today()).first()
        if not run:
            if not get_config(db).enabled or _now() >= _at(LAST_PLACE_AT):
                return None, None
            run = RenkoRun(run_date=date.today(), status="selecting", log="")
            db.add(run)
            db.commit()
        return run.id, run.status
    finally:
        db.close()


async def run_today():
    """Advance today's run from wherever it is (safe to call again after a restart)."""
    run_id, status = await asyncio.to_thread(_today_run)
    if not run_id or status in ("done", "skipped"):
        return
    if status in ("selecting", "selected") and _now() >= _at(LAST_PLACE_AT):
        _log(run_id, "Started too late for the opening orders — no trades today")
        _set_status(run_id, "skipped")
        return
    if status == "selecting":
        await _select(run_id)
        status = "selected"
    if status == "selected":
        wait = (_at(SIGNAL_AT) - _now()).total_seconds()
        if wait > 0:
            await asyncio.sleep(wait)
        if not _freeze_settings(run_id):
            _log(run_id, "Strategy switched off before 9:16 — no trades today")
            _set_status(run_id, "skipped")
            return
    placing = asyncio.create_task(_place_orders(run_id)) if _now() < _at(LAST_PLACE_AT) else None
    await _monitor(run_id, placing)


async def renko_scheduler():
    """Started with the other engine tasks. Also resumes today's run after a restart."""
    await asyncio.sleep(10)
    while True:
        try:
            now = _now()
            if now.weekday() < 5 and now >= _at(SELECT_AT):
                await run_today()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            print(f"[renko] run error (will retry): {type(e).__name__}: {e}\n{traceback.format_exc()}")
        await asyncio.sleep(15)
