"""
LIVE route: real orders on Dhan (https://dhanhq.co/docs/v2/).

Every call goes through the client's static-IP proxy (SEBI / Dhan requirement for
order placement). Each order runs in its own background task, so a slow or failing
Dhan call can never delay the shared monitor loop or any other client.

Safety rules kept from the engine:
  • correlationId per stock + leg — after a network error the order is looked up
    before any retry, so it is never placed twice
  • expired token → one TOTP refresh, then retry
  • an EXIT is sent only if the ENTRY really went through at the broker, and never
    for more than the broker's net position (no accidental fresh short / long)
  • a failed ENTRY cancels that client's trade; a failed EXIT is flagged loudly

Entry orders are placed AHEAD of the trigger (arm): the moment the 9:16 first-candle levels
are saved, each live stock gets a STOP_LOSS (SL-Limit, limit 1 tick beyond) order resting at Dhan on its trigger —
BUY at buy_trigger and/or SELL at sell_trigger (one side only with gap-direction bias). The
exchange fills it the instant price reaches the level, so no entry is lost or chased.
  • when the engine sees the trigger crossed, the ENTRY intent picks up that resting order's
    fill (no new order) and cancels the opposite side (one-cancels-other)
  • a side whose price is already past the trigger at 9:16, or whose order Dhan refuses,
    is not armed — that side falls back to the MARKET order on trigger cross, as before
  • stocks that never trigger (EOD) or get cancelled have their resting orders cancelled;
    if one filled in the meantime it is squared off at market straight away
  • order calls per client are spaced ≥120 ms apart (Dhan: 10 orders / second)
"""

import asyncio, time, traceback
from types import SimpleNamespace
from datetime import date, datetime, timezone
from typing import Optional
from sqlalchemy import update, func, case

from app.core.database import EngineSessionLocal as SessionLocal
from app.core.encryption import decrypt
from app.models.trading import ClientProfile, AlgoRun, AlgoStock, AlgoStrategy, DailyPnl
from app.services.dhan_trade import (
    place_order, cancel_order, modify_order, get_order_by_id, get_positions, find_order_by_correlation, normalize_order,
    get_order_book, _map_status,
)
from app.services.token_manager import (
    token_is_valid, get_stored_token, refresh_token, _get_proxy_kwargs,
)
from app.services.execution import OrderIntent, BROKER_EXITS, BROKER_ENTRIES
from app.services import algo_engine as engine     # shared run-log helpers (resolved at call time)


def preflight_problems(profile: ClientProfile) -> list[str]:
    """Why live orders for this client might fail — written to the client's log at run start."""
    problems = []
    if not profile.dhan_cred:
        problems.append("no Dhan credentials saved")
    elif not token_is_valid(profile):
        problems.append("Dhan access token is expired — will be refreshed (TOTP) when the first order is sent")
    px = profile.proxy_setting
    if not px or not px.is_active:
        problems.append("no static-IP proxy configured — Dhan will reject orders that don't come from the registered IP")
    return problems

_live_tasks: set = set()
_entry_tasks: dict[str, asyncio.Task] = {}
_arm_tasks:   dict[str, asyncio.Task] = {}
LIVE_ORDER_TIMEOUT   = 12.0
LIVE_ORDER_ATTEMPTS  = 3
ARM_ORDER_TYPE       = "STOP_LOSS"          # stop order type at Dhan: SL-Limit (Dhan accepts it; SL-M is refused)
STOP_LIMIT_TICKS     = 1                    # SL-Limit price = trigger ± 1 tick (NSE price-band tick)
SL_EXIT_FILL_WAIT    = 3                    # polls (~1.25 s) for the protective stop before the market fallback
ARMED_FILL_WAIT      = 12                   # polls (~0.5 s each) for a triggered resting order to show TRADED
ORDER_SPACING        = 0.12                 # seconds between order calls per client (Dhan: 10/s)

ENTRY_CONFIRM_POLLS  = 16                   # extra polls (~0.5 s) for a MARKET entry Dhan has not reported TRADED
OCO_CANCEL_RETRIES   = 3                    # extra cancel attempts for the opposite entry leg (one-cancels-other)
SWEEP_CANCEL_ROUNDS  = 3                    # order sweep: re-read the order book + cancel up to N times
SWEEP_SETTLE_SECS    = 30                   # mid-day sweep: leave a stock alone this long after it closed
SWEEP_SQUARE_OFF     = True                 # final sweep: square off an intraday position the algo no longer tracks

OCO_POLL_SECS        = 1.5                  # how often the OCO watcher reads the order book per open position
TARGET_FILL_WAIT     = 6                    # polls (~0.5 s) for the resting target to show TRADED on a TARGET exit

_sl_sent:    dict[str, float] = {}   # stock_id → last protective-SL trigger sent (dedupes SL_UPDATE)
_tgt_oid:    dict[str, str]   = {}   # stock_id → resting target LIMIT order id at Dhan
_tgt_none:   set              = set()  # stock_ids whose target order was never placed (skip the lookup)
_oco_tasks:  dict[str, asyncio.Task] = {}
_oco_seen:   set              = set()  # stock_ids that already had a watcher in this process
_stock_locks: dict[str, asyncio.Lock] = {}


def _stock_lock(stock_id: str) -> asyncio.Lock:
    """Serialises the engine's EXIT and the OCO watcher for one stock (never both act at once)."""
    return _stock_locks.setdefault(stock_id, asyncio.Lock())
_rate_last:  dict[str, float] = {}
_rate_locks: dict[str, asyncio.Lock] = {}


async def _throttle(profile_id: str):
    lock = _rate_locks.setdefault(profile_id, asyncio.Lock())
    async with lock:
        wait = _rate_last.get(profile_id, 0.0) + ORDER_SPACING - time.monotonic()
        if wait > 0:
            await asyncio.sleep(wait)
        _rate_last[profile_id] = time.monotonic()


def _corr_id(stock_id: str, kind: str, side: str = "") -> str:
    """≤24 chars, unique per stock+leg — lets us find the order again after a network error."""
    base = stock_id.replace("-", "")
    if kind == "ARM":
        return base[:22] + "A" + (side[:1] or "X")
    if kind == "STOP":
        return base[:22] + "PS"
    if kind == "TGT":
        return base[:22] + "PT"
    return base[:23] + ("E" if kind == "ENTRY" else "X")


def submit(it: OrderIntent):
    """Fire-and-forget: the order runs in its own task (an entry always completes before its exit;
    an entry / cancel always waits for that stock's arming to finish)."""
    if it.kind == "SL_UPDATE":
        # self-heal: an open live position must always have its OCO watcher (e.g. after a restart)
        if it.stock_id not in _oco_seen and it.stock_id not in _entry_tasks:
            _start_oco(it.stock_id, it.run_id, it.profile_id, it.symbol, it.security_id, it.side, it.qty)
        last = _sl_sent.get(it.stock_id)
        if not it.stop_price or (last is not None and abs(last - it.stop_price) < 0.005):
            return                                   # unchanged — sent every tick, acted on only when it moves
        _sl_sent[it.stock_id] = it.stop_price
    if it.kind in ("EXIT", "SL_UPDATE"):
        prior = _entry_tasks.get(it.stock_id)
    else:
        prior = _arm_tasks.get(it.stock_id)
    task = asyncio.create_task(_run_live_intent(it, prior))
    _live_tasks.add(task)
    task.add_done_callback(_live_tasks.discard)
    if it.kind == "ENTRY":
        _entry_tasks[it.stock_id] = task
        task.add_done_callback(lambda _t, sid=it.stock_id: _entry_tasks.pop(sid, None))


def in_flight() -> int:
    return len([t for t in _live_tasks if not t.done()])


async def wait_pending(timeout: float = 45.0):
    pending = [t for t in list(_live_tasks) if not t.done()]
    if pending:
        print(f"[live] waiting for {len(pending)} live order task(s)…")
        await asyncio.wait(pending, timeout=timeout)


def _load_live_ctx(profile_id: str, stock_id: str) -> dict:
    """Credentials + proxy for one client (worker thread, own session)."""
    db = SessionLocal()
    try:
        profile = db.query(ClientProfile).filter(ClientProfile.id == profile_id).first()
        cred = profile.dhan_cred if profile else None
        stock = db.query(AlgoStock).filter(AlgoStock.id == stock_id).first()
        out = {"live_status": stock.live_status if stock else None,
               "entry_price": float(stock.entry_price or 0) if stock else 0.0,
               "buy_oid":  (stock.buy_order_id  or "") if stock else "",
               "sell_oid": (stock.sell_order_id or "") if stock else ""}
        if not profile or not cred:
            out["error"] = "no Dhan credentials saved for this client"
            return out
        try:
            out["client_id"] = decrypt(cred.dhan_client_id)
        except Exception:
            out["error"] = "could not decrypt Dhan client id"
            return out
        out["token"]    = get_stored_token(profile)          # DECRYPTED access token
        out["token_ok"] = bool(out["token"]) and token_is_valid(profile)
        out["proxy"]    = _get_proxy_kwargs(profile)          # static-IP proxy (SEBI) — must be used for orders
        return out
    except Exception as e:
        return {"error": f"credential load failed: {type(e).__name__}: {e}"}
    finally:
        db.close()


async def _refresh_live_token(profile_id: str, failed_token: Optional[str]) -> Optional[str]:
    """Generate a fresh Dhan token (TOTP). Reuses one a parallel task already refreshed."""
    db = SessionLocal()
    try:
        profile = db.query(ClientProfile).filter(ClientProfile.id == profile_id).first()
        cred = profile.dhan_cred if profile else None
        if not cred:
            return None
        current = get_stored_token(profile)
        if current and failed_token and current != failed_token:
            return current                                    # someone else already refreshed
        client_id = decrypt(cred.dhan_client_id)
        pin       = decrypt(cred.pin)
        totp      = decrypt(cred.totp_secret)
        return await refresh_token(profile, client_id, pin, totp, db,
                                   reason="forced", **_get_proxy_kwargs(profile))
    except Exception as e:
        print(f"[live] token refresh failed for {profile_id}: {type(e).__name__}: {e}")
        return None
    finally:
        db.close()


def _retryable(res: dict) -> bool:
    msg = str(res.get("message", ""))
    return any(k in msg for k in ("Dhan 5", "Dhan 429", "DH-904", "DH-908", "DH-909", "network", "timeout"))


async def _place_with_recovery(it: OrderIntent, ctx: dict, token: str, qty: int,
                               order_type: str = "MARKET", trigger: float = 0.0,
                               corr: Optional[str] = None, price: float = 0.0) -> dict:
    """
    POST the order (MARKET, or a resting STOP_LOSS stop order). Handles: expired token (refresh once + retry), network errors /
    timeouts (look the order up by correlationId BEFORE retrying so it is never placed twice),
    and transient 5xx / rate limits (short retry). Returns {success, order_id, message}.
    """
    corr  = corr or _corr_id(it.stock_id, it.kind)
    proxy = ctx.get("proxy") or {}
    refreshed = False
    last = {"success": False, "message": "not attempted"}

    for attempt in range(1, LIVE_ORDER_ATTEMPTS + 1):
        await _throttle(it.profile_id)
        _payload_log = {
            "dhanClientId": ctx["client_id"],
            "transactionType": it.side,
            "exchangeSegment": "NSE_EQ",
            "productType": "INTRADAY",
            "orderType": order_type,
            "securityId": str(it.security_id),
            "symbol": it.symbol,
            "quantity": int(qty),
            "price": float(price or 0),
            "triggerPrice": float(trigger or 0),
            "correlationId": corr,
        }
        print(f"[live] ORDER payload attempt={attempt} {_payload_log}")
        try:
            res = await asyncio.wait_for(
                place_order(
                    access_token=token,
                    dhan_client_id=ctx["client_id"],
                    transaction_type=it.side,
                    exchange_segment="NSE_EQ",
                    product_type="INTRADAY",
                    order_type=order_type,
                    security_id=str(it.security_id),
                    quantity=int(qty),
                    price=float(price or 0),
                    trigger_price=float(trigger or 0),
                    correlation_id=corr,
                    **proxy,
                ),
                timeout=LIVE_ORDER_TIMEOUT,
            )
        except Exception as e:
            # Ambiguous: Dhan may have received it. Check before sending again.
            try:
                found = await asyncio.wait_for(find_order_by_correlation(token, corr, **proxy), 8)
            except Exception:
                found = None
            if found:
                return {"success": True, "order_id": found.get("orderId"), "message": "recovered via correlationId"}
            last = {"success": False, "message": f"network error ({type(e).__name__}: {e})"}
            await asyncio.sleep(0.4)
            continue

        if res.get("success"):
            oid = res.get("order_id") or (res.get("data") or {}).get("orderId")
            return {"success": True, "order_id": oid, "message": "", "token": token}

        if res.get("token_expired") and not refreshed:
            refreshed = True
            new = await _refresh_live_token(it.profile_id, token)
            if new:
                token = new
                continue
            return {"success": False, "message": "Dhan token expired and automatic refresh failed"}

        last = {"success": False, "message": res.get("message") or str(res)}
        if _retryable(last) and attempt < LIVE_ORDER_ATTEMPTS:
            await asyncio.sleep(0.5 * attempt)
            continue
        break

    return last


async def _poll_fill(token: str, proxy: dict, order_id: str, rounds: int = 8) -> dict:
    """Short poll of the order status → actual average fill price (≈ a few seconds max)."""
    last: dict = {}
    for i in range(rounds):
        await asyncio.sleep(0.25 if i == 0 else 0.5)
        try:
            res = await asyncio.wait_for(get_order_by_id(token, order_id, **proxy), 6)
        except Exception:
            continue
        if not res.get("success"):
            continue
        d = res.get("data")
        if isinstance(d, list):
            d = d[0] if d else {}
        if not isinstance(d, dict) or not d:
            continue
        last = normalize_order(d)
        if last["status"] in ("EXECUTED", "REJECTED", "CANCELLED"):
            break
    return {
        "status": last.get("status", "UNKNOWN"),
        "avg":    float(last.get("executed_price") or 0),
        "filled": int(last.get("filled_qty") or 0),
        "reason": last.get("rejection_reason"),
    }


async def _broker_position_qty(token: str, proxy: dict, security_id: str, timeout: float = 8.0) -> Optional[int]:
    """Signed net quantity the broker holds for this security today (None = could not tell)."""
    try:
        res = await asyncio.wait_for(get_positions(token, **proxy), timeout)
    except Exception:
        return None
    if not res.get("success"):
        return None
    data = res.get("data")
    if not isinstance(data, list):
        return None
    for p in data:
        if str(p.get("securityId")) == str(security_id) and str(p.get("productType", "INTRADAY")) in ("INTRADAY", "MIS"):
            try:
                return int(p.get("netQty") or 0)
            except Exception:
                return None
    return 0


def _live_note(it: OrderIntent, msg: str):
    engine._log_runs_sync([it.run_id], msg)


def _rebook_at_fills(db, stock: AlgoStock):
    """A live trade is booked by the algo at the signal LTP. Once Dhan's real fills are known,
    restate entry / exit / P&L at those fills and move the run + daily totals by the difference,
    so the WOI Algo pages show exactly what the Dhan account made. (caller commits)"""
    if not (stock.entry_direction and stock.live_exit_price):
        return
    entry = float(stock.live_entry_price or stock.entry_price or 0)
    exitp = float(stock.live_exit_price)
    q     = int(stock.quantity or 0)
    if entry <= 0 or q <= 0:
        return
    new   = round((exitp - entry) * q if stock.entry_direction == "BUY" else (entry - exitp) * q, 2)
    old   = float(stock.pnl or 0)
    delta = round(new - old, 2)
    stock.entry_price = entry
    stock.exit_price  = exitp
    stock.pnl         = new
    if abs(delta) < 0.01:
        return
    db.execute(update(AlgoRun).where(AlgoRun.id == stock.run_id).values(
        total_pnl=func.coalesce(AlgoRun.total_pnl, 0) + delta))
    db.execute(update(DailyPnl).where(DailyPnl.client_profile_id == stock.client_profile_id,
                                      DailyPnl.date == date.today()).values(
        closed_pnl=func.coalesce(DailyPnl.closed_pnl, 0) + delta,
        total_pnl=func.coalesce(DailyPnl.total_pnl, 0) + delta))
    engine._append_run_log(db, stock.run_id, [
        f"[{engine._stamp()}] LIVE {stock.symbol}: booked at Dhan fills — entry ₹{entry:.2f} → exit ₹{exitp:.2f} "
        f"| P&L ₹{new:+.2f} (algo signal prices gave ₹{old:+.2f})"])


def _store_entry_fill_sync(stock_id: str, avg: float):
    db = SessionLocal()
    try:
        s = db.query(AlgoStock).filter(AlgoStock.id == stock_id).first()
        if not s or s.live_entry_price:
            return
        s.live_entry_price = avg
        engine._append_run_log(db, s.run_id, [f"[{engine._stamp()}] LIVE {s.symbol}: entry fill confirmed ₹{avg:.2f}"])
        if s.status == "exited" and s.live_exit_price:
            _rebook_at_fills(db, s)
        db.commit()
    except Exception as e:
        print(f"[live] store entry fill failed: {type(e).__name__}: {e}")
        db.rollback()
    finally:
        db.close()


def _entry_fill_known_sync(stock_id: str) -> bool:
    db = SessionLocal()
    try:
        s = db.query(AlgoStock.live_entry_price).filter(AlgoStock.id == stock_id).first()
        return bool(s and s[0])
    finally:
        db.close()


def _entry_fill_sync(stock_id: str) -> float:
    db = SessionLocal()
    try:
        s = db.query(AlgoStock.live_entry_price).filter(AlgoStock.id == stock_id).first()
        return float(s[0]) if s and s[0] else 0.0
    finally:
        db.close()


def _rebase_entry_sync(stock_id: str, fill: float) -> Optional[tuple]:
    """The live entry filled at `fill` (may differ from the signal price by slippage). Make the fill the
    trade's entry, so SL / target / trailing / P&L are all measured from it and the planned R:R holds
    exactly. Returns (sl_price, target_price) from the fill, or None if the trade is no longer open."""
    db = SessionLocal()
    try:
        s = db.query(AlgoStock).filter(AlgoStock.id == stock_id).first()
        if not s or not s.entry_direction or fill <= 0:
            return None
        if not s.live_entry_price:
            s.live_entry_price = fill
        if s.status != "entered":
            db.commit()
            return None
        strat = db.query(AlgoStrategy).filter(AlgoStrategy.client_profile_id == s.client_profile_id).first()
        if not strat:
            db.commit()
            return None
        ns    = SimpleNamespace(sl_pct=strat.sl_pct, target_r=strat.target_r)
        trail = engine.parse_trail_steps(strat.trail_sl_steps)
        old   = float(s.entry_price or 0)
        s.entry_price = fill
        s.peak_price  = fill
        sl  = float(engine._trail_levels(s, fill, ns, trail)["sl_price"])
        tgt = float(engine._target_price(s, ns))
        slip = (fill - old) if s.entry_direction == "BUY" else (old - fill)   # + = worse than signal
        engine._append_run_log(db, s.run_id, [
            f"[{engine._stamp()}] LIVE {s.symbol}: entry set to Dhan fill ₹{fill:.2f} "
            f"(signal ₹{old:.2f}, slippage {slip:+.2f}) → SL ₹{sl:.2f} | target ₹{tgt:.2f} — R:R kept"])
        db.commit()
        return sl, tgt
    except Exception as e:
        print(f"[live] rebase entry failed: {type(e).__name__}: {e}")
        db.rollback()
        return None
    finally:
        db.close()


async def _move_target(it: OrderIntent, ctx: dict, token: str, proxy: dict, tgt: float):
    """Fill arrived after the exit legs were placed → move the resting target LIMIT to the fill-based level.
    (The protective stop follows by itself: the engine's SL_UPDATE now comes from the new entry.)"""
    oid = _tgt_oid.get(it.stock_id)
    if not oid:
        return
    st = await _order_state(token, proxy, oid)
    if st.get("status") != "PENDING" or abs(float(st.get("price") or 0) - tgt) < 0.005:
        return
    qty = int(st.get("remaining_qty") or st.get("quantity") or it.qty)
    await _throttle(it.profile_id)
    try:
        res = await asyncio.wait_for(modify_order(token, ctx["client_id"], oid, "LIMIT", qty, tgt, **proxy), 8)
    except Exception as e:
        res = {"success": False, "message": f"{type(e).__name__}: {e}"}
    await asyncio.to_thread(
        _live_note, it,
        f"LIVE {it.symbol}: target at Dhan moved to ₹{tgt:.2f} (from fill)" if res.get("success")
        else f"⚠ LIVE {it.symbol}: could not move target to ₹{tgt:.2f} ({res.get('message')}) — "
             f"the engine still exits at the fill-based target")


async def _ensure_entry_fill(it: OrderIntent, token: str, proxy: dict, entry_oid: str, ctx: Optional[dict] = None):
    """The entry poll can end while Dhan still says PENDING (no avg price) — fetch the fill now,
    then re-base SL / target on it."""
    if not entry_oid or await asyncio.to_thread(_entry_fill_known_sync, it.stock_id):
        return
    f = await _poll_fill(token, proxy, entry_oid, rounds=6)
    if f.get("avg"):
        await asyncio.to_thread(_store_entry_fill_sync, it.stock_id, float(f["avg"]))
        lv = await asyncio.to_thread(_rebase_entry_sync, it.stock_id, float(f["avg"]))
        if lv and ctx:
            await _move_target(it, ctx, token, proxy, lv[1])


def _live_record_success(it: OrderIntent, order_id: str, fill: dict, qty: int, how: str = "MKT"):
    """Persist order id / status / fill; log one clear line. (worker thread)"""
    db = SessionLocal()
    try:
        stock = db.query(AlgoStock).filter(AlgoStock.id == it.stock_id).first()
        if not stock:
            return
        avg = fill.get("avg") or 0.0
        slip = ""
        if avg > 0 and it.signal_price > 0:
            slip = f" | signal ₹{it.signal_price:.2f} → fill ₹{avg:.2f} (slip {avg - it.signal_price:+.2f})"
        st = fill.get("status", "UNKNOWN")
        if it.kind == "ENTRY":
            if it.side == "BUY":
                stock.buy_order_id = str(order_id)
            else:
                stock.sell_order_id = str(order_id)
            stock.live_status = "ENTRY_OK"
            if avg > 0:
                stock.live_entry_price = avg
        else:
            if it.side == "BUY":
                stock.buy_order_id = str(order_id)
            else:
                stock.sell_order_id = str(order_id)
            stock.live_status = "EXIT_OK"
            if avg > 0:
                stock.live_exit_price = avg
                if stock.status == "exited":
                    _rebook_at_fills(db, stock)       # algo booked it at the signal LTP — restate at Dhan fills
        engine._append_run_log(db, it.run_id, [
            f"[{engine._stamp()}] LIVE {it.kind} {it.side} {it.symbol} x{qty} @ {how} ✓ order_id={order_id} "
            f"status={st}{(' filled ' + str(fill.get('filled'))) if fill.get('filled') else ''}{slip}"
            f"{(' [' + it.reason + ']') if it.reason else ''}"
        ])
        db.commit()
        print(f"[live] {it.kind} {it.side} {it.symbol} x{qty} OK order_id={order_id} status={st} avg={avg}")
    except Exception as e:
        print(f"[live] record_success failed: {type(e).__name__}: {e}")
        db.rollback()
    finally:
        db.close()


def _live_record_failure(it: OrderIntent, msg: str):
    """
    ENTRY failed  → nothing was bought/sold at the broker: cancel this client's trade so the
                    algo does not track (or later try to "exit") a position that does not exist.
    EXIT failed   → the broker position may still be OPEN: flag it loudly.
    """
    db = SessionLocal()
    try:
        stock = db.query(AlgoStock).filter(AlgoStock.id == it.stock_id).first()
        if not stock:
            return
        if it.kind == "ENTRY":
            stock.live_status = "ENTRY_FAILED"
            if stock.status in ("entered", "exited"):
                was_exited = stock.status == "exited"
                pnl = float(stock.pnl or 0) if was_exited else 0.0
                stock.status      = "cancelled"
                stock.exit_reason = "ENTRY_FAILED"
                stock.pnl         = 0
                db.execute(update(AlgoRun).where(AlgoRun.id == it.run_id).values(
                    stocks_traded=case((AlgoRun.stocks_traded > 0, AlgoRun.stocks_traded - 1), else_=0),
                    total_pnl=func.coalesce(AlgoRun.total_pnl, 0) - pnl))
                if was_exited and pnl:       # exited within the same second: undo its (virtual) P&L
                    drow = db.query(DailyPnl).filter(
                        DailyPnl.client_profile_id == it.profile_id,
                        DailyPnl.date == date.today()).first()
                    if drow:
                        drow.closed_pnl  = float(drow.closed_pnl or 0) - pnl
                        drow.total_pnl   = float(drow.total_pnl or 0) - pnl
                        drow.trade_count = max(0, (drow.trade_count or 0) - 1)
            line = (f"[{engine._stamp()}] LIVE ENTRY FAILED {it.side} {it.symbol} x{it.qty}: {msg} "
                    f"— NO position opened at the broker; trade cancelled for this client")
        else:
            stock.live_status = "EXIT_FAILED"
            line = (f"[{engine._stamp()}] ⚠ LIVE EXIT FAILED {it.side} {it.symbol} x{it.qty} [{it.reason}]: {msg} "
                    f"— POSITION MAY STILL BE OPEN AT THE BROKER, CLOSE IT MANUALLY")
        engine._append_run_log(db, it.run_id, [line])
        db.commit()
        print(f"[live] {line}")
    except Exception as e:
        print(f"[live] record_failure failed: {type(e).__name__}: {e}")
        db.rollback()
    finally:
        db.close()


async def _execute_live_order(it: OrderIntent):
    ctx = await asyncio.to_thread(_load_live_ctx, it.profile_id, it.stock_id)

    # An exit only makes sense if the matching entry really went through at the broker.
    # (Positions that were opened as paper-only — e.g. before a client was switched to
    # live — must never send a real order: a SELL with no position opens a fresh SHORT.)
    if it.kind == "EXIT" and ctx.get("live_status") == "EXIT_OK":
        await asyncio.to_thread(_live_note, it, f"LIVE EXIT {it.symbol} [{it.reason}] — already closed at Dhan "
                                                f"by its resting SL / target order; nothing to send")
        return
    if it.kind == "EXIT" and ctx.get("live_status") not in ("ENTRY_OK", "ENTRY_PENDING"):
        await asyncio.to_thread(
            _live_note, it,
            f"LIVE EXIT {it.symbol} skipped — no live entry order for this trade "
            f"(live_status={ctx.get('live_status')}); nothing to close at the broker")
        return

    if it.kind == "CANCEL" and not (ctx.get("buy_oid") or ctx.get("sell_oid")):
        return                                             # nothing resting at the broker

    if it.kind == "SL_UPDATE" and (ctx.get("error") or ctx.get("live_status") != "ENTRY_OK"):
        return                                             # nothing to trail; never a failure
    if ctx.get("error"):
        if it.kind == "CANCEL":
            await asyncio.to_thread(_live_note, it, f"⚠ LIVE: could not cancel resting orders for {it.symbol}: "
                                                    f"{ctx['error']} — CANCEL THEM IN THE DHAN APP")
        else:
            await asyncio.to_thread(_live_record_failure, it, ctx["error"])
        return

    token = ctx.get("token")
    if not ctx.get("token_ok"):
        token = await _refresh_live_token(it.profile_id, token)
    if not token:
        if it.kind == "SL_UPDATE":
            return
        if it.kind == "CANCEL":
            await asyncio.to_thread(_live_note, it, f"⚠ LIVE: no valid Dhan token — could not cancel resting orders "
                                                    f"for {it.symbol}; CANCEL THEM IN THE DHAN APP")
        else:
            await asyncio.to_thread(_live_record_failure, it, "no valid Dhan access token (refresh failed — check PIN/TOTP)")
        return
    proxy = ctx.get("proxy") or {}

    if it.kind == "CANCEL":
        await _disarm(it, ctx, token, proxy)
        return

    if it.kind == "SL_UPDATE":
        await _trail_protective(it, ctx, token, proxy)
        return

    if it.kind == "EXIT":
        prot = ctx.get("buy_oid") if it.side == "BUY" else ctx.get("sell_oid")

        # Resting target LIMIT at Dhan. TARGET exit → its fill IS the exit; any other exit
        # (SL / EOD / recovery) → cancel it first so it can never open a fresh position later.
        tgt = await _target_order(it, token, proxy)
        if tgt:
            if it.reason == "TARGET":
                f = await _poll_fill(token, proxy, tgt, rounds=TARGET_FILL_WAIT)
                if f["status"] != "EXECUTED":
                    c = await _cancel_resting(it.profile_id, token, proxy, tgt)
                    f = {"status": "EXECUTED" if c["status"] == "EXECUTED" else "PARTIAL",
                         "avg": c["avg"], "filled": c["filled"]}
            else:
                c = await _cancel_resting(it.profile_id, token, proxy, tgt)
                f = {"status": "EXECUTED" if c["status"] == "EXECUTED" else "PARTIAL",
                     "avg": c["avg"], "filled": c["filled"]}
                if c["status"] == "CANCELLED" and not c["filled"]:
                    await asyncio.to_thread(_live_note, it, f"LIVE {it.symbol}: target order {tgt} cancelled ({it.reason})")
            _tgt_oid.pop(it.stock_id, None)
            if f["status"] == "EXECUTED" and (f.get("filled") or 0) >= it.qty:
                # the target order closed the whole position → drop the protective stop
                if prot:
                    await _cancel_other_leg(it, ctx, token, proxy, prot, "protective SL")
                    _sl_sent.pop(it.stock_id, None)
                await asyncio.to_thread(_live_record_success, it, tgt, f, f.get("filled") or it.qty,
                                        "target (LIMIT resting at Dhan)")
                return
            # not (fully) filled → carry on: SL handling / market close of whatever is still open

        # The protective stop at Dhan sits on the exit side. SL exit → its fill IS the exit;
        # any other exit (target / EOD / recovery) → cancel it first, then close at market.
        if prot:
            if it.reason == "SL":
                # Price is already beyond the SL. If the stop has not filled within ~1 s its limit was
                # jumped — cancel and close at market now instead of waiting (MAHABANK 21-Dec: ~20 s).
                f = await _poll_fill(token, proxy, prot, rounds=SL_EXIT_FILL_WAIT)
                if f["status"] == "EXECUTED":
                    _sl_sent.pop(it.stock_id, None)
                    await asyncio.to_thread(_live_record_success, it, prot, f, f.get("filled") or it.qty, "SL (at Dhan)")
                    return
            c = await _cancel_resting(it.profile_id, token, proxy, prot)
            _sl_sent.pop(it.stock_id, None)
            if c["status"] == "EXECUTED" or c["filled"]:
                await asyncio.to_thread(_live_record_success, it, prot,
                                        {"status": "EXECUTED", "avg": c["avg"], "filled": c["filled"]},
                                        c["filled"] or it.qty, "SL (at Dhan)")
                return
            # cancelled (or unknown) → the broker net-position check below decides what is left to close

    if it.kind == "ENTRY":
        mine  = ctx.get("buy_oid")  if it.side == "BUY" else ctx.get("sell_oid")
        other = ctx.get("sell_oid") if it.side == "BUY" else ctx.get("buy_oid")
        # one-cancels-other: drop the opposite resting order straight away
        other_task = asyncio.create_task(_cancel_resting(it.profile_id, token, proxy, other)) if other else None
        done = False
        if mine:
            done = await _take_resting_fill(it, token, proxy, mine)
        if other_task is not None:
            o = await other_task
            # The cancel can fail to land (Dhan busy / rate-limited at 9:16). Retry — once the protective
            # stop is placed it reuses this column and the opposite entry order id would be forgotten.
            for _ in range(OCO_CANCEL_RETRIES):
                if o.get("status") in ("CANCELLED", "EXECUTED", "REJECTED") or o.get("filled"):
                    break
                await asyncio.sleep(0.6)
                o = await _cancel_resting(it.profile_id, token, proxy, other)
            if o.get("status") not in ("CANCELLED", "EXECUTED", "REJECTED") and not o.get("filled"):
                await asyncio.to_thread(
                    _note_and_print, it,
                    f"⚠ LIVE {it.symbol}: opposite entry order {other} NOT confirmed cancelled "
                    f"(state {o.get('status')}) — the order sweep will retry")
            if o.get("status") == "CANCELLED" and not o.get("filled"):
                await asyncio.to_thread(_set_order_col, it.stock_id, "SELL" if it.side == "BUY" else "BUY", None)
            if o.get("filled"):
                # BOTH entry legs filled (price swung through both triggers). The broker is (about)
                # flat: there is no trade to protect. Never place exit legs on it — they would open a
                # fresh position (PATANJALI 21-Dec). Book the trade closed at the opposite fill and
                # square off whatever is left at Dhan.
                opp = "SELL" if it.side == "BUY" else "BUY"
                await _both_legs_filled(it, ctx, token, proxy, entered=done, opp_side=opp,
                                        opp_qty=int(o["filled"]), opp_avg=float(o["avg"] or 0))
                return
        if done:
            return

    qty = it.qty
    if it.kind == "EXIT":
        # Never close more than the broker really holds, and never open a fresh opposite
        # position: if the trade was already closed (manually in the Dhan app, broker auto
        # square-off, or never filled) skip the order. For SL / target the lookup is capped at
        # 2.5s so it cannot meaningfully delay the exit; at EOD we can afford to wait longer.
        net = await _broker_position_qty(token, ctx.get("proxy") or {}, it.security_id,
                                         timeout=8.0 if it.reason == "EOD" else 2.5)
        if net is not None:
            want_close = (net > 0 and it.side == "SELL") or (net < 0 and it.side == "BUY")
            if net == 0 or not want_close:
                await asyncio.to_thread(
                    _live_note, it,
                    f"LIVE EXIT {it.symbol} skipped — broker net qty is {net} (already flat / closed manually)")
                db = SessionLocal()
                try:
                    s = db.query(AlgoStock).filter(AlgoStock.id == it.stock_id).first()
                    if s:
                        s.live_status = "EXIT_OK"
                        db.commit()
                finally:
                    db.close()
                return
            qty = min(abs(net), it.qty)

    res = await _place_with_recovery(it, ctx, token, qty)
    if not res.get("success"):
        await asyncio.to_thread(_live_record_failure, it, res.get("message") or "order rejected")
        return

    order_id = res.get("order_id")
    fill = await _poll_fill(token, ctx.get("proxy") or {}, order_id) if order_id else {"status": "UNKNOWN", "avg": 0.0}

    if it.kind == "ENTRY" and order_id and fill.get("status") not in ("EXECUTED", "REJECTED", "CANCELLED"):
        # Not filled yet (TRANSIT / PENDING / no answer). Booking it now would place exit legs for a
        # position that may never exist — and a filled target / SL leg then OPENS a fresh position.
        fill = await _confirm_entry_fill(it, token, ctx.get("proxy") or {}, order_id)
        if fill is None:
            return                                            # unresolved — flagged loudly, nothing booked

    if fill.get("status") in ("REJECTED", "CANCELLED"):        # accepted by Dhan, refused by the exchange / RMS
        await asyncio.to_thread(
            _live_record_failure, it,
            f"order {order_id} {fill['status']}: {fill.get('reason') or 'no reason given'}")
        return

    await asyncio.to_thread(_live_record_success, it, order_id, fill, qty)


# ── Stop orders at Dhan ───────────────────────────────────────────────────────

def _mark_broker_closed_sync(stock_id: str, avg: float, note: str):
    db = SessionLocal()
    try:
        st = db.query(AlgoStock).filter(AlgoStock.id == stock_id).first()
        if st:
            st.live_status = "EXIT_OK"
            if avg > 0:
                st.live_exit_price = avg
            engine._append_run_log(db, st.run_id, [f"[{engine._stamp()}] {note}"])
            db.commit()
    except Exception as e:
        print(f"[live] mark closed failed: {type(e).__name__}: {e}")
        db.rollback()
    finally:
        db.close()


async def _square_net(it: OrderIntent, ctx: dict, token: str, proxy: dict, why: str) -> str:
    """Close whatever intraday position Dhan holds on this security, at market."""
    await asyncio.sleep(1.0)                                    # positions lag fills a moment
    net = await _broker_position_qty(token, proxy, it.security_id, timeout=5.0)
    if net is None:
        return "position could not be read — CHECK THE DHAN APP"
    if net == 0:
        return "Dhan position flat"
    back = "SELL" if net > 0 else "BUY"
    flat = OrderIntent(**{**it.__dict__, "kind": "EXIT", "side": back, "qty": abs(net), "reason": why})
    corr = it.stock_id.replace("-", "")[:22] + "BF"
    r = await _place_with_recovery(flat, ctx, token, abs(net), corr=corr)
    return (f"leftover net {net:+d} squared off {back} at market (order {r.get('order_id')})" if r.get("success")
            else f"⚠ SQUARE-OFF of net {net:+d} FAILED: {r.get('message')} — CLOSE IT IN THE DHAN APP")


async def _both_legs_filled(it: OrderIntent, ctx: dict, token: str, proxy: dict, entered: bool,
                            opp_side: str, opp_qty: int, opp_avg: float):
    msg = await _square_net(it, ctx, token, proxy, "BOTH_FILLED")
    head = (f"⚠ LIVE {it.symbol}: BOTH entry orders filled at Dhan (price swung through both triggers) — "
            f"opposite {opp_side} x{opp_qty} @ ₹{opp_avg:.2f}; {msg}")
    if entered:
        # our side is booked as entered → close the trade at the opposite fill (that is what happened)
        BROKER_EXITS[it.stock_id] = ("BOTH_FILLED", opp_avg)
        await asyncio.to_thread(_mark_broker_closed_sync, it.stock_id, opp_avg,
                                head + " — trade closed, no target / SL placed")
    else:
        await asyncio.to_thread(_live_record_failure, it, head + " — trade skipped")


# ── Armed watcher: a resting entry can fill on a spike the engine's LTP never shows ──────────
_armed_watchers: dict[str, asyncio.Task] = {}
ARMED_POLL_SECS = 1.5


def _armed_stocks_sync(profile_id: str) -> list:
    db = SessionLocal()
    try:
        rows = (db.query(AlgoStock).join(AlgoRun, AlgoRun.id == AlgoStock.run_id)
                .filter(AlgoRun.run_date == date.today(), AlgoStock.client_profile_id == profile_id,
                        AlgoStock.status == "watching", AlgoStock.live_status == "ARMED").all())
        return [{"id": r.id, "symbol": r.symbol, "run_id": r.run_id,
                 "legs": [(side, str(oid)) for side, oid in (("BUY", r.buy_order_id), ("SELL", r.sell_order_id)) if oid]}
                for r in rows]
    finally:
        db.close()


def _ensure_armed_watch(profile_id: str, any_stock_id: str):
    t = _armed_watchers.get(profile_id)
    if t is not None and not t.done():
        return
    t = asyncio.create_task(_armed_watch(profile_id, any_stock_id))
    _armed_watchers[profile_id] = t
    t.add_done_callback(lambda _t, pid=profile_id: _armed_watchers.pop(pid, None)
                        if _armed_watchers.get(pid) is _t else None)


async def _armed_watch(profile_id: str, any_stock_id: str):
    """One watcher per live client: reads its Dhan order book every 1.5 s while any stock is ARMED.
    A resting entry leg that is TRADED (even partly) is reported to the engine (BROKER_ENTRIES), which
    enters on that side next tick → the normal ENTRY flow then cancels the opposite leg (OCO)."""
    try:
        while True:
            await asyncio.sleep(ARMED_POLL_SECS)
            armed = await asyncio.to_thread(_armed_stocks_sync, profile_id)
            if not armed:
                return
            ctx = await asyncio.to_thread(_load_live_ctx, profile_id, any_stock_id)
            token = ctx.get("token")
            if ctx.get("error") or not token:
                continue
            try:
                book = await asyncio.wait_for(get_order_book(token, **(ctx.get("proxy") or {})), 6)
            except Exception:
                continue
            orders = book.get("data") if book.get("success") else None
            if not isinstance(orders, list):
                continue
            by_id = {str(o.get("orderId")): o for o in orders}
            for st in armed:
                if st["id"] in BROKER_ENTRIES:
                    continue
                for side, oid in st["legs"]:
                    o = by_id.get(oid)
                    if not o:
                        continue
                    n = normalize_order(o)
                    if n["status"] == "EXECUTED" or int(n.get("filled_qty") or 0) > 0:
                        BROKER_ENTRIES[st["id"]] = (side, float(n.get("executed_price") or 0))
                        print(f"[live] armed watcher: {st['symbol']} {side} entry order {oid} filled at Dhan")
                        break
    except asyncio.CancelledError:
        raise
    except Exception as e:
        print(f"[live] armed watcher {profile_id[:8]} error: {type(e).__name__}: {e}\n{traceback.format_exc()}")


async def _confirm_entry_fill(it: OrderIntent, token: str, proxy: dict, order_id: str) -> Optional[dict]:
    """A MARKET entry that Dhan has not reported as TRADED yet: poll a while longer; still nothing →
    cancel it. Returns a fill dict (EXECUTED, or CANCELLED / REJECTED with nothing filled), or None
    when the state cannot be determined (then nothing is booked and the trade stays ENTRY_PENDING)."""
    f = await _poll_fill(token, proxy, order_id, rounds=ENTRY_CONFIRM_POLLS)
    if f["status"] in ("EXECUTED", "REJECTED", "CANCELLED") and not (f["status"] != "EXECUTED" and f.get("filled")):
        return f
    c = await _cancel_resting(it.profile_id, token, proxy, order_id)
    if c["filled"]:
        return {"status": "EXECUTED", "avg": c["avg"], "filled": c["filled"]}
    if c["status"] in ("CANCELLED", "REJECTED"):
        return {"status": c["status"], "avg": 0.0, "filled": 0,
                "reason": "no fill at Dhan within the confirm window — cancelled"}
    await asyncio.to_thread(
        _note_and_print, it,
        f"⚠ LIVE ENTRY {it.side} {it.symbol}: order {order_id} state {c['status']} — fill NOT confirmed, "
        f"no exit orders placed; CHECK THE DHAN APP")
    return None


async def _broker_net_confirmed(it: OrderIntent, token: str, proxy: dict, entry_oid: str) -> Optional[int]:
    """Signed broker net qty for this entry (positions can lag a fill by a moment — re-check).
    Returns >0 / <0 only when it is on the entry's side; 0 = nothing there; None = could not tell."""
    want = 1 if it.side == "BUY" else -1
    net = None
    for i in range(4):
        net = await _broker_position_qty(token, proxy, it.security_id, timeout=4.0)
        if net and net * want > 0:
            return net
        await asyncio.sleep(0.6)
    if entry_oid:                                   # positions lagging? ask the order itself
        st = await _order_state(token, proxy, entry_oid)
        filled = int(st.get("filled_qty") or 0)
        if filled > 0:
            return want * filled
        if st.get("status") in ("CANCELLED", "REJECTED", "PENDING"):
            return 0
    return None if net is None else (0 if not net or net * want < 0 else net)


def _stop_limit(security_id: str, side: str, trigger: float) -> float:
    """Limit price for an SL-Limit order: 1 tick beyond the trigger (BUY above, SELL below)."""
    tick = engine._tick_for(security_id, trigger)
    if side == "BUY":
        return engine.snap_to_tick(trigger + STOP_LIMIT_TICKS * tick, tick, "up")
    return engine.snap_to_tick(trigger - STOP_LIMIT_TICKS * tick, tick, "down")


async def _place_stop(it: OrderIntent, ctx: dict, token: str, qty: int, trigger: float, corr: str) -> dict:
    """Stop order at Dhan: STOP_LOSS (SL-Limit), limit 1 tick beyond the trigger.
    Returns the place result plus 'how' / 'order_type' / 'price'."""
    lim = _stop_limit(it.security_id, it.side, trigger)
    res = await _place_with_recovery(it, ctx, token, qty, order_type=ARM_ORDER_TYPE, trigger=trigger,
                                     corr=corr, price=lim)
    if res.get("success") and res.get("order_id"):
        return {**res, "how": f"SL-L, limit ₹{lim:.2f}", "order_type": ARM_ORDER_TYPE, "price": lim}
    return {"success": False, "message": res.get("message") or "order refused"}


def _set_order_col(stock_id: str, side: str, value):
    db = SessionLocal()
    try:
        s = db.query(AlgoStock).filter(AlgoStock.id == stock_id).first()
        if s:
            if side == "BUY":
                s.buy_order_id = value
            else:
                s.sell_order_id = value
            db.commit()
    except Exception:
        db.rollback()
    finally:
        db.close()


def _note_and_print(it: OrderIntent, msg: str):
    print(f"[live] {msg}")
    _live_note(it, msg)


async def _place_protective(it: OrderIntent):
    """Entry filled → rest the exit legs at Dhan on the exit side:
         • protective STOP_LOSS at the SL level (trailing modifies it)
         • target LIMIT at the target level
       then start the OCO watcher: whichever leg fills, the other is cancelled at once."""
    ctx = await asyncio.to_thread(_load_live_ctx, it.profile_id, it.stock_id)
    if ctx.get("error") or ctx.get("live_status") != "ENTRY_OK":
        await asyncio.to_thread(_note_and_print, it,
                                f"LIVE {it.symbol}: exit orders not placed — "
                                f"{ctx.get('error') or 'entry status ' + str(ctx.get('live_status'))}")
        return
    token = ctx.get("token")
    if not ctx.get("token_ok"):
        token = await _refresh_live_token(it.profile_id, token)
    if not token:
        await asyncio.to_thread(_note_and_print, it,
                                f"⚠ LIVE {it.symbol}: exit orders NOT placed (no valid Dhan token) — "
                                f"the engine will exit at market on SL / target")
        return
    proxy = ctx.get("proxy") or {}
    entry_oid = ctx.get("buy_oid") if it.side == "BUY" else ctx.get("sell_oid")
    # Exit legs sit on the OPPOSITE side. With no position behind them, a filled target / SL leg
    # opens a brand-new position (WELSPUNLIV 15-Dec: BUY target filled, no SELL entry → +668 long).
    # So: size them from the real broker position, and place nothing if there is none.
    net = await _broker_net_confirmed(it, token, proxy, entry_oid)
    if net == 0:
        await asyncio.to_thread(
            _live_record_failure, it,
            f"Dhan shows NO {it.side} position for this entry (order {entry_oid or '—'} not filled) — "
            f"target / SL orders NOT placed")
        return
    if net is None:
        await asyncio.to_thread(
            _note_and_print, it,
            f"⚠ LIVE {it.symbol}: could not confirm the {it.side} position at Dhan — target / SL orders NOT "
            f"placed (they could open a fresh position); the engine exits at market. CHECK THE DHAN APP")
        return
    qty  = min(abs(net), it.qty) if it.qty else abs(net)
    side = "SELL" if it.side == "BUY" else "BUY"

    # SL and target are measured from the REAL Dhan fill, not the signal price: any entry slippage
    # shifts both by the same amount, so the trade keeps exactly 1R risk and target_r reward.
    stop_px, tgt_px = it.stop_price, it.target_price
    fill = await asyncio.to_thread(_entry_fill_sync, it.stock_id)
    if not fill and entry_oid:
        f = await _poll_fill(token, proxy, entry_oid, rounds=4)
        fill = float(f.get("avg") or 0)
        if fill:
            await asyncio.to_thread(_store_entry_fill_sync, it.stock_id, fill)
    if fill:
        lv = await asyncio.to_thread(_rebase_entry_sync, it.stock_id, fill)
        if lv:
            stop_px = lv[0]
            if tgt_px > 0:
                tgt_px = lv[1]
    else:
        await asyncio.to_thread(_note_and_print, it,
                                f"LIVE {it.symbol}: Dhan fill price not known yet — exit legs from the signal price, "
                                f"moved to the fill as soon as it arrives")

    # 1) protective stop
    sit  = OrderIntent(**{**it.__dict__, "kind": "STOP", "side": side, "qty": qty})
    res  = await _place_stop(sit, ctx, token, qty, stop_px, _corr_id(it.stock_id, "STOP"))
    if res.get("success"):
        await asyncio.to_thread(_set_order_col, it.stock_id, side, str(res["order_id"]))
        _sl_sent[it.stock_id] = stop_px
        await asyncio.to_thread(_note_and_print, it,
                                f"LIVE {it.symbol}: protective {side} x{qty} stop at Dhan, trigger ₹{stop_px:.2f} "
                                f"[{res['how']}] ✓ order_id={res['order_id']}")
    else:
        await asyncio.to_thread(_note_and_print, it,
                                f"⚠ LIVE {it.symbol}: protective stop NOT placed ({res.get('message')}) — "
                                f"the engine will still exit at market when SL ₹{stop_px:.2f} is hit")

    # 2) target
    placed_tgt = False
    if tgt_px > 0:
        tit = OrderIntent(**{**it.__dict__, "kind": "TGT", "side": side, "qty": qty})
        tr  = await _place_with_recovery(tit, ctx, token, qty, order_type="LIMIT",
                                         price=float(tgt_px), corr=_corr_id(it.stock_id, "TGT"))
        if tr.get("success") and tr.get("order_id"):
            placed_tgt = True
            _tgt_oid[it.stock_id] = str(tr["order_id"])
            await asyncio.to_thread(_note_and_print, it,
                                    f"LIVE {it.symbol}: target {side} x{qty} LIMIT at Dhan ₹{tgt_px:.2f} "
                                    f"✓ order_id={tr['order_id']}")
        else:
            await asyncio.to_thread(_note_and_print, it,
                                    f"⚠ LIVE {it.symbol}: target order NOT placed ({tr.get('message')}) — "
                                    f"the engine will exit at market when target ₹{tgt_px:.2f} is hit")
    if not placed_tgt:
        _tgt_none.add(it.stock_id)

    if res.get("success") or placed_tgt:
        _start_oco(it.stock_id, it.run_id, it.profile_id, it.symbol, it.security_id, side, qty)

    # exit legs are safe at Dhan — now make sure the real entry fill price is on record
    await _ensure_entry_fill(it, token, proxy, entry_oid, ctx)


async def _target_order(it: OrderIntent, token: str, proxy: dict) -> Optional[str]:
    """Id of this stock's resting target order (memory first; after a restart, via correlationId)."""
    oid = _tgt_oid.get(it.stock_id)
    if oid or it.stock_id in _tgt_none:
        return oid
    try:
        o = await asyncio.wait_for(find_order_by_correlation(token, _corr_id(it.stock_id, "TGT"), **proxy), 4)
    except Exception:
        return None
    if o and _map_status(o.get("orderStatus", "")) in ("PENDING", "EXECUTED"):
        return str(o.get("orderId"))
    return None


async def _cancel_other_leg(it: OrderIntent, ctx: dict, token: str, proxy: dict, oid: str, label: str):
    """One exit leg filled → cancel the other. If it ALSO filled (price swung through both),
    the position has flipped — square the extra off at market straight away."""
    c = await _cancel_resting(it.profile_id, token, proxy, oid)
    if c["filled"]:
        back = "BUY" if it.side == "SELL" else "SELL"
        flat = OrderIntent(**{**it.__dict__, "kind": "EXIT", "side": back, "qty": c["filled"],
                              "reason": "OCO_DOUBLE_FILL"})
        r = await _place_with_recovery(flat, ctx, token, c["filled"])
        msg = (f"✓ squared off at market (order {r.get('order_id')})" if r.get("success")
               else f"⚠ SQUARE-OFF FAILED: {r.get('message')} — CLOSE IT IN THE DHAN APP")
        await asyncio.to_thread(_note_and_print, it,
                                f"⚠ LIVE {it.symbol}: {label} {oid} ALSO filled x{c['filled']} @ ₹{c['avg']:.2f} — {msg}")
    elif c["status"] == "CANCELLED":
        await asyncio.to_thread(_live_note, it, f"LIVE {it.symbol}: {label} {oid} cancelled (other leg filled)")
    else:
        await asyncio.to_thread(_note_and_print, it,
                                f"⚠ LIVE {it.symbol}: could not confirm cancel of {label} {oid} "
                                f"(state {c['status']}) — CHECK THE DHAN APP")


def _start_oco(stock_id: str, run_id: str, profile_id: str, symbol: str, security_id: str,
               exit_side: str, qty: int):
    if stock_id in _oco_tasks:
        return
    _oco_seen.add(stock_id)
    base = OrderIntent(mode="live", kind="EXIT", stock_id=stock_id, run_id=run_id, profile_id=profile_id,
                       symbol=symbol, security_id=str(security_id), side=exit_side, qty=int(qty or 1))
    t = asyncio.create_task(_oco_watch(base))
    _oco_tasks[stock_id] = t
    t.add_done_callback(lambda _t, sid=stock_id: _oco_tasks.pop(sid, None))


async def _oco_watch(base: OrderIntent):
    """Watches the two resting exit legs (SL stop + target LIMIT) of one live position.
    The exchange can fill either between engine ticks (a wick); when one fills the other is
    cancelled immediately and the engine is told to book the exit — so a leftover leg can never
    open a fresh position. Ends as soon as the position is no longer ENTRY_OK."""
    tcorr = _corr_id(base.stock_id, "TGT")
    try:
        while True:
            await asyncio.sleep(OCO_POLL_SECS)
            ctx = await asyncio.to_thread(_load_live_ctx, base.profile_id, base.stock_id)
            if ctx.get("error") or ctx.get("live_status") != "ENTRY_OK":
                return
            token = ctx.get("token")
            if not token:
                continue
            proxy = ctx.get("proxy") or {}
            try:
                book = await asyncio.wait_for(get_order_book(token, **proxy), 6)
            except Exception:
                continue
            orders = book.get("data") if book.get("success") else None
            if not isinstance(orders, list):
                continue
            prot = ctx.get("buy_oid") if base.side == "BUY" else ctx.get("sell_oid")
            tgt  = _tgt_oid.get(base.stock_id)
            by_id = {}
            for o in orders:
                oid = str(o.get("orderId"))
                by_id[oid] = o
                if not tgt and base.stock_id not in _tgt_none and str(o.get("correlationId") or "") == tcorr \
                        and _map_status(o.get("orderStatus", "")) in ("PENDING", "EXECUTED"):
                    tgt = oid
                    _tgt_oid[base.stock_id] = oid
            if not prot and not tgt:
                return                                       # nothing resting — engine exits at market
            hit = None
            for name, oid, other, label in (("SL", prot, tgt, "target order"),
                                            ("TARGET", tgt, prot, "protective SL")):
                o = by_id.get(str(oid)) if oid else None
                if o and _map_status(o.get("orderStatus", "")) == "EXECUTED":
                    hit = (name, str(oid), normalize_order(o), other, label)
                    break
            if not hit:
                continue
            async with _stock_lock(base.stock_id):
                ctx2 = await asyncio.to_thread(_load_live_ctx, base.profile_id, base.stock_id)
                if ctx2.get("live_status") != "ENTRY_OK":
                    return                                   # the engine's EXIT already handled it
                name, oid, o, other, label = hit
                qty = int(o.get("filled_qty") or base.qty)
                avg = float(o.get("executed_price") or 0)
                xit = OrderIntent(**{**base.__dict__, "qty": qty, "reason": name})
                if other:
                    await _cancel_other_leg(xit, ctx2, token, proxy, other, label)
                _tgt_oid.pop(base.stock_id, None)
                _sl_sent.pop(base.stock_id, None)
                BROKER_EXITS[base.stock_id] = (name, avg)
                await asyncio.to_thread(_live_record_success, xit, oid,
                                        {"status": "EXECUTED", "avg": avg, "filled": qty}, qty,
                                        f"{name} (resting at Dhan)")
                await _guard_flip(xit, ctx2, token, proxy)
            return
    except asyncio.CancelledError:
        raise
    except Exception as e:
        print(f"[live] OCO watcher {base.symbol} error: {type(e).__name__}: {e}\n{traceback.format_exc()}")


async def _guard_flip(xit: OrderIntent, ctx: dict, token: str, proxy: dict):
    """An exit leg (side = xit.side) just filled. The broker position must now be flat or still on the
    trade's side — never on the exit's side. If it is, the leg opened a fresh position: close it now."""
    await asyncio.sleep(1.0)                                   # positions lag fills a moment
    net = await _broker_position_qty(token, proxy, xit.security_id, timeout=4.0)
    if not net:
        return
    flipped = (net > 0 and xit.side == "BUY") or (net < 0 and xit.side == "SELL")
    if not flipped:
        return
    back = "SELL" if net > 0 else "BUY"
    flat = OrderIntent(**{**xit.__dict__, "side": back, "qty": abs(net), "reason": "FLIP_GUARD"})
    corr = xit.stock_id.replace("-", "")[:22] + "FG"
    r = await _place_with_recovery(flat, ctx, token, abs(net), corr=corr)
    msg = (f"✓ squared off {back} x{abs(net)} at market (order {r.get('order_id')})" if r.get("success")
           else f"⚠ SQUARE-OFF FAILED: {r.get('message')} — CLOSE IT IN THE DHAN APP")
    await asyncio.to_thread(_note_and_print, xit,
                            f"⚠ LIVE {xit.symbol}: {xit.reason} leg left a NEW position at Dhan (net {net:+d}) — {msg}")


async def _trail_protective(it: OrderIntent, ctx: dict, token: str, proxy: dict):
    """Trailing SL moved → modify the protective stop's trigger at Dhan."""
    if ctx.get("live_status") != "ENTRY_OK":
        return
    cur = float(ctx.get("entry_price") or 0)
    if it.signal_price and cur and abs(it.signal_price - cur) > 1e-6:
        # computed by a tick that read the trade BEFORE its entry was moved to the Dhan fill — stale.
        # (NH / MAHABANK 21-Dec: the fill-based stop was dragged back to the signal-based level.)
        _sl_sent.pop(it.stock_id, None)              # the next (fresh) tick re-sends the right level
        return
    oid = ctx.get("buy_oid") if it.side == "BUY" else ctx.get("sell_oid")
    if not oid:
        return
    st = await _order_state(token, proxy, oid)
    if st.get("status") != "PENDING":
        return                                      # triggered / cancelled — the EXIT handles it
    otype = st.get("order_sub_type") or ARM_ORDER_TYPE
    qty   = int(st.get("remaining_qty") or st.get("quantity") or it.qty)
    old   = float(st.get("trigger_price") or 0)
    if abs(old - it.stop_price) < 0.005:
        return
    price = _stop_limit(it.security_id, it.side, it.stop_price) if otype == "STOP_LOSS" else 0.0
    await _throttle(it.profile_id)
    try:
        res = await asyncio.wait_for(modify_order(
            token, ctx["client_id"], oid, otype, qty, price, trigger_price=it.stop_price, **proxy), 8)
    except Exception as e:
        res = {"success": False, "message": f"{type(e).__name__}: {e}"}
    if res.get("success"):
        await asyncio.to_thread(_live_note, it, f"LIVE {it.symbol}: stop at Dhan trailed ₹{old:.2f} → ₹{it.stop_price:.2f}")
    else:
        _sl_sent.pop(it.stock_id, None)              # let the next tick retry
        await asyncio.to_thread(_live_note, it,
                                f"⚠ LIVE {it.symbol}: could not trail stop at Dhan to ₹{it.stop_price:.2f} "
                                f"({res.get('message')}) — the engine still exits at the trailed SL")


# ── Resting entry orders (arm at 9:16 → fill / cancel) ────────────────────────

async def _order_state(token: str, proxy: dict, order_id: str) -> dict:
    try:
        res = await asyncio.wait_for(get_order_by_id(token, order_id, **proxy), 6)
    except Exception:
        return {}
    if not res.get("success"):
        return {}
    d = res.get("data")
    if isinstance(d, list):
        d = d[0] if d else {}
    return normalize_order(d) if isinstance(d, dict) and d else {}


async def _cancel_resting(profile_id: str, token: str, proxy: dict, order_id: str) -> dict:
    """Cancel one resting order. Returns its final state: {status, filled, avg} — filled > 0 means
    it executed (fully or partly) before the cancel landed."""
    await _throttle(profile_id)
    try:
        await asyncio.wait_for(cancel_order(token, order_id, **proxy), 8)
    except Exception:
        pass
    st = {}
    for i in range(4):
        st = await _order_state(token, proxy, order_id)
        if st.get("status") in ("EXECUTED", "CANCELLED", "REJECTED"):
            break
        await asyncio.sleep(0.4)
    return {"status": st.get("status", "UNKNOWN"),
            "filled": int(st.get("filled_qty") or 0),
            "avg":    float(st.get("executed_price") or 0)}


async def _take_resting_fill(it: OrderIntent, token: str, proxy: dict, order_id: str) -> bool:
    """The trigger was crossed: use the resting stop order's fill. True = entry recorded
    (or definitively failed); False = it never triggered → caller places a MARKET order."""
    fill = await _poll_fill(token, proxy, order_id, rounds=ARMED_FILL_WAIT)
    if fill["status"] == "EXECUTED":
        await asyncio.to_thread(_live_record_success, it, order_id, fill, fill.get("filled") or it.qty, "stop (resting)")
        return True
    if fill["status"] == "REJECTED":
        await asyncio.to_thread(_live_record_failure, it,
                                f"resting order {order_id} REJECTED: {fill.get('reason') or 'no reason given'}")
        return True
    # still waiting (exchange has not seen the trigger) or cancelled → stop it, then go to market
    c = await _cancel_resting(it.profile_id, token, proxy, order_id)
    if c["status"] == "EXECUTED" or c["filled"]:
        await asyncio.to_thread(_live_record_success, it, order_id,
                                {"status": "EXECUTED", "avg": c["avg"], "filled": c["filled"]},
                                c["filled"] or it.qty, "stop (resting)")
        return True
    if c["status"] != "CANCELLED":
        # could not confirm the cancel → do NOT add a market order on top (double position risk)
        await asyncio.to_thread(_live_note, it,
                                f"⚠ LIVE ENTRY {it.side} {it.symbol}: resting order {order_id} state "
                                f"{c['status']} — no market order sent; CHECK THE DHAN APP")
        return True
    await asyncio.to_thread(_live_note, it,
                            f"LIVE {it.symbol}: resting order {order_id} had not triggered at Dhan — "
                            f"cancelled, sending MARKET instead")
    return False


async def _disarm(it: OrderIntent, ctx: dict, token: str, proxy: dict):
    """Stock is finished without an algo entry (EOD / cancelled): cancel its resting entry orders.
    Anything that filled before the cancel landed is squared off at market immediately."""
    for side, oid in (("BUY", ctx.get("buy_oid")), ("SELL", ctx.get("sell_oid"))):
        if not oid:
            continue
        c = await _cancel_resting(it.profile_id, token, proxy, oid)
        if c["filled"]:
            flat = OrderIntent(mode=it.mode, kind="EXIT", stock_id=it.stock_id, run_id=it.run_id,
                               profile_id=it.profile_id, symbol=it.symbol, security_id=it.security_id,
                               side="SELL" if side == "BUY" else "BUY", qty=c["filled"],
                               reason="UNTRACKED_FILL", signal_price=c["avg"])
            res = await _place_with_recovery(flat, ctx, token, c["filled"])
            msg = (f"✓ squared off at market (order {res.get('order_id')})" if res.get("success")
                   else f"⚠ SQUARE-OFF FAILED: {res.get('message')} — CLOSE IT IN THE DHAN APP")
            await asyncio.to_thread(_live_note, it,
                                    f"⚠ LIVE {it.symbol}: resting {side} order {oid} filled x{c['filled']} "
                                    f"@ ₹{c['avg']:.2f} while being cancelled ({it.reason}) — {msg}")
        elif c["status"] == "CANCELLED":
            await asyncio.to_thread(_live_note, it, f"LIVE {it.symbol}: resting {side} order {oid} cancelled ({it.reason})")
        else:
            await asyncio.to_thread(_live_note, it,
                                    f"⚠ LIVE {it.symbol}: could not confirm cancel of resting {side} order {oid} "
                                    f"(state {c['status']}) — CHECK THE DHAN APP")
    await asyncio.to_thread(_set_live_status, it.stock_id, "DISARMED", only_if=("ARMED", None))


def _set_live_status(stock_id: str, value: str, only_if: tuple = ()):
    db = SessionLocal()
    try:
        s = db.query(AlgoStock).filter(AlgoStock.id == stock_id).first()
        if s and (not only_if or s.live_status in only_if):
            s.live_status = value
            db.commit()
    except Exception:
        db.rollback()
    finally:
        db.close()


def _arm_candidates_sync(stock_ids: list[str]) -> list[dict]:
    """Live-route stocks of these ids that still need their entry orders rested at Dhan."""
    db = SessionLocal()
    try:
        stocks = db.query(AlgoStock).filter(AlgoStock.id.in_(stock_ids)).all()
        pids = {s.client_profile_id for s in stocks}
        if not pids:
            return []
        strats = {x.client_profile_id: x for x in
                  db.query(AlgoStrategy).filter(AlgoStrategy.client_profile_id.in_(pids)).all()}
        profs  = {p.id: p for p in db.query(ClientProfile).filter(ClientProfile.id.in_(pids)).all()}
        out = []
        for s in stocks:
            st = strats.get(s.client_profile_id)
            if (not st or engine._is_paper(profs.get(s.client_profile_id), st)
                    or s.status != "watching" or s.live_status is not None
                    or s.buy_order_id or s.sell_order_id):
                continue
            sides = []
            bias = bool(st.gap_direction_bias)
            if s.buy_trigger and (not bias or s.direction == "UP"):
                sides.append(("BUY", float(s.buy_trigger)))
            if s.sell_trigger and (not bias or s.direction == "DOWN"):
                sides.append(("SELL", float(s.sell_trigger)))
            if sides:
                out.append({"stock_id": s.id, "run_id": s.run_id, "profile_id": s.client_profile_id,
                            "symbol": s.symbol, "sid": str(s.security_id),
                            "qty": int(s.quantity or 1), "sides": sides})
        return out
    finally:
        db.close()


def _arm_record_sync(c: dict, placed: dict, lines: list[str]):
    """Save resting order ids. ARMED only if the engine has not acted on the stock meanwhile —
    an ENTRY / CANCEL for it waits for this and then reads the ids from here."""
    db = SessionLocal()
    try:
        s = db.query(AlgoStock).filter(AlgoStock.id == c["stock_id"]).first()
        if not s:
            return
        if placed.get("BUY"):
            s.buy_order_id = placed["BUY"]
        if placed.get("SELL"):
            s.sell_order_id = placed["SELL"]
        if placed and s.live_status is None:
            s.live_status = "ARMED"
        engine._append_run_log(db, c["run_id"], lines)
        db.commit()
    except Exception as e:
        print(f"[live] arm record failed for {c['symbol']}: {type(e).__name__}: {e}")
        db.rollback()
    finally:
        db.close()


async def _arm_one(c: dict, ltp: Optional[float]):
    it0 = OrderIntent(mode="live", kind="ARM", stock_id=c["stock_id"], run_id=c["run_id"],
                      profile_id=c["profile_id"], symbol=c["symbol"], security_id=c["sid"],
                      side="BUY", qty=c["qty"])
    ctx = await asyncio.to_thread(_load_live_ctx, c["profile_id"], c["stock_id"])
    stamp = engine._stamp()
    if ctx.get("error"):
        await asyncio.to_thread(_arm_record_sync, c, {}, [
            f"[{stamp}] LIVE {c['symbol']}: entry orders NOT rested ({ctx['error']}) — will send MARKET on trigger"])
        return
    token = ctx.get("token")
    if not ctx.get("token_ok"):
        token = await _refresh_live_token(c["profile_id"], token)
    if not token:
        await asyncio.to_thread(_arm_record_sync, c, {}, [
            f"[{stamp}] LIVE {c['symbol']}: entry orders NOT rested (no valid Dhan token) — will send MARKET on trigger"])
        return

    placed, lines = {}, []
    for side, trig in c["sides"]:
        if ltp and ((side == "BUY" and ltp >= trig) or (side == "SELL" and ltp <= trig)):
            lines.append(f"[{engine._stamp()}] LIVE {c['symbol']}: {side} trigger ₹{trig:.2f} already reached "
                         f"(LTP ₹{ltp:.2f}) — not rested, MARKET on trigger")
            continue
        it = OrderIntent(**{**it0.__dict__, "side": side})
        res = await _place_stop(it, ctx, token, c["qty"], trig, _corr_id(c["stock_id"], "ARM", side))
        token = res.get("token") or token
        if res.get("success") and res.get("order_id"):
            placed[side] = str(res["order_id"])
            lines.append(f"[{engine._stamp()}] LIVE {c['symbol']}: {side} x{c['qty']} stop resting at Dhan, "
                         f"trigger ₹{trig:.2f} [{res['how']}] ✓ order_id={res['order_id']}")
        else:
            lines.append(f"[{engine._stamp()}] LIVE {c['symbol']}: {side} resting order refused "
                         f"({res.get('message')}) — MARKET on trigger")
    await asyncio.to_thread(_arm_record_sync, c, placed, lines)
    if placed:
        _ensure_armed_watch(c["profile_id"], c["stock_id"])


async def _arm_all(stock_ids: list[str]):
    try:
        cands = await asyncio.to_thread(_arm_candidates_sync, stock_ids)
    except Exception as e:
        print(f"[live] arm: candidate load failed: {type(e).__name__}: {e}")
        return
    if not cands:
        return
    sids = list({c["sid"] for c in cands})
    try:
        ltps = engine.get_live_prices(sids, max_age=5) if engine.is_ws_connected() else {}
    except Exception:
        ltps = {}
    await asyncio.gather(*(_arm_one(c, ltps.get(c["sid"])) for c in cands), return_exceptions=True)


def arm(stock_ids: list[str]):
    """Called when a security's first-candle levels are saved. Rests entry stop orders for
    every LIVE client holding it. Never blocks the caller. Registered for each stock at once,
    so an ENTRY / CANCEL that comes a split second later waits for the orders to exist."""
    ids = list(stock_ids)
    t = asyncio.create_task(_arm_all(ids))
    _live_tasks.add(t)
    t.add_done_callback(_live_tasks.discard)
    for sid in ids:
        _arm_tasks[sid] = t
        t.add_done_callback(lambda _t, sid=sid: _arm_tasks.pop(sid, None) if _arm_tasks.get(sid) is _t else None)


async def _run_live_intent(it: OrderIntent, prior: Optional[asyncio.Task]):
    try:
        if prior is not None and not prior.done():
            try:
                await asyncio.wait_for(asyncio.shield(prior), 20)
            except Exception:
                pass
        if it.kind == "EXIT":
            async with _stock_lock(it.stock_id):       # never at the same time as the OCO watcher
                await _execute_live_order(it)
        else:
            await _execute_live_order(it)
        if it.kind == "ENTRY" and it.stop_price > 0:
            await _place_protective(it)
    except asyncio.CancelledError:
        raise
    except Exception as e:
        tb = traceback.format_exc()
        print(f"[live] unexpected error for {it.kind} {it.symbol}: {e}\n{tb}")
        if it.kind == "SL_UPDATE":
            return
        try:
            await asyncio.to_thread(_live_record_failure, it, f"internal error {type(e).__name__}: {e}")
        except Exception:
            pass


# ── Order sweep: no algo order may stay pending once its trade is finished ────
#
# A resting order that outlives its trade (e.g. the opposite entry leg whose OCO cancel never
# landed) can trigger later and open a position nobody is watching. The sweep reads each live
# client's Dhan order book and cancels every PENDING order the algo placed (matched by order id or
# by the correlationId prefix of the stock) whose stock is finished.
#   • mid-day (final=False): every ~30 s while monitoring, for stocks closed ≥30 s ago — cancel only
#   • final  (final=True) : before the algo stops for the day — cancel, verify the book is clean,
#     then square off any leftover intraday position on an algo stock

_sweep_running = False


def _sweep_targets_sync(final: bool) -> dict:
    """profile_id → {stocks: [...], active_sids: {...}} for today's live-routed stocks."""
    db = SessionLocal()
    try:
        rows = (db.query(AlgoStock).join(AlgoRun, AlgoRun.id == AlgoStock.run_id)
                .filter(AlgoRun.run_date == date.today()).all())
        now = datetime.now(timezone.utc)
        out: dict = {}
        for s in rows:
            if not (s.live_status or s.buy_order_id or s.sell_order_id):
                continue                                    # paper / never touched the broker
            p = out.setdefault(s.client_profile_id, {"stocks": [], "active_sids": set()})
            sid = str(s.security_id)
            busy = s.status in ("watching", "entered")
            if not final and s.live_status in ("ENTRY_PENDING", "ENTRY_OK"):
                busy = True                                 # exit still being worked at the broker
            if not final and not busy:
                when = s.exit_time or s.updated_at
                if when is not None:
                    if when.tzinfo is None:
                        when = when.replace(tzinfo=timezone.utc)
                    busy = (now - when).total_seconds() < SWEEP_SETTLE_SECS
            if not final and _stock_lock(s.id).locked():
                busy = True
            # entry already done (or finished) → its resting ENTRY orders are orphans even while the trade runs
            arm_orphans = s.live_status in ("ENTRY_OK", "EXIT_OK", "EXIT_FAILED", "ENTRY_FAILED", "DISARMED") \
                and s.id not in _entry_tasks
            if busy:
                p["active_sids"].add(sid)
            p["stocks"].append({"id": s.id, "run_id": s.run_id, "symbol": s.symbol, "sid": sid,
                                "arm_orphans": arm_orphans,
                                "oids": {str(x) for x in (s.buy_order_id, s.sell_order_id) if x}})
        return {k: v for k, v in out.items() if v["stocks"]}
    finally:
        db.close()


async def _sweep_square_off(pid: str, ctx: dict, token: str, st: dict, side: str, qty: int, why: str) -> str:
    it = OrderIntent(mode="live", kind="EXIT", stock_id=st["id"], run_id=st["run_id"], profile_id=pid,
                     symbol=st["symbol"], security_id=st["sid"], side=side, qty=qty, reason=why)
    corr = st["id"].replace("-", "")[:21] + "S" + f"{int(time.time()) % 100:02d}"
    r = await _place_with_recovery(it, ctx, token, qty, corr=corr)
    return (f"✓ squared off {side} x{qty} at market (order {r.get('order_id')})" if r.get("success")
            else f"⚠ SQUARE-OFF FAILED: {r.get('message')} — CLOSE IT IN THE DHAN APP")


async def _sweep_profile(pid: str, info: dict, final: bool):
    stocks   = info["stocks"]
    active   = info["active_sids"]
    run_ids  = sorted({s["run_id"] for s in stocks})
    by_oid   = {oid: s for s in stocks for oid in s["oids"]}
    by_pref  = {s["id"].replace("-", "")[:22]: s for s in stocks}
    by_sid   = {s["sid"]: s for s in stocks}

    def log(msg: str):
        print(f"[live] sweep {pid[:8]}: {msg}")
        engine._log_runs_sync(run_ids, msg)

    ctx = await asyncio.to_thread(_load_live_ctx, pid, stocks[0]["id"])
    if ctx.get("error"):
        if final:
            await asyncio.to_thread(log, f"⚠ ORDER SWEEP skipped: {ctx['error']} — CHECK PENDING ORDERS IN THE DHAN APP")
        return
    token = ctx.get("token")
    if not ctx.get("token_ok"):
        token = await _refresh_live_token(pid, token)
    if not token:
        if final:
            await asyncio.to_thread(log, "⚠ ORDER SWEEP skipped: no valid Dhan token — CHECK PENDING ORDERS IN THE DHAN APP")
        return
    proxy = ctx.get("proxy") or {}

    def match(o: dict) -> Optional[dict]:
        st = by_oid.get(str(o.get("orderId")))
        corr = str(o.get("correlationId") or "")
        if not st and len(corr) >= 22:
            st = by_pref.get(corr[:22])
        return st

    cancelled = 0
    leftover: list = []
    foreign:  list = []
    book_ok = False
    for rnd in range(SWEEP_CANCEL_ROUNDS if final else 1):
        try:
            res = await asyncio.wait_for(get_order_book(token, **proxy), 8)
        except Exception as e:
            res = {"success": False, "message": f"{type(e).__name__}: {e}"}
        orders = res.get("data") if res.get("success") else None
        if not isinstance(orders, list):
            if final and rnd == SWEEP_CANCEL_ROUNDS - 1:
                await asyncio.to_thread(log, f"⚠ ORDER SWEEP: could not read the Dhan order book "
                                             f"({res.get('message')}) — CHECK PENDING ORDERS IN THE DHAN APP")
            await asyncio.sleep(1.0)
            continue
        book_ok = True
        leftover, foreign = [], []
        for o in orders:
            if _map_status(o.get("orderStatus", "")) != "PENDING":
                continue
            st = match(o)
            corr = str(o.get("correlationId") or "")
            is_arm = len(corr) >= 23 and corr[22] == "A"
            if st and (st["sid"] not in active or (is_arm and st.get("arm_orphans"))):
                leftover.append((o, st))
            elif not st and str(o.get("securityId")) in by_sid and str(o.get("securityId")) not in active:
                foreign.append(o)
        if not leftover:
            break
        for o, st in leftover:
            oid  = str(o.get("orderId"))
            desc = (f"{o.get('transactionType', '')} x{o.get('quantity', '')} "
                    f"{o.get('orderType', '')} trig ₹{float(o.get('triggerPrice') or 0):.2f} "
                    f"px ₹{float(o.get('price') or 0):.2f}")
            c = await _cancel_resting(pid, token, proxy, oid)
            if c["filled"]:
                back = "SELL" if str(o.get("transactionType", "")).upper() == "BUY" else "BUY"
                msg = await _sweep_square_off(pid, ctx, token, st, back, c["filled"], "SWEEP_FILL")
                await asyncio.to_thread(log, f"⚠ SWEEP {st['symbol']}: leftover order {oid} ({desc}) filled "
                                             f"x{c['filled']} @ ₹{c['avg']:.2f} while being cancelled — {msg}")
            elif c["status"] == "CANCELLED":
                cancelled += 1
                await asyncio.to_thread(log, f"SWEEP {st['symbol']}: leftover pending order {oid} ({desc}) cancelled")
        await asyncio.sleep(0.5)
    else:
        if final and book_ok and leftover:
            names = ", ".join(f"{st['symbol']} {o.get('orderId')}" for o, st in leftover)
            await asyncio.to_thread(log, f"⚠ ORDER SWEEP: could NOT cancel {names} — CANCEL IN THE DHAN APP NOW")

    if foreign and final:
        names = ", ".join(f"{by_sid[str(o.get('securityId'))]['symbol']} {o.get('transactionType')} "
                          f"{o.get('orderId')}" for o in foreign)
        await asyncio.to_thread(log, f"⚠ ORDER SWEEP: pending order(s) not placed by the algo on algo stocks: "
                                     f"{names} — left untouched, check them in the Dhan app")

    # positions: nothing intraday may remain open on an algo stock the engine no longer tracks
    # (mid-day too — a stray fill must not wait until the algo stops for the day)
    net_left = []
    if SWEEP_SQUARE_OFF:
        await asyncio.sleep(1.0 if final else 0)     # Dhan positions lag fills slightly
        try:
            pres = await asyncio.wait_for(get_positions(token, **proxy), 8)
        except Exception:
            pres = {}
        data = pres.get("data") if pres.get("success") else None
        for p in (data if isinstance(data, list) else []):
            sid = str(p.get("securityId"))
            if sid not in by_sid or sid in active:
                continue
            if str(p.get("productType", "INTRADAY")) not in ("INTRADAY", "MIS"):
                continue
            try:
                net = int(p.get("netQty") or 0)
            except Exception:
                continue
            if net == 0:
                continue
            st  = by_sid[sid]
            msg = await _sweep_square_off(pid, ctx, token, st, "SELL" if net > 0 else "BUY", abs(net), "SWEEP_POSITION")
            net_left.append(st["symbol"])
            await asyncio.to_thread(log, f"⚠ SWEEP {st['symbol']}: open intraday position net {net:+d} at Dhan "
                                         f"with no algo trade on it — {msg}")

    if final and book_ok and not leftover and not net_left:
        await asyncio.to_thread(
            log, f"Order sweep: Dhan clean — {cancelled} leftover order(s) cancelled, no pending algo orders, no open positions")


async def sweep_orders(final: bool = False):
    """Cancel pending algo orders of finished stocks for every live client (see above)."""
    global _sweep_running
    if _sweep_running and final:
        for _ in range(60):                      # let a mid-day sweep finish, then run the final one
            await asyncio.sleep(0.5)
            if not _sweep_running:
                break
    if _sweep_running:
        return
    _sweep_running = True
    try:
        targets = await asyncio.to_thread(_sweep_targets_sync, final)
        if not targets:
            return
        results = await asyncio.gather(*(_sweep_profile(pid, info, final) for pid, info in targets.items()),
                                       return_exceptions=True)
        for r in results:
            if isinstance(r, Exception):
                print(f"[live] order sweep error: {type(r).__name__}: {r}")
    finally:
        _sweep_running = False
