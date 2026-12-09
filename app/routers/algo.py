"""
Algo router — WOI strategy configuration + run management.

Endpoints:
  GET/PUT  /api/algo/strategy          — get/update client's strategy config
  GET      /api/algo/strategy/defaults — get default values with labels
  GET      /api/algo/runs              — list runs for client
  GET      /api/algo/runs/latest       — latest run status + stocks
  POST     /api/algo/runs/{id}/stocks  — add a stock manually to a run
  DELETE   /api/algo/runs/{id}/stocks/{stock_id} — remove a stock

Master:
  GET      /api/algo/master-config          — get central master config (id=1)
  PUT      /api/algo/master-config          — save master config + push to ALL clients
  GET      /api/algo/all              — all clients' strategy configs
  PUT      /api/algo/{profile_id}/strategy — update any client's strategy
  GET      /api/algo/{profile_id}/runs     — any client's runs
"""

import json
from datetime import date
from typing import Optional
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.orm import Session

from app.core.database import get_db
from fastapi import BackgroundTasks
from datetime import datetime, timezone
from app.core.security import get_current_user, require_master
from app.models.user import User
from app.models.trading import ClientProfile, AlgoStrategy, AlgoRun, AlgoStock, MasterAlgoConfig
from app.schemas.algo import (
    AlgoStrategyRequest, AlgoStrategyResponse,
    AlgoRunResponse, AlgoStockResponse,
)

router = APIRouter(prefix="/api/algo", tags=["algo"])


# ── Helpers ───────────────────────────────────────────────────────────────────

def _profile(user: User, db: Session) -> ClientProfile:
    p = db.query(ClientProfile).filter(ClientProfile.user_id == user.id).first()
    if not p:
        raise HTTPException(status_code=404, detail="Client profile not found")
    return p


def _get_or_create_strategy(profile_id: str, db: Session) -> AlgoStrategy:
    s = db.query(AlgoStrategy).filter(AlgoStrategy.client_profile_id == profile_id).first()
    if not s:
        s = AlgoStrategy(client_profile_id=profile_id)
        # Seed from the live Master Config instead of bare model defaults —
        # see _sync_from_master_if_newly_subscribed for the other half of this.
        _copy_master_fields(s, db)
        db.add(s)
        db.commit()
        db.refresh(s)
    return s


def _copy_master_fields(s: AlgoStrategy, db: Session) -> None:
    """Overwrite s's MASTER_FIELDS with the current MasterAlgoConfig, if one exists."""
    cfg = db.query(MasterAlgoConfig).filter(MasterAlgoConfig.id == 1).first()
    if not cfg:
        return
    for f in MASTER_FIELDS:
        val = getattr(cfg, f, None)
        if val is not None:
            setattr(s, f, val)


def _sync_from_master_if_newly_subscribed(s: AlgoStrategy, was_active: bool, db: Session) -> None:
    """
    Whenever a client transitions from not-subscribed to subscribed, force their
    strategy row to match the live Master Config first. This is what guarantees
    "whoever subscribes gets it directly" — no need to re-click Save master config
    every time someone subscribes, and it doesn't matter how stale their row was.
    """
    if s.is_active and not was_active:
        _copy_master_fields(s, db)


def _apply_strategy(s: AlgoStrategy, payload: AlgoStrategyRequest, allow_multiplier: bool = False) -> AlgoStrategy:
    """
    Apply ONLY the fields present in the request body. A subscribe / unsubscribe toggle that sends
    just {"is_active": true} therefore changes nothing else (mode, universe, filters stay as stored);
    a full-form save from the master still updates every field it sends.
    """
    sent = payload.model_fields_set
    for f in (
        "name", "is_active", "paper_trading", "gap_min", "gap_max", "max_stocks_per_day", "live_scan_seconds",
        "risk_per_trade", "entry_buffer_pct", "sl_pct", "entry_reference", "use_first_candle", "disable_shift",
        "boring_ratio", "entry_missed_cancel", "entry_missed_cancel_r", "target_r", "tp_on_exchange",
        "tp_exchange_place_r", "tp_exchange_cancel_r", "reentry_mode", "max_reentry_attempts",
        "gap_direction_bias", "sl_basis", "universe_id", "min_price", "max_price", "min_volume",
        "min_turnover_cr", "exclude_be_series",
    ):
        if f in sent:
            setattr(s, f, getattr(payload, f))
    if "trail_sl_steps" in sent:
        s.trail_sl_steps = json.dumps([[t.r_trigger, t.lock_r] for t in payload.trail_sl_steps])
    # Risk multiplier is set by the master only (a client's own save never changes it)
    if allow_multiplier and "risk_multiplier" in sent:
        s.risk_multiplier = round(float(payload.risk_multiplier), 2)
    return s


def _ser_run(r: AlgoRun) -> dict:
    return {
        "id": r.id,
        "run_date": r.run_date.isoformat() if r.run_date else None,
        "status": r.status,
        "stocks_scanned": r.stocks_scanned,
        "stocks_selected": r.stocks_selected,
        "stocks_traded": r.stocks_traded,
        "total_pnl": float(r.total_pnl or 0),
        "log": r.log or "",
        "started_at": r.started_at.isoformat() if r.started_at else None,
        "finished_at": r.finished_at.isoformat() if r.finished_at else None,
        "stocks": [_ser_stock(s) for s in (r.stocks or [])],
    }


def _ser_stock(s: AlgoStock) -> dict:
    return {
        "id": s.id,
        "symbol": s.symbol,
        "security_id": s.security_id,
        "gap_pct": float(s.gap_pct) if s.gap_pct else None,
        "direction": s.direction,
        "prev_close": float(s.prev_close) if s.prev_close else None,
        "candle_high": float(s.candle_high) if s.candle_high else None,
        "candle_low": float(s.candle_low) if s.candle_low else None,
        "candle_close": float(s.candle_close) if s.candle_close else None,
        "buy_trigger": float(s.buy_trigger) if s.buy_trigger else None,
        "sell_trigger": float(s.sell_trigger) if s.sell_trigger else None,
        "entry_direction": s.entry_direction,
        "entry_price": float(s.entry_price) if s.entry_price else None,
        "exit_price": float(s.exit_price) if s.exit_price else None,
        "quantity": s.quantity,
        "pnl": float(s.pnl) if s.pnl else None,
        "status": s.status,
        "buy_order_id": s.buy_order_id,
        "sell_order_id": s.sell_order_id,
        "live_status": s.live_status,
        "live_entry_price": float(s.live_entry_price) if s.live_entry_price else None,
        "live_exit_price": float(s.live_exit_price) if s.live_exit_price else None,
        "source": s.source,
        "entry_time": s.entry_time.isoformat() if s.entry_time else None,
        "exit_time": s.exit_time.isoformat() if s.exit_time else None,
        "exit_reason": s.exit_reason,
    }


# Fields synced between MasterAlgoConfig and every AlgoStrategy row
MASTER_FIELDS = [
    "universe_id", "gap_min", "gap_max", "max_stocks_per_day", "live_scan_seconds",
    "min_price", "max_price", "min_volume", "min_turnover_cr", "exclude_be_series",
    "risk_per_trade", "entry_buffer_pct", "sl_pct", "entry_reference",
    "use_first_candle", "disable_shift", "gap_direction_bias", "boring_ratio",
    "entry_missed_cancel", "entry_missed_cancel_r", "sl_basis",
    "target_r", "trail_sl_steps", "tp_on_exchange", "tp_exchange_place_r",
    "tp_exchange_cancel_r", "reentry_mode", "max_reentry_attempts",
]


def _trail_objs(trail) -> list[dict]:
    """Trail steps as [{r_trigger, lock_r}] — the shape the master config form edits."""
    from app.services.algo_engine import parse_trail_steps
    return [{"r_trigger": a, "lock_r": b} for a, b in parse_trail_steps(trail)]


def _ser_master_config(cfg: MasterAlgoConfig) -> dict:
    """Serialize MasterAlgoConfig row to dict for frontend."""
    trail = cfg.trail_sl_steps
    if isinstance(trail, str):
        try:
            trail = json.loads(trail)
        except Exception:
            trail = []

    return {
        "universe_id":           cfg.universe_id,
        "gap_min":               float(cfg.gap_min) if cfg.gap_min is not None else 3.0,
        "gap_max":               float(cfg.gap_max) if cfg.gap_max is not None else 8.0,
        "max_stocks_per_day":    cfg.max_stocks_per_day or 5,
        "live_scan_seconds":     cfg.live_scan_seconds or 60,
        "min_price":             float(cfg.min_price) if cfg.min_price is not None else 50.0,
        "max_price":             float(cfg.max_price) if cfg.max_price is not None else 10000.0,
        "min_volume":            cfg.min_volume or 500000,
        "min_turnover_cr":       float(cfg.min_turnover_cr) if cfg.min_turnover_cr is not None else 10.0,
        "exclude_be_series":     bool(cfg.exclude_be_series),
        "risk_per_trade":        float(cfg.risk_per_trade) if cfg.risk_per_trade is not None else 400.0,
        "entry_buffer_pct":      float(cfg.entry_buffer_pct) if cfg.entry_buffer_pct is not None else 0.004,
        "sl_pct":                float(cfg.sl_pct) if cfg.sl_pct is not None else 0.004,
        "entry_reference":       cfg.entry_reference or "close",
        "use_first_candle":      bool(cfg.use_first_candle),
        "disable_shift":         bool(cfg.disable_shift),
        "gap_direction_bias":    bool(cfg.gap_direction_bias),
        "boring_ratio":          float(cfg.boring_ratio) if cfg.boring_ratio is not None else 0.35,
        "entry_missed_cancel":   bool(cfg.entry_missed_cancel),
        "entry_missed_cancel_r": float(cfg.entry_missed_cancel_r) if cfg.entry_missed_cancel_r is not None else 1.5,
        "sl_basis":              cfg.sl_basis or "trigger",
        "target_r":              float(cfg.target_r) if cfg.target_r is not None else 4.0,
        "trail_sl_steps":        _trail_objs(trail),
        "tp_on_exchange":        bool(cfg.tp_on_exchange),
        "tp_exchange_place_r":   float(cfg.tp_exchange_place_r) if cfg.tp_exchange_place_r is not None else 2.0,
        "tp_exchange_cancel_r":  float(cfg.tp_exchange_cancel_r) if cfg.tp_exchange_cancel_r is not None else 1.0,
        "reentry_mode":          cfg.reentry_mode or "both_sides",
        "max_reentry_attempts":  cfg.max_reentry_attempts or 0,
        "updated_at":            cfg.updated_at.isoformat() if cfg.updated_at else None,
    }


def _bootstrap_from_first_strategy(first: AlgoStrategy) -> dict:
    """Use first client AlgoStrategy as seed when master row doesn't exist yet."""
    trail = first.trail_sl_steps
    if isinstance(trail, str):
        try:
            trail = json.loads(trail)
        except Exception:
            trail = [[2.5, 0.0], [3.0, 0.5], [3.7, 2.0]]
    return {
        "universe_id":           first.universe_id,
        "gap_min":               float(first.gap_min) if first.gap_min is not None else 3.0,
        "gap_max":               float(first.gap_max) if first.gap_max is not None else 8.0,
        "max_stocks_per_day":    first.max_stocks_per_day or 5,
        "live_scan_seconds":     first.live_scan_seconds or 60,
        "min_price":             float(first.min_price) if first.min_price is not None else 50.0,
        "max_price":             float(first.max_price) if first.max_price is not None else 10000.0,
        "min_volume":            first.min_volume or 500000,
        "min_turnover_cr":       float(first.min_turnover_cr) if first.min_turnover_cr is not None else 10.0,
        "exclude_be_series":     bool(first.exclude_be_series),
        "risk_per_trade":        float(first.risk_per_trade) if first.risk_per_trade is not None else 400.0,
        "entry_buffer_pct":      float(first.entry_buffer_pct) if first.entry_buffer_pct is not None else 0.004,
        "sl_pct":                float(first.sl_pct) if first.sl_pct is not None else 0.004,
        "entry_reference":       first.entry_reference or "close",
        "use_first_candle":      bool(first.use_first_candle),
        "disable_shift":         bool(first.disable_shift),
        "gap_direction_bias":    bool(first.gap_direction_bias),
        "boring_ratio":          float(first.boring_ratio) if first.boring_ratio is not None else 0.35,
        "entry_missed_cancel":   bool(first.entry_missed_cancel),
        "entry_missed_cancel_r": float(first.entry_missed_cancel_r) if first.entry_missed_cancel_r is not None else 1.5,
        "sl_basis":              first.sl_basis or "trigger",
        "target_r":              float(first.target_r) if first.target_r is not None else 4.0,
        "trail_sl_steps":        _trail_objs(trail),
        "tp_on_exchange":        bool(first.tp_on_exchange),
        "tp_exchange_place_r":   float(first.tp_exchange_place_r) if first.tp_exchange_place_r is not None else 2.0,
        "tp_exchange_cancel_r":  float(first.tp_exchange_cancel_r) if first.tp_exchange_cancel_r is not None else 1.0,
        "reentry_mode":          first.reentry_mode or "both_sides",
        "max_reentry_attempts":  first.max_reentry_attempts or 0,
        "updated_at":            None,
    }


_ABSOLUTE_DEFAULTS = {
    "universe_id": None, "gap_min": 3.0, "gap_max": 8.0,
    "max_stocks_per_day": 5, "live_scan_seconds": 60,
    "min_price": 50.0, "max_price": 10000.0, "min_volume": 500000,
    "min_turnover_cr": 10.0, "exclude_be_series": False,
    "risk_per_trade": 400.0, "entry_buffer_pct": 0.004, "sl_pct": 0.004,
    "entry_reference": "close", "use_first_candle": True, "disable_shift": True,
    "gap_direction_bias": False, "boring_ratio": 0.35,
    "entry_missed_cancel": True, "entry_missed_cancel_r": 1.5,
    "sl_basis": "trigger", "target_r": 4.0,
    "trail_sl_steps": [[2.5, 0.0], [3.0, 0.5], [3.7, 2.0]],
    "tp_on_exchange": True, "tp_exchange_place_r": 2.0, "tp_exchange_cancel_r": 1.0,
    "reentry_mode": "both_sides", "max_reentry_attempts": 0,
    "updated_at": None,
}


# ── Master config endpoints ───────────────────────────────────────────────────

@router.get("/master-config")
def get_master_config(
    db: Session = Depends(get_db),
    _: User = Depends(require_master),
):
    """
    Returns the single master algo config (row id=1).
    If not yet set, bootstraps from first client's AlgoStrategy (or absolute defaults).
    """
    cfg = db.query(MasterAlgoConfig).filter(MasterAlgoConfig.id == 1).first()
    if cfg:
        return _ser_master_config(cfg)

    # Bootstrap from first client strategy
    first = db.query(AlgoStrategy).first()
    if first:
        return _bootstrap_from_first_strategy(first)

    return dict(_ABSOLUTE_DEFAULTS)


@router.put("/master-config")
def put_master_config(
    payload: dict,
    db: Session = Depends(get_db),
    _: User = Depends(require_master),
):
    """
    Save master algo config AND push all fields to every client's AlgoStrategy row.
    Returns {"ok": True, "pushed_to": N} where N = number of client rows updated.
    """
    # Upsert the master config row (always id=1)
    cfg = db.query(MasterAlgoConfig).filter(MasterAlgoConfig.id == 1).first()
    if not cfg:
        cfg = MasterAlgoConfig(id=1)
        db.add(cfg)

    for f in MASTER_FIELDS:
        if f not in payload:
            continue
        val = payload[f]
        # trail_sl_steps arrives as a list from frontend → serialize to JSON string
        if f == "trail_sl_steps":
            if isinstance(val, list):
                from app.services.algo_engine import parse_trail_steps
                val = json.dumps([list(t) for t in parse_trail_steps(val)])
        setattr(cfg, f, val)

    db.commit()
    db.refresh(cfg)

    # Push the same values to ALL client AlgoStrategy rows
    all_strategies = db.query(AlgoStrategy).all()
    for strat in all_strategies:
        for f in MASTER_FIELDS:
            if f not in payload:
                continue
            val = payload[f]
            if f == "trail_sl_steps":
                if isinstance(val, list):
                    from app.services.algo_engine import parse_trail_steps
                    val = json.dumps([list(t) for t in parse_trail_steps(val)])
            setattr(strat, f, val)
    db.commit()

    return {"ok": True, "pushed_to": len(all_strategies)}


# ── Strategy — client self ─────────────────────────────────────────────────────

@router.get("/strategy")
def get_my_strategy(
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user),
):
    profile = _profile(user, db)
    s = _get_or_create_strategy(profile.id, db)
    return AlgoStrategyResponse.from_orm_model(s)


@router.put("/strategy")
def update_my_strategy(
    payload: AlgoStrategyRequest,
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user),
):
    profile = _profile(user, db)
    s = _get_or_create_strategy(profile.id, db)
    was_active = bool(s.is_active)
    s = _apply_strategy(s, payload)
    _sync_from_master_if_newly_subscribed(s, was_active, db)
    profile.paper_trading = s.paper_trading      # keep the profile flag in step (engine uses the algo flag)
    db.commit()
    db.refresh(s)
    return AlgoStrategyResponse.from_orm_model(s)


@router.get("/strategy/defaults")
def get_defaults():
    """Returns default values with field labels — used to render the form."""
    return {
        "sections": [
            {
                "title": "Strategy Info",
                "fields": [
                    {"key": "name", "label": "Strategy name", "type": "text", "default": "WOI"},
                    {"key": "paper_trading", "label": "Paper trading (simulate only)", "type": "bool", "default": True},
                    {"key": "is_active", "label": "Strategy active", "type": "bool", "default": False},
                ],
            },
            {
                "title": "Scanner",
                "fields": [
                    {"key": "gap_min", "label": "Min gap %", "type": "number", "default": 3.0, "min": 0.1, "max": 20.0, "step": 0.5},
                    {"key": "gap_max", "label": "Max gap %", "type": "number", "default": 8.0, "min": 0.5, "max": 30.0, "step": 0.5},
                    {"key": "max_stocks_per_day", "label": "Max stocks per day", "type": "int", "default": 5, "min": 1, "max": 20},
                    {"key": "live_scan_seconds", "label": "Live scan window (seconds)", "type": "int", "default": 60, "min": 10, "max": 300},
                ],
            },
            {
                "title": "Risk",
                "fields": [
                    {"key": "risk_per_trade", "label": "Risk per trade (₹)", "type": "number", "default": 400.0, "min": 50, "max": 100000, "step": 50},
                ],
            },
            {
                "title": "Entry",
                "fields": [
                    {"key": "use_first_candle", "label": "Use first 1-min candle only (ignore boring filter)", "type": "bool", "default": True},
                    {"key": "entry_reference", "label": "Entry reference", "type": "select", "default": "close", "options": [{"value": "close", "label": "Close price ± buffer"}, {"value": "highlow", "label": "High/Low ± buffer"}]},
                    {"key": "entry_buffer_pct", "label": "Entry buffer %", "type": "percent", "default": 0.004, "min": 0.001, "max": 0.05, "step": 0.001},
                    {"key": "sl_pct", "label": "Stop loss %", "type": "percent", "default": 0.004, "min": 0.001, "max": 0.05, "step": 0.001},
                    {"key": "boring_ratio", "label": "Boring candle ratio (body/range ≤)", "type": "number", "default": 0.35, "min": 0.1, "max": 0.9, "step": 0.05},
                    {"key": "disable_shift", "label": "Lock entry levels (no dynamic shifting)", "type": "bool", "default": True},
                    {"key": "sl_basis", "label": "SL basis", "type": "select", "default": "trigger", "options": [{"value": "trigger", "label": "From trigger price"}, {"value": "fill", "label": "From actual fill price"}]},
                    {"key": "gap_direction_bias", "label": "Gap direction bias (enter only gap direction)", "type": "bool", "default": False},
                ],
            },
            {
                "title": "Missed Move Guard",
                "fields": [
                    {"key": "entry_missed_cancel", "label": "Cancel if missed move", "type": "bool", "default": True},
                    {"key": "entry_missed_cancel_r", "label": "Cancel after price moves (R multiples)", "type": "number", "default": 1.5, "min": 0.5, "max": 5.0, "step": 0.5},
                ],
            },
            {
                "title": "Target & Trailing SL",
                "fields": [
                    {"key": "target_r", "label": "Target (R multiples, e.g. 4 = 1:4)", "type": "number", "default": 4.0, "min": 1.0, "max": 20.0, "step": 0.5},
                    {"key": "trail_sl_steps", "label": "Trail SL steps [[trigger_R, lock_R], ...]", "type": "trail_steps", "default": [[2.5, 0.0], [3.0, 0.5], [3.7, 2.0]]},
                    {"key": "tp_on_exchange", "label": "Place TP on exchange (margin-saving)", "type": "bool", "default": True},
                    {"key": "tp_exchange_place_r", "label": "Place exchange TP at (R)", "type": "number", "default": 2.0, "min": 0.5, "max": 10.0, "step": 0.5},
                    {"key": "tp_exchange_cancel_r", "label": "Pull exchange TP below (R)", "type": "number", "default": 1.0, "min": 0.1, "max": 10.0, "step": 0.5},
                ],
            },
            {
                "title": "Re-entry",
                "fields": [
                    {"key": "max_reentry_attempts", "label": "Max re-entry attempts (0 = none)", "type": "int", "default": 0, "min": 0, "max": 3},
                    {"key": "reentry_mode", "label": "Re-entry mode", "type": "select", "default": "both_sides", "options": [{"value": "both_sides", "label": "Both sides (new OCO)"}, {"value": "same_side", "label": "Same side only"}]},
                ],
            },
        ]
    }


# ── Runs — client ─────────────────────────────────────────────────────────────

@router.get("/runs")
def get_my_runs(
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user),
):
    profile = _profile(user, db)
    runs = (
        db.query(AlgoRun)
        .filter(AlgoRun.client_profile_id == profile.id)
        .order_by(AlgoRun.run_date.desc())
        .limit(30)
        .all()
    )
    return [_ser_run(r) for r in runs]


@router.get("/runs/latest")
def get_latest_run(
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user),
):
    profile = _profile(user, db)
    run = (
        db.query(AlgoRun)
        .filter(AlgoRun.client_profile_id == profile.id)
        .order_by(AlgoRun.run_date.desc(), AlgoRun.created_at.desc())
        .first()
    )
    if not run:
        return {"status": "idle", "stocks": [], "log": "No runs yet"}
    return _ser_run(run)


@router.post("/runs/{run_id}/stocks")
def add_stock_to_run(
    run_id: str,
    payload: dict,
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user),
):
    """Manually add a stock to today's run."""
    profile = _profile(user, db)
    run = db.query(AlgoRun).filter(
        AlgoRun.id == run_id,
        AlgoRun.client_profile_id == profile.id
    ).first()
    if not run:
        raise HTTPException(status_code=404, detail="Run not found")

    symbol = (payload.get("symbol") or "").upper().strip()
    security_id = str(payload.get("security_id") or "")
    if not symbol or not security_id:
        raise HTTPException(status_code=400, detail="symbol and security_id required")

    stock = AlgoStock(
        run_id=run_id,
        client_profile_id=profile.id,
        symbol=symbol,
        security_id=security_id,
        source="manual",
        status="watching",
    )
    db.add(stock)
    run.stocks_selected = (run.stocks_selected or 0) + 1
    db.commit()
    db.refresh(stock)
    return _ser_stock(stock)


@router.delete("/runs/{run_id}/stocks/{stock_id}", status_code=204)
def remove_stock_from_run(
    run_id: str,
    stock_id: str,
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user),
):
    profile = _profile(user, db)
    stock = db.query(AlgoStock).filter(
        AlgoStock.id == stock_id,
        AlgoStock.run_id == run_id,
        AlgoStock.client_profile_id == profile.id,
    ).first()
    if stock:
        run = db.query(AlgoRun).filter(AlgoRun.id == run_id).first()
        if run:
            run.stocks_selected = max(0, (run.stocks_selected or 1) - 1)
        db.delete(stock)
        db.commit()


# ── Master — view all clients ─────────────────────────────────────────────────

@router.get("/all")
def get_all_strategies(
    db: Session = Depends(get_db),
    _: User = Depends(require_master),
):
    strategies = db.query(AlgoStrategy).all()
    return [AlgoStrategyResponse.from_orm_model(s) for s in strategies]


@router.put("/{client_profile_id}/strategy")
def update_client_strategy(
    client_profile_id: str,
    payload: AlgoStrategyRequest,
    db: Session = Depends(get_db),
    _: User = Depends(require_master),
):
    profile = db.query(ClientProfile).filter(ClientProfile.id == client_profile_id).first()
    if not profile:
        raise HTTPException(status_code=404, detail="Client not found")
    s = _get_or_create_strategy(client_profile_id, db)
    was_active = bool(s.is_active)
    s = _apply_strategy(s, payload, allow_multiplier=True)
    _sync_from_master_if_newly_subscribed(s, was_active, db)
    profile.paper_trading = s.paper_trading      # keep the profile flag in step (engine uses the algo flag)
    db.commit()
    db.refresh(s)
    return AlgoStrategyResponse.from_orm_model(s)


@router.get("/{client_profile_id}/runs")
def get_client_runs(
    client_profile_id: str,
    limit: int = 30,
    db: Session = Depends(get_db),
    _: User = Depends(require_master),
):
    runs = (
        db.query(AlgoRun)
        .filter(AlgoRun.client_profile_id == client_profile_id)
        .order_by(AlgoRun.run_date.desc())
        .limit(max(1, min(limit, 60)))
        .all()
    )
    return [_ser_run(r) for r in runs]


# ── Live positions (broker-style) ─────────────────────────────────────────────

async def _build_live(run: Optional[AlgoRun], db: Session) -> dict:
    """Live LTP / P&L snapshot for one run (shared by master and client views)."""
    from app.services.algo_engine import position_state
    from app.services.angel_ws import get_live_prices, is_ws_connected
    from app.services.angel_one import angel_fetch_ltp

    if not run:
        return {"run_status": "idle", "stocks": [], "open_pnl": 0, "closed_pnl": 0, "total_pnl": 0, "ws": is_ws_connected()}

    strategy = db.query(AlgoStrategy).filter(AlgoStrategy.client_profile_id == run.client_profile_id).first()
    from app.services.algo_engine import parse_trail_steps
    trail_steps = parse_trail_steps(strategy.trail_sl_steps) if strategy else []

    stocks = [s for s in (run.stocks or []) if s.status != "cancelled"]
    active = [s for s in stocks if s.status in ("watching", "entered")]
    sec_ids = list({str(s.security_id) for s in active})

    ltp_map = get_live_prices(sec_ids) if (sec_ids and is_ws_connected()) else {}
    if sec_ids and len(ltp_map) < len(sec_ids):
        try:
            from app.services.master_token import get_master_token
            jwt, api_key, cid = await get_master_token(db)
            rest = await angel_fetch_ltp(jwt, api_key, cid, sec_ids)
            for k, v in (rest or {}).items():
                ltp_map.setdefault(str(k), v)
        except Exception as e:
            print(f"[algo/live] REST LTP fallback failed: {e}")

    rows, open_pnl, closed_pnl = [], 0.0, 0.0
    for s in stocks:
        ltp = ltp_map.get(str(s.security_id))
        row = _ser_stock(s)
        row["ltp"] = ltp
        row["live"] = None
        buy_t, sell_t = float(s.buy_trigger or 0), float(s.sell_trigger or 0)
        if s.status == "watching" and ltp:
            row["to_buy_pct"]  = round((buy_t - ltp) / ltp * 100, 2) if buy_t else None
            row["to_sell_pct"] = round((ltp - sell_t) / ltp * 100, 2) if sell_t else None
        elif s.status == "entered" and ltp and strategy:
            st = position_state(s, ltp, strategy, trail_steps)
            row["live"] = st or None
            open_pnl += (st or {}).get("pnl", 0)
        elif s.status == "exited":
            closed_pnl += float(s.pnl or 0)
        rows.append(row)

    return {
        "run_status": run.status,
        "ws": is_ws_connected(),
        "server_time": datetime.now(timezone.utc).isoformat(),
        "stocks": rows,
        "open_pnl": round(open_pnl, 2),
        "closed_pnl": round(closed_pnl, 2),
        "total_pnl": round(open_pnl + closed_pnl, 2),
    }


@router.get("/live")
async def get_live_positions(
    db: Session = Depends(get_db),
    _: User = Depends(require_master),
):
    """Master view: today's earliest run (the master trade). Poll every 1-2s."""
    run = (
        db.query(AlgoRun)
        .filter(AlgoRun.run_date == date.today())
        .order_by(AlgoRun.created_at.asc())
        .first()
    )
    return await _build_live(run, db)


@router.get("/live/me")
async def get_my_live_positions(
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user),
):
    """Client view: the logged-in client's OWN run today (their qty, their P&L)."""
    profile = _profile(user, db)
    run = (
        db.query(AlgoRun)
        .filter(AlgoRun.client_profile_id == profile.id, AlgoRun.run_date == date.today())
        .order_by(AlgoRun.created_at.desc())
        .first()
    )
    return await _build_live(run, db)


# ── Manual trigger — master can force-start algo run ─────────────────────────

@router.post("/trigger-run")
async def trigger_algo_run(
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
    _: User = Depends(require_master),
):
    """
    Manually kick the engine.
      • before 9:16 AM IST → start today's full run
      • after  9:16 AM IST → restart MONITORING for today's open positions (a full re-run
        would overwrite the opening prices); anything that hit SL / target meanwhile is closed.
    Runs in background — returns immediately.
    """
    from app.core.engine_lock import is_engine_process, engine_url, internal_token

    # After the engine was split into its own service, this process usually does NOT
    # run the engine — forward the kick to the worker instead of starting a second one.
    if not is_engine_process():
        base = engine_url()
        if not base:
            raise HTTPException(
                status_code=503,
                detail="The engine runs in the worker service. Set ENGINE_URL on this "
                       "service to the worker's URL so this button can reach it.",
            )
        import httpx
        try:
            async with httpx.AsyncClient(timeout=10) as c:
                r = await c.post(f"{base}/engine/trigger",
                                 headers={"x-woi-internal": internal_token()})
        except Exception as e:
            raise HTTPException(status_code=502,
                                detail=f"could not reach the engine worker: {type(e).__name__}: {e}")
        if r.status_code >= 400:
            raise HTTPException(status_code=502,
                                detail=f"engine worker returned {r.status_code}: {r.text[:200]}")
        return {
            "message": "Engine kick forwarded to the worker service. Check the run log on this page.",
            "started_at": datetime.now(timezone.utc).isoformat(),
        }

    from app.services.algo_engine import trigger_or_resume
    background_tasks.add_task(trigger_or_resume)
    return {
        "message": "Engine kick requested (full run before 9:16 AM, monitoring restart after). Check the run log on this page.",
        "started_at": datetime.now(timezone.utc).isoformat(),
    }


@router.get("/engine/status")
async def get_engine_status(_: User = Depends(require_master)):
    """Is the engine alive? seconds since last monitor tick, WebSocket health, live orders in flight."""
    from app.core.engine_lock import is_engine_process, engine_url
    from app.services.algo_engine import engine_status

    # The counters live in the process that runs the engine, so when that is the
    # worker service, ask it rather than reporting this process's empty globals.
    if not is_engine_process() and engine_url():
        import httpx
        try:
            async with httpx.AsyncClient(timeout=6) as c:
                r = await c.get(f"{engine_url()}/engine/status")
            if r.status_code < 400:
                return {**r.json(), "source": "worker"}
        except Exception as e:
            return {"running": False, "source": "worker-unreachable",
                    "error": f"{type(e).__name__}: {e}"}
    return {**engine_status(), "source": "this-process"}


# ── Debug: price snapshot ─────────────────────────────────────────────────────

@router.get("/debug/snapshot")
def get_price_snapshot(
    date: Optional[str] = None,
    db: Session = Depends(get_db),
    _: User = Depends(require_master),
):
    """
    GET /api/algo/debug/snapshot?date=2026-09-10
    Returns the daily_price_snapshots table for a given date (default: today).
    Shows prev_close (8:45 AM), open_price (9:12:30), and computed gap_pct
    for all 501 universe stocks — visible without restarting the server.
    """
    from datetime import date as date_type
    from app.models.trading import DailyPriceSnapshot

    target = date_type.today()
    if date:
        try:
            target = date_type.fromisoformat(date)
        except ValueError:
            from fastapi import HTTPException
            raise HTTPException(400, "Invalid date format. Use YYYY-MM-DD")

    rows = (
        db.query(DailyPriceSnapshot)
        .filter(DailyPriceSnapshot.trade_date == target)
        .order_by(DailyPriceSnapshot.symbol)
        .all()
    )

    data = [
        {
            "security_id": r.security_id,
            "symbol":      r.symbol,
            "prev_close":  float(r.prev_close)  if r.prev_close  else None,
            "open_price":  float(r.open_price)  if r.open_price  else None,
            "gap_pct":     float(r.gap_pct)     if r.gap_pct     else None,
        }
        for r in rows
    ]

    # Summary stats
    with_prev  = sum(1 for d in data if d["prev_close"])
    with_open  = sum(1 for d in data if d["open_price"])
    with_gap   = sum(1 for d in data if d["gap_pct"] is not None)
    gap_3_8    = [d for d in data if d["gap_pct"] and 3.0 <= abs(d["gap_pct"]) <= 8.0]
    gap_above8 = [d for d in data if d["gap_pct"] and abs(d["gap_pct"]) > 8.0]

    return {
        "date":        target.isoformat(),
        "total_rows":  len(data),
        "prev_close_filled":  with_prev,
        "open_price_filled":  with_open,
        "gap_computed":       with_gap,
        "gap_3_8pct_count":   len(gap_3_8),
        "gap_above8pct_count":len(gap_above8),
        "gap_3_8_stocks":     sorted(gap_3_8, key=lambda x: abs(x["gap_pct"]), reverse=True),
        "all_stocks":         data,
    }
