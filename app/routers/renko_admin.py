"""
Strategy 2 (Renko, paper) — admin only.

  GET/PUT /api/renko/config   settings
  GET     /api/renko/today    today's run with live LTP / P&L and log
  GET     /api/renko/runs     previous days
"""
from datetime import date
import json

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from app.core.database import get_db
from app.core.security import require_master
from app.models.user import User
from app.models.renko import RenkoRun, RenkoTrade
from app.schemas.algo import TrailStep
from app.services import algo_engine as ae
from app.services.renko_engine import get_config, _strategy_of

router = APIRouter(prefix="/api/renko", tags=["renko"])


class RenkoConfigRequest(BaseModel):
    enabled: bool
    brick_pct: float = Field(ge=0.0005, le=0.05)
    sl_pct: float = Field(ge=0.001, le=0.05)
    target_r: float = Field(ge=0.5, le=20.0)
    risk_per_trade: float = Field(ge=50.0, le=100000.0)
    trail_sl_steps: list[TrailStep] = []


def _num(v):
    return float(v) if v is not None else None


def _ser_config(cfg) -> dict:
    return {
        "enabled": bool(cfg.enabled),
        "brick_pct": float(cfg.brick_pct),
        "sl_pct": float(cfg.sl_pct),
        "target_r": float(cfg.target_r),
        "risk_per_trade": float(cfg.risk_per_trade),
        "trail_sl_steps": [{"r_trigger": a, "lock_r": b} for a, b in ae.parse_trail_steps(cfg.trail_sl_steps)],
    }


def _ser_trade(t: RenkoTrade) -> dict:
    return {
        "id": t.id, "symbol": t.symbol, "rank": t.rank, "status": t.status, "exit_reason": t.exit_reason,
        "entry_direction": t.entry_direction, "quantity": t.quantity,
        "gap_bricks": t.gap_bricks, "candle_bricks": t.candle_bricks,
        **{f: _num(getattr(t, f)) for f in (
            "gap_pct", "prev_close", "open_price", "candle_close", "brick_size",
            "limit_price", "entry_price", "exit_price", "pnl")},
    }


def _ser_run(r: RenkoRun) -> dict:
    return {
        "id": r.id, "run_date": r.run_date.isoformat(), "status": r.status,
        "total_pnl": float(r.total_pnl or 0),
        "trades": [_ser_trade(t) for t in sorted(r.trades, key=lambda x: x.rank or 0)],
    }


@router.get("/config")
def read_config(db: Session = Depends(get_db), _: User = Depends(require_master)):
    return _ser_config(get_config(db))


@router.put("/config")
def save_config(payload: RenkoConfigRequest, db: Session = Depends(get_db), _: User = Depends(require_master)):
    cfg = get_config(db)
    for f in ("enabled", "brick_pct", "sl_pct", "target_r", "risk_per_trade"):
        setattr(cfg, f, getattr(payload, f))
    cfg.trail_sl_steps = json.dumps([[s.r_trigger, s.lock_r] for s in payload.trail_sl_steps])
    db.commit()
    db.refresh(cfg)
    return _ser_config(cfg)


@router.get("/today")
async def today(db: Session = Depends(get_db), _: User = Depends(require_master)):
    run = db.query(RenkoRun).filter(RenkoRun.run_date == date.today()).first()
    if not run:
        return {"run": None}
    data = _ser_run(run)
    data["log"] = run.log or ""

    open_sids = list({t.security_id for t in run.trades if t.status in ("pending", "entered")})
    ltp_map = {}
    if open_sids:
        from app.services.angel_ws import get_live_prices, is_ws_connected
        from app.services.angel_one import angel_fetch_ltp
        from app.services.master_token import get_master_token
        ltp_map = get_live_prices(open_sids) if is_ws_connected() else {}
        missing = [s for s in open_sids if s not in ltp_map]
        if missing:
            try:
                jwt, api_key, cid = await get_master_token(db)
                for k, v in (await angel_fetch_ltp(jwt, api_key, cid, missing) or {}).items():
                    ltp_map.setdefault(str(k), v)
            except Exception as e:
                print(f"[renko/today] REST LTP failed: {e}")

    by_id = {t.id: t for t in run.trades}
    strat = _strategy_of(run) if run.sl_pct is not None else None
    open_pnl = 0.0
    for row in data["trades"]:
        t = by_id[row["id"]]
        row["ltp"] = ltp_map.get(t.security_id)
        row["live"] = None
        if t.status == "entered" and row["ltp"] and strat:
            row["live"] = ae.position_state(t, row["ltp"], strat, strat.trail) or None
            open_pnl += (row["live"] or {}).get("pnl", 0)
    data["open_pnl"] = round(open_pnl, 2)
    return {"run": data}


@router.get("/runs")
def runs(limit: int = 30, db: Session = Depends(get_db), _: User = Depends(require_master)):
    rows = db.query(RenkoRun).order_by(RenkoRun.run_date.desc()).limit(max(1, min(limit, 90))).all()
    return [_ser_run(r) for r in rows]
