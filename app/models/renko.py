"""
app/models/renko.py — tables for Strategy 2 (Renko).

Strategy 2 is admin-only and PAPER only. It has its own tables so nothing in
Strategy 1 (client runs, live orders, daily P&L) can ever pick up its trades.
"""
import uuid
from sqlalchemy import (
    Column, String, Boolean, Integer, Numeric,
    DateTime, Date, ForeignKey, Text, func,
)
from sqlalchemy.orm import relationship
from app.core.database import Base


class RenkoConfig(Base):
    """Single row (id=1). Stock filters are NOT here — they come from the master algo config."""
    __tablename__ = "renko_config"

    id             = Column(Integer, primary_key=True, default=1)
    enabled        = Column(Boolean, default=False)
    brick_pct      = Column(Numeric(6, 4), default=0.005)    # brick size = opening price × brick_pct
    sl_pct         = Column(Numeric(6, 4), default=0.004)
    target_r       = Column(Numeric(5, 2), default=4.0)      # reward : risk
    trail_sl_steps = Column(Text, default='[[2.5,0.0],[3.0,0.5],[3.7,2.0]]')
    risk_per_trade = Column(Numeric(10, 2), default=400.0)
    updated_at     = Column(DateTime(timezone=True), onupdate=func.now(), server_default=func.now())


class RenkoRun(Base):
    """One per trading day. The settings are copied here at 9:16 so a mid-day edit can't move open trades."""
    __tablename__ = "renko_runs"

    id             = Column(String, primary_key=True, default=lambda: str(uuid.uuid4()))
    run_date       = Column(Date, nullable=False, unique=True, index=True)
    status         = Column(String, default="selecting")   # selecting → selected → running → done | skipped
    candidates     = Column(Text, default="[]")            # ranked stock list (JSON)
    max_stocks     = Column(Integer, default=5)
    brick_pct      = Column(Numeric(6, 4), nullable=True)
    sl_pct         = Column(Numeric(6, 4), nullable=True)
    target_r       = Column(Numeric(5, 2), nullable=True)
    trail_sl_steps = Column(Text, nullable=True)
    risk_per_trade = Column(Numeric(10, 2), nullable=True)
    total_pnl      = Column(Numeric(12, 2), default=0)
    log            = Column(Text, default="")
    started_at     = Column(DateTime(timezone=True), server_default=func.now())
    finished_at    = Column(DateTime(timezone=True), nullable=True)


class RenkoTrade(Base):
    __tablename__ = "renko_trades"

    id              = Column(String, primary_key=True, default=lambda: str(uuid.uuid4()))
    run_id          = Column(String, ForeignKey("renko_runs.id", ondelete="CASCADE"), nullable=False, index=True)
    symbol          = Column(String, nullable=False)
    security_id     = Column(String, nullable=False)
    rank            = Column(Integer, default=0)
    gap_pct         = Column(Numeric(6, 2), nullable=True)
    prev_close      = Column(Numeric(10, 2), nullable=True)
    open_price      = Column(Numeric(10, 2), nullable=True)
    candle_close    = Column(Numeric(10, 2), nullable=True)
    brick_size      = Column(Numeric(12, 4), nullable=True)
    gap_bricks      = Column(Integer, nullable=True)        # signed: + up, − down (prev close → open)
    candle_bricks   = Column(Integer, nullable=True)        # signed: open → 9:15 close
    entry_direction = Column(String, nullable=True)
    limit_price     = Column(Numeric(10, 2), nullable=True)
    entry_price     = Column(Numeric(10, 2), nullable=True)
    exit_price      = Column(Numeric(10, 2), nullable=True)
    peak_price      = Column(Numeric(10, 2), nullable=True)
    quantity        = Column(Integer, nullable=True)
    pnl             = Column(Numeric(12, 2), nullable=True)
    status          = Column(String, default="pending")     # pending → entered → exited | cancelled
    exit_reason     = Column(String, nullable=True)
    entry_time      = Column(DateTime(timezone=True), nullable=True)
    exit_time       = Column(DateTime(timezone=True), nullable=True)
    created_at      = Column(DateTime(timezone=True), server_default=func.now())

    run = relationship("RenkoRun", backref="trades")
