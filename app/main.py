import asyncio
from datetime import datetime, timezone, timedelta
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from contextlib import asynccontextmanager

from app.core.config import get_settings
from app.core.database import create_tables, EngineSessionLocal
from app.core.engine_lock import acquire_engine_lock, run_engine_requested
from app.core.bootstrap import create_master_if_needed
from app.routers import auth, clients, credentials, trading, algo, market
from app.routers import master_account, universe, algo_stats, renko_admin
from app.services.token_manager import scheduled_morning_refresh
from app.services.algo_engine import (
    run_daily_algo, cleanup_old_snapshots, engine_watchdog, catchup_run_if_needed,
)
from app.services.scrip_downloader import download_and_update
from app.services.token_manager import token_keeper
from app.services.renko_engine import renko_scheduler

settings = get_settings()
_client_token_task = None
IST = timezone(timedelta(hours=5, minutes=30))


async def morning_scheduler():
    """
    Every weekday at 8:00 AM IST:
      1. Clean up yesterday's price snapshots from DB
      2. Download + update scrip master
      3. Refresh all client Dhan tokens
    Then at 8:45 AM IST:
      4. Run daily algo (Step 1: prev close fetch + DB save)
    """
    while True:
        now_ist = datetime.now(IST)

        # Next 8:00 AM IST weekday
        target_8 = now_ist.replace(hour=8, minute=0, second=0, microsecond=0)
        if now_ist >= target_8:
            target_8 += timedelta(days=1)
        while target_8.weekday() >= 5:
            target_8 += timedelta(days=1)

        wait_secs = (target_8 - now_ist).total_seconds()
        print(f"[scheduler] Next morning tasks in {wait_secs/3600:.1f}h "
              f"(at {target_8.strftime('%Y-%m-%d %H:%M IST')})")
        await asyncio.sleep(wait_secs)

        print(f"[scheduler] === 8:00 AM tasks starting {target_8.strftime('%Y-%m-%d')} ===")

        # 1. Clean up old price snapshots BEFORE new fetch
        db = EngineSessionLocal()
        try:
            cleanup_old_snapshots(db)
        except Exception as e:
            print(f"[scheduler] Snapshot cleanup error: {e}")
        finally:
            db.close()

        # 2. Update scrip master
        db = EngineSessionLocal()
        try:
            result = await asyncio.wait_for(download_and_update(db), timeout=600)
            print(f"[scheduler] Scrip master: {result.get('total_downloaded',0)} stocks updated")
        except Exception as e:
            print(f"[scheduler] Scrip master error: {e}")
        finally:
            db.close()

        # 3. Refresh master data token (market data account) with retry
        from app.services.master_token import refresh_master_token_now
        master_refreshed = False
        for attempt in range(1, 7):   # retry up to 6 times, 1 min apart
            db = EngineSessionLocal()
            try:
                _res = await refresh_master_token_now(db)   # returns (jwt, api_key, client_id)
                cid  = _res[-1]
                print(f"[scheduler] ✓ Master data token refreshed (client_id: {cid})")
                master_refreshed = True
                break
            except Exception as e:
                print(f"[scheduler] Master token attempt {attempt} failed: {e}")
                if attempt < 6:
                    print(f"[scheduler] Retrying master token in 1 min...")
                    await asyncio.sleep(60)
            finally:
                db.close()

        if not master_refreshed:
            print("[scheduler] WARNING: Master token refresh failed after 6 attempts")

        # 4. Dhan client tokens (order placement) run in the BACKGROUND — they retry for up to an hour
        #    when a client's login fails and must never hold up the 8:45 algo start.
        async def _client_tokens_bg():
            try:
                await scheduled_morning_refresh(EngineSessionLocal)
                print("[scheduler] ✓ Dhan client tokens refreshed")
            except Exception as e:
                print(f"[scheduler] Dhan client token refresh error: {e}")
        global _client_token_task
        _client_token_task = asyncio.create_task(_client_tokens_bg())

        # 5. Wait until 8:45 AM then launch algo
        now_ist    = datetime.now(IST)
        target_845 = now_ist.replace(hour=8, minute=45, second=0, microsecond=0)
        if now_ist < target_845:
            wait = (target_845 - now_ist).total_seconds()
            print(f"[scheduler] Waiting {wait:.0f}s until 8:45 AM for algo...")
            await asyncio.sleep(wait)

        print(f"[scheduler] === 8:45 AM algo run starting ===")
        try:
            from app.services.algo_engine import todays_run_exists
            if await asyncio.to_thread(todays_run_exists):
                print("[scheduler] Today's run already exists (started by guard/catch-up) — not starting another")
            else:
                await run_daily_algo()
        except Exception as e:
            print(f"[scheduler] Algo run error: {e}")


def start_engine_tasks() -> list:
    """
    Start every background task that makes up the trading engine.

    Called by app.worker (always) and by app.main (only when RUN_ENGINE=1).
    The caller must already hold the engine lock.
    """
    # If we restarted mid-session, resume watching open positions (SL / target / trail)
    async def _resume_after_boot():
        await asyncio.sleep(5)
        from app.services.algo_engine import resume_monitoring_if_needed
        await resume_monitoring_if_needed()

    # Safety nets: restart monitoring if the engine ever dies mid-session, and start today's
    # run if the server (re)booted after the 8:00 scheduler slot but before the opening scan.
    from app.services.algo_engine import algo_start_guard

    tasks = [
        asyncio.create_task(morning_scheduler()),
        asyncio.create_task(_resume_after_boot()),
        asyncio.create_task(engine_watchdog()),
        asyncio.create_task(catchup_run_if_needed()),
        asyncio.create_task(token_keeper(EngineSessionLocal)),
        asyncio.create_task(algo_start_guard()),
        asyncio.create_task(renko_scheduler()),
    ]
    print("[engine] Tasks started — morning scheduler (8:00 cleanup+scrip+tokens, 8:45 algo), "
          "resume, watchdog, catch-up, token keeper, start guard")
    return tasks


async def stop_engine_tasks(tasks: list):
    for t in tasks:
        t.cancel()
        try:
            await t
        except asyncio.CancelledError:
            pass


@asynccontextmanager
async def lifespan(app: FastAPI):
    create_tables()
    create_master_if_needed()

    # The engine normally lives in its own service (app.worker). This one serves the API.
    # RUN_ENGINE=1 brings it back into this process — for local development, or to roll
    # the split back without redeploying the worker.
    tasks: list = []
    role_task = None
    if run_engine_requested():
        # During a Railway deploy the OLD container still holds the engine lock for a while.
        # Keep trying (every 10 s) instead of giving up once — otherwise, when the old
        # container stops, nobody runs the engine (that silently skipped the 8:00 / 8:45 jobs).
        async def _take_engine_role():
            attempt = 0
            while True:
                if await asyncio.to_thread(acquire_engine_lock):
                    tasks.extend(start_engine_tasks())
                    print("[startup] RUN_ENGINE=1 and engine lock held — the engine runs in THIS process")
                    return
                if attempt == 0:
                    print("[startup] RUN_ENGINE=1 but another process holds the engine lock — "
                          "retrying every 10 s until it is released")
                attempt += 1
                await asyncio.sleep(10)
        role_task = asyncio.create_task(_take_engine_role())
    else:
        print("[startup] API only — the engine runs in the worker service (uvicorn app.worker:app)")

    yield

    if role_task is not None and not role_task.done():
        role_task.cancel()
    await stop_engine_tasks(tasks)


app = FastAPI(
    title="WealthOcean Trading API",
    description="Algo trading platform — Dhan broker + WOI strategy",
    version="1.4.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.origins_list,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(auth.router)
app.include_router(clients.router)
app.include_router(credentials.router)
app.include_router(trading.router)
app.include_router(algo.router)
app.include_router(master_account.router)
app.include_router(universe.router)
app.include_router(algo_stats.router)
app.include_router(market.router)
app.include_router(renko_admin.router)

# ── Market Watch (candle verification tool) ───────────────────────────────────
from app.routers.market_watch import router as market_watch_router
app.include_router(market_watch_router)


@app.get("/", tags=["health"])
def root():
    return {"status": "ok", "service": "WealthOcean Trading API", "version": "1.4.0"}


@app.get("/health", tags=["health"])
def health():
    return {"status": "healthy"}
