"""
Crypto Swing Detector
Listens to Binance WebSocket (!miniTicker@arr)
และยิง webhook เข้า n8n เมื่อพบ swing เกิน threshold
"""

import asyncio
import json
import logging
import os
import signal
import sys
import time
from collections import defaultdict
from pathlib import Path

import httpx
import websockets
from websockets.exceptions import ConnectionClosedError, ConnectionClosedOK

# ─── Config จาก environment (inject โดย ConfigMap) ───────────────────────────
N8N_WEBHOOK_URL = os.environ["N8N_WEBHOOK_URL"]
SWING_THRESHOLD = float(os.getenv("SWING_THRESHOLD", "10"))
WINDOW_SEC      = int(os.getenv("WINDOW_SEC", "300"))
MIN_VOLUME_USDT = float(os.getenv("MIN_VOLUME_USDT", "5000000"))
QUOTE_ASSET     = os.getenv("QUOTE_ASSET", "USDT")
BINANCE_WS_URL  = os.getenv("BINANCE_WS_URL", "wss://stream.binance.com:9443/ws/!miniTicker@arr")
LOG_LEVEL       = os.getenv("LOG_LEVEL", "INFO").upper()

# ─── Liveness heartbeat file (k8s livenessProbe ใช้ exec check) ──────────────
HEALTHY_FILE = Path("/tmp/healthy")

# ─── Logging ──────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %Human:%M:%S",
    stream=sys.stdout,
)
log = logging.getLogger("swing-detector")

# ─── State ────────────────────────────────────────────────────────────────────
price_history: dict[str, list[tuple[float, float]]] = defaultdict(list)
# cooldown กัน alert ซ้ำต่อเหรียญ (key: symbol, value: unix timestamp ที่ alert ล่าสุด)
last_alert: dict[str, float] = {}
ALERT_COOLDOWN_SEC = WINDOW_SEC  # alert ซ้ำได้หลัง 1 window


# ─── Webhook ──────────────────────────────────────────────────────────────────
async def fire_webhook(payload: dict) -> None:
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            resp = await client.post(N8N_WEBHOOK_URL, json=payload)
            log.info(f"Webhook fired for {payload['symbol']} → HTTP {resp.status_code}")
    except Exception as e:
        log.error(f"Webhook failed for {payload['symbol']}: {e}")


# ─── Core detector ────────────────────────────────────────────────────────────
async def process_tickers(tickers: list[dict]) -> None:
    now = time.monotonic()

    for t in tickers:
        sym    = t.get("s", "")
        volume = float(t.get("q", 0))  # 24h quote volume (USDT)

        # กรองเฉพาะ USDT pairs และ volume พอ
        if not sym.endswith(QUOTE_ASSET):
            continue
        if volume < MIN_VOLUME_USDT:
            continue

        price = float(t["c"])
        hist  = price_history[sym]
        hist.append((now, price))

        # ตัด history เก่ากว่า window ออก
        cutoff = now - WINDOW_SEC
        while hist and hist[0][0] < cutoff:
            hist.pop(0)

        # ต้องมีข้อมูลพอ (อย่างน้อย 5 ticks)
        if len(hist) < 5:
            continue

        oldest_price = hist[0][1]
        change_pct   = (price - oldest_price) / oldest_price * 100

        if abs(change_pct) < SWING_THRESHOLD:
            continue

        # Cooldown check
        last = last_alert.get(sym, 0)
        if now - last < ALERT_COOLDOWN_SEC:
            continue

        last_alert[sym] = now
        direction = "PUMP" if change_pct > 0 else "DUMP"
        emoji     = "🚀" if change_pct > 0 else "💥"

        log.warning(f"{emoji} SWING DETECTED: {sym} {change_pct:+.2f}% in {WINDOW_SEC}s | vol={volume/1e6:.1f}M USDT")

        payload = {
            "symbol":      sym,
            "price":       price,
            "change_pct":  round(change_pct, 2),
            "direction":   direction,
            "emoji":       emoji,
            "volume_usdt": round(volume),
            "window_sec":  WINDOW_SEC,
            "threshold":   SWING_THRESHOLD,
        }

        # ยิง webhook แบบ non-blocking
        asyncio.create_task(fire_webhook(payload))

        # reset history หลัง alert (กัน spam)
        price_history[sym].clear()


# ─── WebSocket listener with auto-reconnect ───────────────────────────────────
async def listen() -> None:
    reconnect_delay = 5  # วินาที
    max_delay       = 60

    while True:
        try:
            log.info(f"Connecting to Binance WebSocket: {BINANCE_WS_URL}")
            async with websockets.connect(
                BINANCE_WS_URL,
                ping_interval=20,
                ping_timeout=30,
                close_timeout=10,
            ) as ws:
                reconnect_delay = 5  # reset หลัง connect สำเร็จ
                HEALTHY_FILE.touch()  # บอก k8s ว่า healthy
                log.info("Connected ✅ — monitoring started")

                async for raw in ws:
                    tickers = json.loads(raw)
                    if isinstance(tickers, list):
                        await process_tickers(tickers)
                    # อัพเดท heartbeat ทุก message
                    HEALTHY_FILE.touch()

        except (ConnectionClosedOK, ConnectionClosedError) as e:
            log.warning(f"WebSocket closed: {e} — reconnecting in {reconnect_delay}s")
        except Exception as e:
            log.error(f"Unexpected error: {e} — reconnecting in {reconnect_delay}s")

        HEALTHY_FILE.unlink(missing_ok=True)  # mark unhealthy ระหว่าง reconnect
        await asyncio.sleep(reconnect_delay)
        reconnect_delay = min(reconnect_delay * 2, max_delay)  # exponential backoff


# ─── Graceful shutdown ────────────────────────────────────────────────────────
def handle_shutdown(sig, frame):
    log.info(f"Received signal {sig} — shutting down gracefully")
    HEALTHY_FILE.unlink(missing_ok=True)
    sys.exit(0)


# ─── Entrypoint ───────────────────────────────────────────────────────────────
if __name__ == "__main__":
    signal.signal(signal.SIGTERM, handle_shutdown)
    signal.signal(signal.SIGINT, handle_shutdown)

    log.info("=== Swing Detector Starting ===")
    log.info(f"  Threshold : {SWING_THRESHOLD}%")
    log.info(f"  Window    : {WINDOW_SEC}s ({WINDOW_SEC//60} min)")
    log.info(f"  Min Vol   : {MIN_VOLUME_USDT/1e6:.0f}M USDT")
    log.info(f"  Webhook   : {N8N_WEBHOOK_URL}")

    asyncio.run(listen())
