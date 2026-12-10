import asyncio
import logging
import os
import random
import time
from pathlib import Path

from aiograpi import Client
from aiograpi.exceptions import LoginRequired, RateLimitError, ClientError

# ── Config ────────────────────────────────────────────────────
RAW_COOKIE = os.environ["IG_COOKIE"]
OWNER_USERNAME = os.environ["OWNER"].strip().lstrip("@").lower()
PREFIX = "^"
SESSION_FILE = Path("session.json")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("ig-bot")

# Adaptive polling windows
IDLE_MIN, IDLE_MAX = 20, 40          # safe idle interval
ACTIVE_MIN, ACTIVE_MAX = 5, 10       # fast interval after a command
ACTIVE_WINDOW = 60                   # stay fast for 60s after last command


def jittered_backoff(attempt: int, base: float = 2.0, cap: float = 300.0) -> float:
    delay = min(cap, base * (2 ** attempt))
    return delay + random.uniform(0, delay * 0.25)


def extract_sessionid(raw: str) -> str:
    raw = raw.strip().strip('"').strip("'")
    if "sessionid=" in raw:
        for part in raw.replace("\n", "").replace("\r", "").split(";"):
            if "sessionid=" in part:
                return part.split("sessionid=", 1)[1].strip()
    return raw


# ── Bootstrap ────────────────────────────────────────────────
async def bootstrap_client() -> Client:
    cl = Client()
    if SESSION_FILE.exists():
        log.info("Loading persisted session")
        cl.load_settings(SESSION_FILE)
        try:
            await cl.get_timeline_feed()
            log.info("Persisted session valid")
            return cl
        except LoginRequired:
            log.warning("Session rejected. Re-seeding.")
            SESSION_FILE.unlink()

    log.info("Seeding session from IG_COOKIE")
    ok = await cl.login_by_sessionid(extract_sessionid(RAW_COOKIE))
    if not ok:
        raise RuntimeError("IG_COOKIE rejected by Instagram.")
    cl.dump_settings(SESSION_FILE)
    log.info("Session persisted")
    return cl


async def resolve_owner_id(cl: Client) -> int:
    for attempt in range(6):
        try:
            user = await cl.user_info_by_username(OWNER_USERNAME)
            log.info("Owner @%s -> %s", OWNER_USERNAME, user.pk)
            return user.pk
        except Exception as e:
            await asyncio.sleep(jittered_backoff(attempt))
            log.warning("Owner resolve attempt %d failed: %s", attempt + 1, e)
    raise RuntimeError("Cannot resolve owner")


# ── Commands ─────────────────────────────────────────────────
ALLOWED = {"ping", "say", "id", "help"}


def parse_command(text: str):
    if not text.startswith(PREFIX):
        return None, ""
    body = text[len(PREFIX):].strip()
    if not body:
        return None, ""
    parts = body.split(" ", 1)
    cmd = parts[0].lower()
    if cmd not in ALLOWED:
        return None, ""
    return cmd, parts[1].strip() if len(parts) > 1 else ""


async def handle_command(cl: Client, thread_id: int, raw_text: str):
    cmd, args = parse_command(raw_text)
    if not cmd:
        return
    log.info("Executing '%s' in %s", cmd, thread_id)

    async def send(text: str):
        for attempt in range(3):
            try:
                t0 = time.time()
                await cl.direct_send(text, thread_ids=[thread_id])
                log.info("Reply sent in %.2fs: %s", time.time() - t0, text[:60])
                return
            except RateLimitError as e:
                wait = jittered_backoff(attempt, base=10.0, cap=300.0)
                log.warning("Rate limited: %s", e)
                await asyncio.sleep(wait)
            except ClientError as e:
                if "4415001" in str(e) or "contribution" in str(e).lower():
                    raise RuntimeError("Anti-abuse flag (4415001). Stopping.")
                await asyncio.sleep(jittered_backoff(attempt))
                log.warning("Send error: %s", e)
        log.error("Failed to send to %s", thread_id)

    if cmd == "ping":
        await send("online.")
    elif cmd == "say":
        if not args:
            await send("usage: ^say <message>")
        elif len(args) > 500:
            await send("too long (max 500 chars)")
        else:
            await send(args)
    elif cmd == "id":
        await send(f"thread: {thread_id}")
    elif cmd == "help":
        await send("^ping | ^say <msg> | ^id | ^help")


# ── Adaptive Poller ─────────────────────────────────────────
class AdaptivePoller:
    def __init__(self):
        self.last_activity = 0.0
        self.initialized = False

    def mark_active(self):
        self.last_activity = time.time()

    def next_sleep(self) -> float:
        if (time.time() - self.last_activity) < ACTIVE_WINDOW:
            return random.uniform(ACTIVE_MIN, ACTIVE_MAX)
        return random.uniform(IDLE_MIN, IDLE_MAX)


async def run_poller(cl: Client, owner_id: int, poller: AdaptivePoller):
    seen: set[str] = set()
    error_streak = 0

    while True:
        try:
            # Lighter payload = faster response = fewer flags
            threads = await cl.direct_threads(amount=5)
            error_streak = 0

            for thread in threads:
                tid = thread.id
                for msg in reversed(thread.messages):
                    if msg.id in seen:
                        continue
                    seen.add(msg.id)
                    if not poller.initialized:
                        continue
                    if (
                        msg.user_id == owner_id
                        and isinstance(msg.text, str)
                        and msg.text.startswith(PREFIX)
                    ):
                        log.info("Command caught: %s", msg.text)
                        poller.mark_active()
                        await handle_command(cl, tid, msg.text)

            if not poller.initialized:
                poller.initialized = True
                log.info("Bot online. Owner=%s. Fast path armed.", owner_id)

            if len(seen) > 3000:
                seen = set(list(seen)[-1500:])

        except LoginRequired:
            raise
        except RateLimitError as e:
            wait = jittered_backoff(error_streak, base=15.0, cap=600.0)
            log.warning("Rate limited: %s -- sleeping %.0fs", e, wait)
            await asyncio.sleep(wait)
            error_streak += 1
            continue
        except Exception as e:
            wait = jittered_backoff(error_streak)
            log.error("Poll error (%d): %s -- retry %.1fs", error_streak + 1, e, wait)
            await asyncio.sleep(wait)
            error_streak += 1
            continue

        await asyncio.sleep(poller.next_sleep())


# ── Main ────────────────────────────────────────────────────
async def main():
    cl = await bootstrap_client()
    owner_id = await resolve_owner_id(cl)
    await run_poller(cl, owner_id, AdaptivePoller())


if __name__ == "__main__":
    asyncio.run(main())
