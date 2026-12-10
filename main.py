import asyncio
import logging
import os
import random
import re
from pathlib import Path

from aiograpi import Client
from aiograpi.exceptions import (
    ChallengeRequired,
    LoginRequired,
    RateLimitError,
    ClientError,
)

# ── Configuration ──────────────────────────────────────────────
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


# ── Helpers ────────────────────────────────────────────────────
def jittered_backoff(attempt: int, base: float = 2.0, cap: float = 300.0) -> float:
    delay = min(cap, base * (2 ** attempt))
    return delay + random.uniform(0, delay * 0.25)


def extract_sessionid(raw: str) -> str:
    """Accept a bare sessionid or a full Cookie header string."""
    raw = raw.strip().strip('"').strip("'")
    if "sessionid=" in raw:
        for part in raw.replace("\n", "").replace("\r", "").split(";"):
            if "sessionid=" in part:
                return part.split("sessionid=", 1)[1].strip()
    return raw


# ── Session Bootstrap ─────────────────────────────────────────
async def bootstrap_client() -> Client:
    """
    Load the persisted session if it exists. Otherwise seed from IG_COOKIE once,
    then persist immediately. The raw cookie is only ever used as a seed.
    """
    cl = Client()

    # Case 1: A stable session file already exists
    if SESSION_FILE.exists():
        log.info("Loading persisted session from %s", SESSION_FILE)
        cl.load_settings(SESSION_FILE)
        try:
            await cl.get_timeline_feed()  # lightweight validation
            log.info("Persisted session is valid.")
            return cl
        except LoginRequired:
            log.warning("Persisted session rejected. Re-seeding from IG_COOKIE.")
            SESSION_FILE.unlink()

    # Case 2: First boot (or stale session) — seed from cookie
    sessionid = extract_sessionid(RAW_COOKIE)
    log.info("Seeding session from IG_COOKIE (first boot or recovery).")

    ok = await cl.login_by_sessionid(sessionid)
    if not ok:
        raise RuntimeError(
            "IG_COOKIE was rejected by the private mobile API. "
            "Refresh the cookie from a real browser session and redeploy."
        )

    cl.dump_settings(SESSION_FILE)
    log.info("Session seeded and persisted to %s", SESSION_FILE)
    return cl


# ── Owner Resolution ─────────────────────────────────────────
async def resolve_owner_id(cl: Client) -> int:
    for attempt in range(6):
        try:
            user = await cl.user_info_by_username(OWNER_USERNAME)
            log.info("Resolved owner @%s → ID %s", OWNER_USERNAME, user.pk)
            return user.pk
        except Exception as e:
            wait = jittered_backoff(attempt)
            log.warning(
                "Owner resolution failed (attempt %d): %s — retrying in %.1fs",
                attempt + 1, e, wait,
            )
            await asyncio.sleep(wait)
    raise RuntimeError(
        f"Could not resolve owner @{OWNER_USERNAME} after 6 attempts."
    )


# ── Command Execution ────────────────────────────────────────
ALLOWED_COMMANDS = {"ping", "say", "id", "help"}


def parse_command(raw_text: str) -> tuple[str | None, str]:
    if not raw_text.startswith(PREFIX):
        return None, ""
    body = raw_text[len(PREFIX):].strip()
    if not body:
        return None, ""
    parts = body.split(" ", 1)
    cmd = parts[0].lower()
    if cmd not in ALLOWED_COMMANDS:
        return None, ""
    args = parts[1].strip() if len(parts) > 1 else ""
    return cmd, args


async def handle_command(cl: Client, thread_id: int, raw_text: str, rt=None):
    cmd, args = parse_command(raw_text)
    if not cmd:
        return

    log.info("Executing command '%s' in thread %s", cmd, thread_id)

    async def send(text: str):
        # Prefer MQTT direct send when the realtime client is available.
        if rt is not None:
            try:
                await rt.direct_send_text(thread_id, text)
                log.info("Sent via MQTT to thread %s: %s", thread_id, text[:80])
                return
            except Exception as e:
                log.warning("MQTT send failed, falling back to REST: %s", e)

        for attempt in range(3):
            try:
                await cl.direct_send(text, thread_ids=[thread_id])
                log.info("Sent via REST to thread %s: %s", thread_id, text[:80])
                return
            except RateLimitError as e:
                wait = jittered_backoff(attempt, base=10.0, cap=300.0)
                log.warning("Rate limited (attempt %d): %s — waiting %.1fs",
                            attempt + 1, e, wait)
                await asyncio.sleep(wait)
            except ClientError as e:
                if "4415001" in str(e) or "contribution" in str(e).lower():
                    raise RuntimeError(
                        "Instagram anti-abuse flag detected (4415001). "
                        "Session is compromised. Stopping."
                    ) from e
                wait = jittered_backoff(attempt)
                log.warning("Send error (attempt %d): %s — retrying in %.1fs",
                            attempt + 1, e, wait)
                await asyncio.sleep(wait)

    if cmd == "ping":
        await send("online.")
    elif cmd == "say":
        if not args:
            await send("usage: ^say <message>")
            return
        if len(args) > 500:
            await send("message too long (max 500 chars).")
            return
        await send(args)
    elif cmd == "id":
        await send(f"thread: {thread_id}")
    elif cmd == "help":
        await send("commands: ^ping | ^say <msg> | ^id | ^help")


# ── Realtime MQTT Loop ───────────────────────────────────────
async def run_realtime(cl: Client, owner_id: int):
    """
    Connect to Instagram's native MQTToT transport via aiograpi.
    This handles ALPN negotiation, Thrift framing, and jittered keepalive.
    """
    seen: set[str] = set()
    initialized = False

    def handle_message(payload: dict):
        nonlocal initialized
        threads = (
            payload.get("data", {})
            .get("direct_v2", {})
            .get("inbox", {})
            .get("threads", [])
        )
        for thread in threads:
            tid = thread.get("thread_id")
            if tid is None:
                continue
            tid = int(tid)

            for msg in thread.get("items", []):
                msg_id = msg.get("item_id")
                if not msg_id or msg_id in seen:
                    continue
                seen.add(msg_id)

                if not initialized:
                    continue  # skip historical messages on first sync

                sender = msg.get("user_id")
                text = msg.get("text", "")
                if (
                    str(sender) == str(owner_id)
                    and isinstance(text, str)
                    and text.startswith(PREFIX)
                ):
                    asyncio.create_task(
                        handle_command(cl, tid, text, rt=rt)
                    )

        if len(seen) > 5000:
            seen.clear()  # hard bound for Railway memory limits

        if not initialized:
            initialized = True
            log.info(
                "Realtime bot online. Owner ID=%s. Listening for commands…",
                owner_id,
            )

    cl.realtime_on("message", handle_message)
    log.info("Connecting to Realtime MQTT transport…")
    rt = await cl.realtime_connect()
    await rt.direct_subscribe()
    log.info("Subscribed to Direct message sync. Bot is live.")

    while True:
        await asyncio.sleep(3600)


# ── Polling Fallback ────────────────────────────────────────
async def run_polling_fallback(cl: Client, owner_id: int):
    """
    Slow REST polling as a safety net. Interval is 60–120 s with jitter.
    """
    seen: set[str] = set()
    initialized = False
    error_streak = 0

    while True:
        try:
            threads = await cl.direct_threads(amount=20)
            error_streak = 0

            for thread in threads:
                tid = thread.id
                for msg in reversed(thread.messages):
                    if msg.id in seen:
                        continue
                    seen.add(msg.id)
                    if not initialized:
                        continue
                    if (
                        msg.user_id == owner_id
                        and isinstance(msg.text, str)
                        and msg.text.startswith(PREFIX)
                    ):
                        await handle_command(cl, tid, msg.text, rt=None)

            if not initialized:
                initialized = True
                log.info("Polling bot online. Owner ID=%s.", owner_id)

            if len(seen) > 5000:
                seen.clear()

        except LoginRequired:
            raise
        except RateLimitError as e:
            wait = jittered_backoff(error_streak, base=15.0, cap=600.0)
            log.warning("Rate limited during polling: %s — backoff %.1fs", e, wait)
            await asyncio.sleep(wait)
            error_streak += 1
        except Exception as e:
            wait = jittered_backoff(error_streak)
            log.error("Poll error (streak %d): %s — retry %.1fs",
                      error_streak + 1, e, wait)
            await asyncio.sleep(wait)
            error_streak += 1
        else:
            await asyncio.sleep(random.uniform(60, 120))


# ── Main ─────────────────────────────────────────────────────
async def main():
    cl = await bootstrap_client()
    owner_id = await resolve_owner_id(cl)

    try:
        await run_realtime(cl, owner_id)
    except Exception as e:
        log.error("Realtime MQTT failed: %s", e)
        log.info("Falling back to slow REST polling.")
        await run_polling_fallback(cl, owner_id)
    finally:
        cl.dump_settings(SESSION_FILE)
        await cl.close()
        log.info("Bot shut down cleanly.")


if __name__ == "__main__":
    asyncio.run(main())
