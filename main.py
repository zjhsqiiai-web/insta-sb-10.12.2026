import asyncio
import logging
import os
import random
import re
import json
from pathlib import Path

from aiograpi import Client
from aiograpi.exceptions import (
    LoginRequired,
    RateLimitError,
    ClientError,
)

# ── Configuration ──────────────────────────────────────────────
RAW_COOKIE = os.environ["IG_COOKIE"]
OWNER_USERNAME = os.environ["OWNER"].strip().lstrip("@").lower()
PREFIX = "^"
# Session file is persisted locally. On Railway this is ephemeral,
# but the bot will re-seed from IG_COOKIE on every redeploy.
SESSION_FILE = Path("session.json")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("ig-bot")


def extract_sessionid(raw: str) -> str:
    """Accept a bare sessionid or a full Cookie header string."""
    raw = raw.strip().strip('"').strip("'")
    if "sessionid=" in raw:
        for part in raw.replace("\n", "").replace("\r", "").split(";"):
            if "sessionid=" in part:
                return part.split("sessionid=", 1)[1].strip()
    return raw


def jittered_backoff(attempt: int, base: float = 2.0, cap: float = 300.0) -> float:
    delay = min(cap, base * (2 ** attempt))
    return delay + random.uniform(0, delay * 0.25)


# ── Session Bootstrap ─────────────────────────────────────────
async def bootstrap_client() -> Client:
    """Load a persisted session or seed from IG_COOKIE."""
    cl = Client()

    if SESSION_FILE.exists():
        log.info("Loading persisted session from %s", SESSION_FILE)
        cl.load_settings(SESSION_FILE)
        try:
            await cl.get_timeline_feed()
            log.info("Persisted session is valid.")
            return cl
        except LoginRequired:
            log.warning("Persisted session rejected. Re-seeding from IG_COOKIE.")
            SESSION_FILE.unlink()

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


async def handle_command(cl: Client, thread_id: int, raw_text: str):
    cmd, args = parse_command(raw_text)
    if not cmd:
        return

    log.info("Executing command '%s' in thread %s", cmd, thread_id)

    async def send(text: str):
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
        log.error("Failed to send to thread %s after retries.", thread_id)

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


# ── Realtime MQTT Handler (Corrected) ────────────────────────
def make_realtime_handler(cl: Client, owner_id: int, seen: set[str]):
    """
    Factory for the realtime message callback.
    Logs the raw payload and uses a flexible parser.
    """
    initialized = False

    def handle_message(payload: dict):
        nonlocal initialized

        # DEBUG: Print the raw payload once so you can see its actual shape.
        # Remove this line after verifying the structure.
        log.debug("RAW MQTT PAYLOAD: %s", json.dumps(payload, indent=2)[:2000])

        # The payload shape can vary. Try common paths.
        # The aiograpi direct_subscribe() method attaches the message-sync
        # data under different keys depending on the server version.
        data = payload.get("data", payload)  # some versions wrap in "data"
        direct_v2 = data.get("direct_v2", {})
        inbox = direct_v2.get("inbox", {})
        threads = inbox.get("threads", [])

        # Some payloads nest the thread items directly under the payload root.
        if not threads:
            threads = data.get("threads", [])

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
                    log.info("Realtime command received: %s", text)
                    asyncio.create_task(handle_command(cl, tid, text))

        if len(seen) > 5000:
            seen.clear()

        if not initialized:
            initialized = True
            log.info("Realtime bot online. Owner ID=%s. Listening for commands…", owner_id)

    return handle_message


# ── REST Polling Fallback ───────────────────────────────────
async def run_polling_fallback(cl: Client, owner_id: int):
    """
    Slow REST polling as a safety net. Interval is 60–120 s with jitter.
    This ensures the bot still works even if MQTT parsing fails.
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
                        await handle_command(cl, tid, msg.text)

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

    seen: set[str] = set()
    handler = make_realtime_handler(cl, owner_id, seen)

    cl.realtime_on("message", handler)
    log.info("Connecting to Realtime MQTT transport…")
    rt = await cl.realtime_connect()
    await rt.direct_subscribe()
    log.info("Subscribed to Direct message sync. Bot is live.")

    # Start the fallback poller in parallel.
    fallback_task = asyncio.create_task(run_polling_fallback(cl, owner_id))

    try:
        # Keep the process alive. The MQTT client handles reconnection internally.
        while True:
            await asyncio.sleep(3600)
    finally:
        fallback_task.cancel()
        cl.dump_settings(SESSION_FILE)
        await cl.realtime_disconnect()
        await cl.close()
        log.info("Bot shut down cleanly.")


if __name__ == "__main__":
    asyncio.run(main())
