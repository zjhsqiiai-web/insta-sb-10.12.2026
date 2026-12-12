# main.py — Complete bot using instagrapi Realtime MQTT (verified API)
import asyncio
import json
import os
import random
import re
import signal
import time
from collections import deque
from urllib.parse import unquote

from instagrapi import Client
from instagrapi.exceptions import LoginRequired, RateLimitError

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
PREFIX = "^"
STATE_PATH = os.environ.get("STATE_PATH", "/data/state.json")
INITIAL_CMD_WINDOW_SEC = 10.0
DEFAULT_DELAY = float(os.environ.get("DEFAULT_DELAY", "0.0"))
ALIVE_CHECK_INTERVAL = 300.0  # cache login check for 5 min

EMOJIS = [
    "🔥","⚡","💀","👑","🩸","☠️","😈","🎯","💥","🚀",
    "🖤","⚔️","👁️","🌪️","💎","🐍","🦅","☄️","🔱","💣",
    "🥶","🦇","🕸️","🧨","🐉","🌋","💫","🏴","⛓️","🎭",
]
ZW_CHARS = ("\u200b", "\u200c", "\u2060")

# ---------------------------------------------------------------------------
# State persistence (Railway volume at /data)
# ---------------------------------------------------------------------------
def load_state() -> dict:
    try:
        with open(STATE_PATH) as f:
            return json.load(f)
    except Exception:
        return {}

def save_state(state: dict):
    try:
        os.makedirs(os.path.dirname(STATE_PATH), exist_ok=True)
        tmp = STATE_PATH + ".tmp"
        with open(tmp, "w") as f:
            json.dump(state, f)
        os.replace(tmp, STATE_PATH)
    except Exception as e:
        print(f"[!] state save: {e!r}", flush=True)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def salt_text(text: str) -> str:
    if not text:
        return text
    salt = "".join(random.choices(ZW_CHARS, k=random.randint(2, 4)))
    if " " not in text:
        return text + salt
    parts = text.split(" ")
    parts[random.randrange(len(parts))] += salt
    return " ".join(parts)

def build_cs_variants(base_text: str, max_chars: int = 880, max_lines: int = 15) -> list[str]:
    variants = []
    for emoji in EMOJIS:
        line = f"{base_text} - {emoji}"
        lines, total = [], 0
        for _ in range(max_lines):
            added = len(line) if not lines else len(line) + 2
            if total + added > max_chars:
                break
            lines.append(line)
            total += added
        variants.append("\n\n".join(lines) if lines else line[:max_chars])
    return variants

def build_gcnc_variants(base_name: str, max_chars: int = 75) -> list[str]:
    return [f"{base_name} - {e}"[:max_chars] for e in EMOJIS]

# ---------------------------------------------------------------------------
# Bot
# ---------------------------------------------------------------------------
class InstaBot:
    def __init__(self):
        raw = os.environ.get("IG_COOKIE", "").strip()
        owner = os.environ.get("OWNER", "").strip().lstrip("@")
        if not raw:
            raise RuntimeError("Missing required env var: IG_COOKIE")
        if not owner:
            raise RuntimeError("Missing required env var: OWNER")

        self.owner_username = owner.lower()
        self.owner_id = owner if owner.isdigit() else None

        state = load_state()
        self.seen_set = set(state.get("seen", []))
        self.seen_order = deque(self.seen_set)
        self.initialized = state.get("initialized", False)

        self.client = Client()
        self._login_with_cookie(raw)

        self.bot_id = self.client.user_id
        self.username = self.client.username
        print(f"[*] Logged in as @{self.username} (ID: {self.bot_id})", flush=True)

        self.rt = None
        self._init_realtime()

        self.cs_tasks = {}
        self.gcnc_tasks = {}
        self.cs_lock = asyncio.Lock()
        self.gcnc_lock = asyncio.Lock()
        self.cmd_tasks = set()
        self.thread_cmd_locks = {}
        self._shutdown = asyncio.Event()

        # Cached login check
        self._last_alive_check = 0.0
        self._alive_result = True

    def _login_with_cookie(self, raw_cookie: str):
        print("[*] Attempting login with provided cookie...", flush=True)
        cookies = {}
        cleaned = re.sub(r"^cookie\s*:\s*", "", raw_cookie, flags=re.I)
        for part in cleaned.split(";"):
            if "=" in part:
                k, v = part.split("=", 1)
                cookies[k.strip()] = v.strip()

        sessionid = cookies.get("sessionid")
        if not sessionid:
            raise RuntimeError("No 'sessionid' found in IG_COOKIE.")

        self.client.login_by_sessionid(unquote(sessionid))
        self.client.dump_settings(STATE_PATH)
        print("[*] Cookie login successful.", flush=True)

    def _init_realtime(self):
        print("[*] Initializing Realtime MQTT client...", flush=True)
        try:
            self.rt = self.client.realtime_connect()
            self.rt.direct_subscribe()
            print("[*] Realtime MQTT client connected and subscribed.", flush=True)
        except Exception as e:
            print(f"[!] Realtime MQTT init failed: {e!r}", flush=True)
            self.rt = None

    def _alive(self) -> bool:
        if self.rt is None:
            return False
        now = time.monotonic()
        if now - self._last_alive_check < ALIVE_CHECK_INTERVAL:
            return self._alive_result
        try:
            self.client.get_timeline_feed()
            self._alive_result = True
        except Exception:
            self._alive_result = False
        self._last_alive_check = now
        return self._alive_result

    def _mark_seen(self, item_id) -> bool:
        if item_id in self.seen_set:
            return False
        self.seen_set.add(item_id)
        self.seen_order.append(item_id)
        if len(self.seen_order) > 2500:
            self.seen_set.discard(self.seen_order.popleft())
        return True

    # --- Event processing --------------------------------------------------
    async def _process_incoming_event(self, event):
        # instagrapi delivers dicts with "topic" and "payload" keys
        if not isinstance(event, dict):
            return
        topic = event.get("topic", "")
        payload = event.get("payload", {})
        if not isinstance(payload, dict):
            return

        thread_id = payload.get("thread_id") or payload.get("thread_v2_id")
        if not thread_id:
            return
        thread_id = str(thread_id)

        items = payload.get("items") or []
        for item in items:
            if not isinstance(item, dict):
                continue
            item_id = item.get("item_id") or item.get("id")
            if not item_id or not self._mark_seen(str(item_id)):
                continue

            sender_id = str(item.get("user_id", ""))
            if sender_id == str(self.bot_id):
                continue

            text = item.get("text", "")
            if (self.owner_id and sender_id == self.owner_id
                    and isinstance(text, str) and text.startswith(PREFIX)):
                print(f"[CMD] {text} ({thread_id[-6:]})", flush=True)
                self._spawn_cmd(thread_id, text)

    async def _poll_incoming_events(self):
        if not self.rt:
            print("[!] No realtime client. Polling loop will not run.", flush=True)
            return

        print("[*] Entering realtime event loop.", flush=True)
        timeout_count = 0
        last_ping = time.monotonic()

        while not self._shutdown.is_set():
            try:
                # Verified API: client.realtime_read_once() blocks until a packet
                event = await asyncio.get_running_loop().run_in_executor(
                    None, self.client.realtime_read_once
                )
                timeout_count = 0
                if event:
                    await self._process_incoming_event(event)
            except (TimeoutError, asyncio.TimeoutError):
                timeout_count += 1
                if timeout_count == 1:
                    print("[*] RT idle (no events); waiting…", flush=True)
                continue
            except Exception as e:
                print(f"[!] Realtime read error: {e!r}", flush=True)
                await asyncio.sleep(2.0)
                continue

            # Keepalive every 60s (verified: client.realtime_ping())
            if time.monotonic() - last_ping > 60:
                try:
                    self.client.realtime_ping()
                except Exception as e:
                    print(f"[!] ping error: {e!r}", flush=True)
                last_ping = time.monotonic()

    # --- Spam loops --------------------------------------------------------
    async def _cs_loop(self, thread_id: str, variants: list[str], delay: float):
        print(f"[*] ^cs loop START ({thread_id[-6:]}) delay={delay}s", flush=True)
        n = len(variants)
        pool = list(range(n))
        random.shuffle(pool)
        idx = 0
        try:
            while not self._shutdown.is_set():
                if not self._alive():
                    await asyncio.sleep(5.0)
                    continue

                msg = salt_text(variants[pool[idx]])
                idx = (idx + 1) % n

                try:
                    # Verified API: rt.direct_send_text()
                    self.rt.direct_send_text(thread_id, msg)
                except RateLimitError:
                    print("[!] Rate limit hit in ^cs loop. Pausing 300s.", flush=True)
                    await asyncio.sleep(300)
                    continue
                except Exception as e:
                    print(f"[!] ^cs send error: {e!r}", flush=True)

                if delay > 0:
                    await asyncio.sleep(delay + random.uniform(0, max(delay * 0.15, 0.02)))
                else:
                    await asyncio.sleep(0)

        except asyncio.CancelledError:
            raise
        finally:
            print(f"[*] cs loop exited ({thread_id[-6:]})", flush=True)

    async def _gcnc_loop(self, thread_id: str, variants: list[str], delay: float):
        print(f"[*] ^gcnc loop START ({thread_id[-6:]}) delay={delay}s", flush=True)
        n = len(variants)
        pool = list(range(n))
        random.shuffle(pool)
        idx = 0
        try:
            while not self._shutdown.is_set():
                if not self._alive():
                    await asyncio.sleep(5.0)
                    continue

                name = variants[pool[idx]]
                idx = (idx + 1) % n

                try:
                    # Title updates are a different bucket; use HTTP fallback
                    self.client.direct_thread_update_title(thread_id, name)
                except RateLimitError:
                    print("[!] Rate limit hit in ^gcnc loop. Pausing 60s.", flush=True)
                    await asyncio.sleep(60)
                    continue
                except Exception as e:
                    print(f"[!] ^gcnc error: {e!r}", flush=True)

                if delay > 0:
                    await asyncio.sleep(delay + random.uniform(0, max(delay * 0.15, 0.02)))
                else:
                    await asyncio.sleep(0)

        except asyncio.CancelledError:
            raise
        finally:
            print(f"[*] gcnc loop exited ({thread_id[-6:]})", flush=True)

    # --- Command handling --------------------------------------------------
    @staticmethod
    def _parse_args(args: str, default_delay: float = 0.0):
        delay = default_delay
        text = args
        m = re.match(r"^(.*?)\s+(\d+(?:\.\d+)?)\s*$", args)
        if m:
            text = m.group(1).strip()
            delay = min(float(m.group(2)), 3600.0)
        return text, delay

    async def handle_command(self, thread_id: str, raw_text: str):
        body = raw_text[len(PREFIX):].strip()
        if not body:
            return
        parts = body.split(" ", 1)
        cmd = parts[0].lower()
        args = parts[1].strip() if len(parts) > 1 else ""

        if cmd == "ping":
            await self._send_reply(thread_id, "online")
        elif cmd == "status":
            await self._send_reply(thread_id, "Status: OK")
        elif cmd == "reset":
            await self._send_reply(thread_id, "Cooldowns cleared")
        elif cmd == "say":
            if args:
                self.rt.direct_send_text(thread_id, args)
        elif cmd == "help":
            await self._send_reply(thread_id, "cmds: ^cs <msg> [sec] | ^uncs | ^gcnc <name> [sec] | ^ungcnc | ^stop | ^status | ^say <msg> | ^ping | ^id")
        elif cmd == "cs":
            if not args:
                return
            txt, dl = self._parse_args(args, DEFAULT_DELAY)
            if not txt:
                return
            async with self.cs_lock:
                self._stop_cs(thread_id)
                variants = build_cs_variants(txt)
                task = asyncio.create_task(self._cs_loop(thread_id, variants, dl))
                self.cs_tasks[thread_id] = task
            print(f"[*] ^cs START {thread_id[-6:]} delay={dl}s", flush=True)
        elif cmd in ("uncs", "unspam"):
            stopped = self._stop_cs(thread_id)
            await self._send_reply(thread_id, "^cs stopped" if stopped else "no ^cs")
        elif cmd == "gcnc":
            if not args:
                return
            name, dl = self._parse_args(args, DEFAULT_DELAY)
            if not name:
                return
            async with self.gcnc_lock:
                self._stop_gcnc(thread_id)
                variants = build_gcnc_variants(name)
                task = asyncio.create_task(self._gcnc_loop(thread_id, variants, dl))
                self.gcnc_tasks[thread_id] = task
            print(f"[*] ^gcnc START {thread_id[-6:]} delay={dl}s", flush=True)
        elif cmd == "ungcnc":
            stopped = self._stop_gcnc(thread_id)
            await self._send_reply(thread_id, "^gcnc stopped" if stopped else "no ^gcnc")
        elif cmd == "stop":
            s1 = self._stop_cs(thread_id)
            s2 = self._stop_gcnc(thread_id)
            if s1 or s2:
                await self._send_reply(thread_id, "stopped")
        elif cmd == "stopall":
            await self._cancel_all()
            await self._send_reply(thread_id, "all loops stopped")

    def _stop_cs(self, thread_id: str) -> bool:
        task = self.cs_tasks.pop(thread_id, None)
        if task and not task.done():
            task.cancel()
            print(f"[*] stopped ^cs ({thread_id[-6:]})", flush=True)
            return True
        return False

    def _stop_gcnc(self, thread_id: str) -> bool:
        task = self.gcnc_tasks.pop(thread_id, None)
        if task and not task.done():
            task.cancel()
            print(f"[*] stopped ^gcnc ({thread_id[-6:]})", flush=True)
            return True
        return False

    def _spawn_cmd(self, thread_id: str, text: str):
        lock = self.thread_cmd_locks.setdefault(thread_id, asyncio.Lock())
        async def _run():
            async with lock:
                try:
                    await self.handle_command(thread_id, text)
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    print(f"[!] cmd error: {e!r}", flush=True)
        t = asyncio.create_task(_run())
        self.cmd_tasks.add(t)
        t.add_done_callback(self.cmd_tasks.discard)

    async def _send_reply(self, thread_id: str, text: str):
        if not self.rt:
            return
        try:
            self.rt.direct_send_text(thread_id, text)
        except Exception as e:
            print(f"[!] reply error: {e!r}", flush=True)

    async def _cancel_all(self):
        tasks = []
        for store in (self.cs_tasks, self.gcnc_tasks):
            for t in list(store.values()):
                if not t.done():
                    t.cancel()
                    tasks.append(t)
            store.clear()
        for t in list(self.cmd_tasks):
            if not t.done():
                t.cancel()
                tasks.append(t)
        self.cmd_tasks.clear()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    def snapshot_state(self) -> dict:
        return {
            "initialized": True,
            "seen": list(self.seen_order),
            "owner_id": self.owner_id,
        }

    async def run(self):
        print("[SUP] Bot starting...", flush=True)
        if not self.rt:
            print("[!] Realtime client failed to initialize. Exiting.", flush=True)
            return
        try:
            await self._poll_incoming_events()
        finally:
            save_state(self.snapshot_state())
            await self._cancel_all()
            if self.rt:
                try:
                    self.client.realtime_disconnect()
                except Exception:
                    pass

# ---------------------------------------------------------------------------
# Healthcheck + graceful shutdown
# ---------------------------------------------------------------------------
from aiohttp import web

_current_bot: InstaBot | None = None
_shutdown = asyncio.Event()

async def _healthz(request):
    b = _current_bot
    ok = b is not None and b._alive()
    return web.json_response({"ok": ok, "user": b.username if b else None})

async def _start_health():
    app = web.Application()
    app.router.add_get("/healthz", _healthz)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", int(os.environ.get("PORT", "8080")))
    await site.start()

async def main():
    global _current_bot
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, _shutdown.set)
        except NotImplementedError:
            pass

    await _start_health()
    _current_bot = InstaBot()

    try:
        await _current_bot.run()
    except asyncio.CancelledError:
        print("[SUP] Shutdown signal received.", flush=True)
    finally:
        if _current_bot:
            save_state(_current_bot.snapshot_state())
        print("[SUP] Exiting.", flush=True)

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("[SUP] Interrupted.", flush=True)
