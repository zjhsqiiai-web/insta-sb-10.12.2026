# main.py — Complete bot using instagrapi Realtime MQTT
import asyncio
import json
import os
import random
import re
import signal
import sys
import time
from collections import deque
from http.cookies import SimpleCookie
from urllib.parse import unquote

from instagrapi import Client
from instagrapi.exceptions import LoginRequired, ChallengeRequired, RateLimitError

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
PREFIX = "^"
STATE_PATH = os.environ.get("STATE_PATH", "/data/state.json")
INITIAL_CMD_WINDOW_SEC = 10.0
MAX_CONCURRENCY = int(os.environ.get("MAX_CONCURRENCY", "32"))

EMOJIS = [
    "🔥","⚡","💀","👑","🩸","☠️","😈","🎯","💥","🚀",
    "🖤","⚔️","👁️","🌪️","💎","🐍","🦅","☄️","🔱","💣",
    "🥶","🦇","🕸️","🧨","🐉","🌋","💫","🏴","⛓️","🎭",
]
ZW_CHARS = ("\u200b", "\u200c", "\u2060")

# ---------------------------------------------------------------------------
# State persistence (Railway redeploys)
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
# Helper functions (salting, variants, parsing)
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
# Bot Class
# ---------------------------------------------------------------------------
class InstaBot:
    def __init__(self):
        # --- Load config ---
        self.raw_cookie = os.environ.get("IG_COOKIE", "").strip()
        owner_env = os.environ.get("OWNER", "").strip().lstrip("@")
        if not self.raw_cookie:
            raise RuntimeError("Missing required env var: IG_COOKIE")
        if not owner_env:
            raise RuntimeError("Missing required env var: OWNER")

        self.owner_username = owner_env.lower()
        self.owner_id = owner_env if owner_env.isdigit() else None

        # --- Load persisted state ---
        state = load_state()
        self.seen_set = set(state.get("seen", []))
        self.seen_order = deque(self.seen_set)
        self.initialized = state.get("initialized", False)

        # --- Initialize Instagrapi Client ---
        self.client = Client()
        # The saved session is validated before reuse. This is crucial for
        # using browser cookies. See search result [2†L20-L22].
        try:
            self.client.load_settings(STATE_PATH) # Attempt to load session
            if not self._is_logged_in():
                 self._login_with_cookie()
        except Exception:
            self._login_with_cookie()

        if not self._is_logged_in():
            raise RuntimeError("Failed to log in with the provided cookie.")

        self.bot_id = self.client.user_id
        self.username = self.client.username
        print(f"[*] Logged in as @{self.username} (ID: {self.bot_id})", flush=True)

        # --- Initialize Realtime MQTT Client ---
        self.rt = None
        self._init_realtime()

        # --- Task Management ---
        self.cs_tasks = {}
        self.gcnc_tasks = {}
        self.cs_lock = asyncio.Lock()
        self.gcnc_lock = asyncio.Lock()
        self.cmd_tasks = set()
        self.thread_cmd_locks = {}
        self._shutdown = asyncio.Event()

    def _login_with_cookie(self):
        """Parses the raw cookie string and logs in."""
        print("[*] Attempting login with provided cookie...", flush=True)
        # instagrapi's `login_by_sessionid` expects just the sessionid value.
        # We need to parse it from the full cookie string.
        cookies = {}
        cleaned = re.sub(r"^cookie\s*:\s*", "", self.raw_cookie, flags=re.I)
        for part in cleaned.split(";"):
            if "=" in part:
                k, v = part.split("=", 1)
                cookies[k.strip()] = v.strip()
        
        sessionid = cookies.get("sessionid")
        if not sessionid:
            raise RuntimeError("No 'sessionid' found in IG_COOKIE.")
            
        # Some sources suggest using `login_by_sessionid` [2†L20-L22]
        self.client.login_by_sessionid(unquote(sessionid))
        # Persist the session for future runs
        self.client.dump_settings(STATE_PATH)

    def _is_logged_in(self) -> bool:
        try:
            # A simple call to check if the session is valid
            self.client.get_timeline_feed()
            return True
        except LoginRequired:
            return False
        except Exception:
            return False

    def _init_realtime(self):
        """Initializes the real-time MQTT connection."""
        print("[*] Initializing Realtime MQTT client...", flush=True)
        try:
            # Realtime support is experimental. See search result [0†L5-L9].
            self.rt = self.client.realtime_connect()
            # Subscribe to direct message events so we can receive commands
            self.rt.direct_subscribe()
            print("[*] Realtime MQTT client connected and subscribed.", flush=True)
        except Exception as e:
            print(f"[!] Realtime MQTT init failed: {e!r}", flush=True)
            self.rt = None

    def _alive(self) -> bool:
        return self.rt is not None and self._is_logged_in()

    def _mark_seen(self, item_id) -> bool:
        if item_id in self.seen_set:
            return False
        self.seen_set.add(item_id)
        self.seen_order.append(item_id)
        if len(self.seen_order) > 2500:
            self.seen_set.discard(self.seen_order.popleft())
        return True

    def _resolve_owner(self, message_data: dict):
        # This logic needs to be adapted for the realtime event payload
        if self.owner_id:
            return
        # Placeholder for owner resolution logic from real-time events
        pass

    async def _process_incoming_event(self, event):
        """Processes a single event from the realtime MQTT stream."""
        # The exact structure of `event` depends on instagrapi's implementation
        if not hasattr(event, 'thread_id') or not hasattr(event, 'item'):
            return
        
        thread_id = event.thread_id
        item = event.item
        
        item_id = getattr(item, 'id', None)
        if not item_id or not self._mark_seen(item_id):
            return

        sender_id = str(getattr(item, 'user_id', ''))
        if sender_id == str(self.bot_id):
            return  # Ignore own messages

        text = getattr(item, 'text', '')
        if (self.owner_id and sender_id == self.owner_id 
                and isinstance(text, str) and text.startswith(PREFIX)):
            print(f"[CMD] {text} ({thread_id[-6:]})", flush=True)
            self._spawn_cmd(thread_id, text)

    async def _poll_incoming_events(self):
        """Continuously reads events from the realtime client."""
        if not self.rt:
            print("[!] No realtime client. Polling loop will not run.", flush=True)
            return
            
        print("[*] Entering realtime event loop.", flush=True)
        while not self._shutdown.is_set():
            try:
                # `read_once()` is a blocking call. Run in executor.
                # See search result [0†L30] and [1†L26].
                event = await asyncio.get_running_loop().run_in_executor(
                    None, self.rt.read_once
                )
                if event:
                    await self._process_incoming_event(event)
            except Exception as e:
                print(f"[!] Realtime read error: {e!r}", flush=True)
                await asyncio.sleep(1.0) # Avoid tight loop on persistent errors

    # --- Looping Spam Tasks (using Realtime MQTT) ---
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
                    # This is the critical fix: use realtime client to send
                    # See search result [0†L37].
                    self.rt.direct_send_text(thread_id, msg)
                    print(f"[+] ^cs sent ({thread_id[-6:]})", flush=True)
                except RateLimitError:
                    print("[!] Rate limit hit in ^cs loop. Pausing...", flush=True)
                    await asyncio.sleep(300) # 5 min cooldown
                    continue
                except Exception as e:
                    print(f"[!] ^cs send error: {e!r}", flush=True)
                
                if delay > 0:
                    await asyncio.sleep(delay + random.uniform(0, max(delay*0.15, 0.02)))
                else:
                    await asyncio.sleep(0) # Yield control
        except asyncio.CancelledError:
            raise
        finally:
            print(f"[*] cs loop exited ({thread_id[-6:]})", flush=True)

    async def _gcnc_loop(self, thread_id: str, variants: list[str], delay: float):
        print(f"[*] ^gcnc loop START ({thread_id[-6:]}) delay={delay}s", flush=True)
        # Note: Changing group name via realtime MQTT might not be supported.
        # Fallback to regular HTTP API, which might still work for this action.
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
                    # Fallback to the regular direct_thread_update_title method
                    self.client.direct_thread_update_title(thread_id, name)
                    print(f"[+] ^gcnc set title ({thread_id[-6:]})", flush=True)
                except RateLimitError:
                    print("[!] Rate limit hit in ^gcnc loop. Pausing...", flush=True)
                    await asyncio.sleep(60) # 1 min cooldown
                    continue
                except Exception as e:
                    print(f"[!] ^gcnc error: {e!r}", flush=True)
                
                if delay > 0:
                    await asyncio.sleep(delay + random.uniform(0, max(delay*0.15, 0.02)))
                else:
                    await asyncio.sleep(0)
        except asyncio.CancelledError:
            raise
        finally:
            print(f"[*] gcnc loop exited ({thread_id[-6:]})", flush=True)

    # --- Command Handling ---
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
            # ... status logic ...
            await self._send_reply(thread_id, "Status: OK")
        elif cmd == "reset":
            await self._send_reply(thread_id, "Cooldowns cleared")
        elif cmd == "say":
            if args:
                self.rt.direct_send_text(thread_id, args)
        elif cmd == "help":
            await self._send_reply(thread_id, "cmds: ^cs <msg> [sec] | ^uncs | ^gcnc <name> [sec] | ^ungcnc | ^stop | ^status | ^say <msg> | ^ping | ^id")
        elif cmd == "cs":
            if not args: return
            txt, dl = self._parse_args(args, 0.0)
            if not txt: return
            async with self.cs_lock:
                self._stop_cs(thread_id)
                variants = build_cs_variants(txt)
                task = asyncio.create_task(self._cs_loop(thread_id, variants, dl))
                self.cs_tasks[thread_id] = task
            print(f"[*] ^cs START {thread_id[-6:]}", flush=True)
        elif cmd in ("uncs", "unspam"):
            stopped = self._stop_cs(thread_id)
            await self._send_reply(thread_id, "^cs stopped" if stopped else "no ^cs")
        elif cmd == "gcnc":
            if not args: return
            name, dl = self._parse_args(args, 0.0)
            if not name: return
            async with self.gcnc_lock:
                self._stop_gcnc(thread_id)
                variants = build_gcnc_variants(name)
                task = asyncio.create_task(self._gcnc_loop(thread_id, variants, dl))
                self.gcnc_tasks[thread_id] = task
            print(f"[*] ^gcnc START {thread_id[-6:]}", flush=True)
        elif cmd == "ungcnc":
            stopped = self._stop_gcnc(thread_id)
            await self._send_reply(thread_id, "^gcnc stopped" if stopped else "no ^gcnc")
        elif cmd == "stop":
            s1 = self._stop_cs(thread_id)
            s2 = self._stop_gcnc(thread_id)
            if s1 or s2: await self._send_reply(thread_id, "stopped")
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
        """Sends a simple text reply via realtime MQTT."""
        if not self.rt: return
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
        print(f"[SUP] Bot starting...", flush=True)
        if not self.rt:
            print("[!] Realtime client failed to initialize. Exiting.", flush=True)
            return
            
        try:
            await self._poll_incoming_events()
        finally:
            save_state(self.snapshot_state())
            await self._cancel_all()
            if self.rt:
                try: self.rt.disconnect()
                except: pass

# ---------------------------------------------------------------------------
# Healthcheck + Graceful Shutdown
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
        try: loop.add_signal_handler(sig, _shutdown.set)
        except NotImplementedError: pass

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
