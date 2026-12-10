import asyncio
import base64
import hashlib
import json
import os
import random
import re
import time
import uuid
from collections import deque
from urllib.parse import unquote
from curl_cffi.requests import AsyncSession

# --- SAME 2 ENV VARS IN RAILWAY ---
RAW_COOKIE = os.environ["IG_COOKIE"]
OWNER = os.environ["OWNER"].strip().lstrip("@")
PREFIX = "^"

API_BASE = "https://i.instagram.com/api/v1"
ANDROID_UA = (
    "Instagram 449.0.0.52.84 Android (33/13; 480dpi; 1080x2400; "
    "Samsung; SM-S918B; dm3q; qcom; en_US; 658957819)"
)

EMOJIS = [
    "🔥", "⚡", "💀", "👑", "🩸", "☠️", "😈", "🎯", "💥", "🚀",
    "🖤", "⚔️", "👁️", "🌪️", "💎", "🐍", "🦅", "☄️", "🔱", "💣",
    "🥶", "🦇", "🕸️", "🧨", "🐉", "🌋", "💫", "🏴", "⛓️", "🎭",
]

INBOX_PARAM_PROFILES = [
    {
        "visual_message_return_type": "unseen",
        "thread_message_limit": "3",
        "persistentBadging": "true",
        "limit": "10",
        "folder": "0",
        "is_prefetching": "false",
    },
    {
        "limit": "10",
        "thread_message_limit": "3",
        "folder": "0",
    },
    {},
]


def parse_cookies(raw: str) -> dict:
    cleaned = raw.strip().strip('"').strip("'")
    cleaned = re.sub(r"^cookie\s*:\s*", "", cleaned, flags=re.IGNORECASE)
    cleaned = cleaned.replace("\r", "").replace("\n", "")
    cookies = {}
    for part in cleaned.split(";"):
        if "=" in part:
            k, v = part.strip().split("=", 1)
            if k:
                cookies[k.strip()] = v.strip()
    return cookies


def generate_otid() -> str:
    return str((int(time.time() * 1000) << 22) | random.getrandbits(22))


def build_cs_message(base_text: str, emoji: str, max_chars: int = 900, max_lines: int = 15) -> str:
    """Repeats text with a blank line between each line and the same trailing emoji."""
    line = f"{base_text} - {emoji}"
    lines = []
    total = 0
    for _ in range(max_lines):
        added = len(line) if not lines else len(line) + 2  # "\n\n"
        if total + added > max_chars:
            break
        lines.append(line)
        total += added
    return "\n\n".join(lines) if lines else line[:max_chars]


class InstaBot:
    def __init__(self):
        self.cookies = parse_cookies(RAW_COOKIE)
        raw_sid = self.cookies.get("sessionid", "")
        if not raw_sid:
            raise RuntimeError("IG_COOKIE is missing 'sessionid'.")

        self.sessionid = unquote(raw_sid)
        self.bot_id = self.cookies.get("ds_user_id") or self.sessionid.split(":")[0]
        self.csrf = self.cookies.get("csrftoken", "")
        self.mid = self.cookies.get("mid", "")
        self.owner_username = OWNER.lower()
        self.owner_id: str | None = OWNER if OWNER.isdigit() else None

        # True FIFO dedup cache so recent IDs never get evicted
        self.seen_set: set[str] = set()
        self.seen_order: deque[str] = deque()
        self.initialized = False
        self.circuit_open = False
        self.cooldown_until = 0.0
        self.inbox_params: dict | None = None

        # Active ^cs spam tasks per thread + send serialization lock
        self.cs_tasks: dict[str, asyncio.Task] = {}
        self.send_lock = asyncio.Lock()

        auth_payload = json.dumps(
            {"ds_user_id": self.bot_id, "sessionid": self.sessionid},
            separators=(",", ":"),
        )
        self.auth_header = "Bearer IGT:2:" + base64.b64encode(auth_payload.encode()).decode()

        seed = self.bot_id or self.sessionid[:16]
        self.device_uuid = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"ig-dev-{seed}"))
        self.android_id = "android-" + hashlib.md5(seed.encode()).hexdigest()[:16]
        self.pigeon_session = f"UFS-{uuid.uuid4()}-0"

        print(f"[*] Loaded session | ds_user_id={self.bot_id} | device={self.android_id}")

        headers = {
            "User-Agent": ANDROID_UA,
            "Authorization": self.auth_header,
            "IG-U-DS-USER-ID": self.bot_id,
            "X-IG-App-ID": "567067343352427",
            "X-IG-Capabilities": "3brTv10=",
            "X-IG-Connection-Type": "WIFI",
            "X-IG-App-Locale": "en_US",
            "X-IG-Device-Locale": "en_US",
            "X-IG-Mapped-Locale": "en_US",
            "X-IG-Device-ID": self.device_uuid,
            "X-IG-Android-ID": self.android_id,
            "X-Pigeon-Session-Id": self.pigeon_session,
            "X-IG-WWW-Claim": "0",
            "X-CSRFToken": self.csrf,
            "Accept-Language": "en-US",
            "Accept": "*/*",
        }
        if self.mid:
            headers["X-MID"] = self.mid

        self.session = AsyncSession(
            impersonate="chrome",
            default_headers=False,
            headers=headers,
        )

    def _mark_seen(self, item_id: str) -> bool:
        if item_id in self.seen_set:
            return False
        self.seen_set.add(item_id)
        self.seen_order.append(item_id)
        if len(self.seen_order) > 2500:
            old = self.seen_order.popleft()
            self.seen_set.discard(old)
        return True

    def _sync_state(self, resp):
        new_claim = resp.headers.get("x-ig-set-www-claim")
        if new_claim and new_claim != "0":
            self.session.headers["X-IG-WWW-Claim"] = new_claim

        new_csrf = resp.cookies.get("csrftoken") or self.session.cookies.get("csrftoken")
        if new_csrf:
            self.csrf = new_csrf
            self.session.headers["X-CSRFToken"] = new_csrf

    def _check_response(self, resp) -> str:
        """Returns 'ok', 'ratelimit', or 'fatal'."""
        if resp.status_code in (301, 302):
            self.circuit_open = True
            print(f"[!] Redirect ({resp.status_code}). Refresh IG_COOKIE.")
            return "fatal"

        body = resp.text.lower()
        fatal_flags = ("challenge_required", "checkpoint_required", "feedback_required", "login_required")
        if resp.status_code in (401, 403) or any(f in body for f in fatal_flags):
            self.circuit_open = True
            self._cancel_all_cs()
            print(f"[!] SAFETY TRIP ({resp.status_code}): {resp.text[:250]}")
            return "fatal"

        if resp.status_code == 429 or "please wait a few minutes" in body:
            self.cooldown_until = time.monotonic() + 45.0
            print("[!] Soft 429 rate-limit — cooling down 45s to protect account.")
            return "ratelimit"

        return "ok"

    def _try_resolve_owner(self, data: dict):
        if self.owner_id:
            return
        viewer = data.get("viewer") or {}
        if str(viewer.get("username", "")).lower() == self.owner_username:
            self.owner_id = str(viewer.get("pk") or viewer.get("pk_id") or viewer.get("id"))
            print(f"[*] Resolved owner @{self.owner_username} (self) -> ID {self.owner_id}")
            return

        for thread in data.get("inbox", {}).get("threads", []):
            for user in thread.get("users", []):
                if str(user.get("username", "")).lower() == self.owner_username:
                    self.owner_id = str(user.get("pk") or user.get("pk_id") or user.get("id"))
                    print(f"[*] Resolved owner @{self.owner_username} -> ID {self.owner_id}")
                    return

    async def bootstrap(self) -> bool:
        me_resp = await self.session.get(
            f"{API_BASE}/accounts/current_user/",
            params={"edit": "true"},
            allow_redirects=False,
        )
        self._sync_state(me_resp)
        if self._check_response(me_resp) == "fatal":
            return False

        if me_resp.status_code == 200:
            uname = me_resp.json().get("user", {}).get("username", "unknown")
            print(f"[*] Mobile auth verified as @{uname}")

        url = f"{API_BASE}/direct_v2/inbox/"
        for idx, params in enumerate(INBOX_PARAM_PROFILES, start=1):
            resp = await self.session.get(url, params=params, allow_redirects=False)
            self._sync_state(resp)
            if self._check_response(resp) == "fatal":
                return False

            if resp.status_code == 200:
                self.inbox_params = params
                print(f"[*] Inbox connected (profile #{idx})")
                self._process_inbox_payload(resp.json())
                return True

            print(f"[!] Inbox profile #{idx} failed ({resp.status_code}): {resp.text[:200]}")
            await asyncio.sleep(1.0)

        return False

    def _process_inbox_payload(self, data: dict) -> list[tuple[str, str]]:
        self._try_resolve_owner(data)
        threads = data.get("inbox", {}).get("threads", [])
        queued_cmds: list[tuple[str, str]] = []

        for thread in threads:
            tid = str(thread["thread_id"])
            for item in reversed(thread.get("items", [])):
                item_id = item.get("item_id")
                if not item_id or not self._mark_seen(item_id):
                    continue
                if not self.initialized:
                    continue

                sender_id = str(item.get("user_id", ""))
                text = item.get("text", "")

                if self.owner_id and sender_id == self.owner_id and isinstance(text, str) and text.startswith(PREFIX):
                    queued_cmds.append((tid, text))

        if not self.initialized:
            self.initialized = True
            status = f"ID {self.owner_id}" if self.owner_id else f"waiting for @{self.owner_username}"
            print(f"[*] Bot online (ID: {self.bot_id}) | Threads: {len(threads)} | Owner: {status}")

        return queued_cmds

    async def send_dm(self, thread_id: str, text: str) -> str:
        if self.circuit_open:
            return "fatal"

        now = time.monotonic()
        if now < self.cooldown_until:
            await asyncio.sleep(self.cooldown_until - now)

        otid = generate_otid()
        url = f"{API_BASE}/direct_v2/threads/broadcast/text/"
        payload = {
            "action": "send_item",
            "is_shh_mode": "0",
            "send_attribution": "direct_thread",
            "thread_ids": f"[{thread_id}]",
            "text": text,
            "client_context": otid,
            "mutation_token": otid,
            "offline_threading_id": otid,
            "_uuid": self.device_uuid,
            "device_id": self.android_id,
            "nav_chain": "1qT:feed_timeline:1,1qT:direct_inbox:2,1qT:direct_thread:3",
        }

        async with self.send_lock:
            resp = await self.session.post(url, data=payload, allow_redirects=False)
            self._sync_state(resp)
            state = self._check_response(resp)
            if state == "ok":
                if resp.status_code == 200:
                    preview = text.splitlines()[0][:45]
                    print(f"[+] Sent ({thread_id[-6:]}): {preview}")
                else:
                    print(f"[!] Send failed ({resp.status_code}): {resp.text[:200]}")
            return state

    def _stop_cs(self, thread_id: str) -> bool:
        task = self.cs_tasks.pop(thread_id, None)
        if task and not task.done():
            task.cancel()
            print(f"[*] Stopped ^cs in thread {thread_id}")
            return True
        return False

    def _cancel_all_cs(self):
        for tid in list(self.cs_tasks.keys()):
            self._stop_cs(tid)

    async def _cs_loop(self, thread_id: str, base_text: str, delay: float):
        pool = EMOJIS.copy()
        random.shuffle(pool)
        idx = 0
        last_emoji = ""

        print(f"[*] Started ^cs in {thread_id} | delay={delay}s | text='{base_text}'")
        try:
            while not self.circuit_open:
                if idx >= len(pool):
                    random.shuffle(pool)
                    # Guarantee next emoji differs from previous message's emoji
                    if pool[0] == last_emoji:
                        pool[0], pool[-1] = pool[-1], pool[0]
                    idx = 0

                emoji = pool[idx]
                idx += 1
                last_emoji = emoji

                msg = build_cs_message(base_text, emoji)
                state = await self.send_dm(thread_id, msg)
                if state == "fatal":
                    break
                if state == "ratelimit":
                    await asyncio.sleep(45.0)
                    continue

                # Organic micro-jitter around requested delay so intervals aren't robotic
                jitter = random.uniform(0.08, 0.32)
                await asyncio.sleep(delay + jitter)
        except asyncio.CancelledError:
            pass
        finally:
            if self.cs_tasks.get(thread_id) is asyncio.current_task():
                self.cs_tasks.pop(thread_id, None)

    async def handle_command(self, thread_id: str, raw_text: str):
        parts = raw_text[len(PREFIX):].strip().split(" ", 1)
        cmd = parts[0].lower()
        args = parts[1].strip() if len(parts) > 1 else ""

        if cmd == "ping":
            await self.send_dm(thread_id, "online.")
        elif cmd == "say":
            if args:
                await self.send_dm(thread_id, args)
        elif cmd == "id":
            await self.send_dm(thread_id, f"thread: {thread_id}")
        elif cmd == "help":
            await self.send_dm(
                thread_id,
                "commands: ^cs <msg> <sec> | ^uncs / ^stop | ^stopall | ^say <msg> | ^ping | ^id",
            )
        elif cmd == "cs":
            if not args:
                return
            # Parse trailing number as delay (e.g. "^cs HELLO THIS IS TEST MSG 1")
            delay = 1.5
            msg_text = args
            split_tail = args.rsplit(" ", 1)
            if len(split_tail) == 2:
                try:
                    parsed = float(split_tail[1])
                    delay = max(parsed, 0.6)  # Safe floor
                    msg_text = split_tail[0].strip()
                except ValueError:
                    pass

            if not msg_text:
                return

            self._stop_cs(thread_id)
            self.cs_tasks[thread_id] = asyncio.create_task(
                self._cs_loop(thread_id, msg_text, delay)
            )
        elif cmd in ("uncs", "stop"):
            self._stop_cs(thread_id)
        elif cmd == "stopall":
            self._cancel_all_cs()

    async def poll_inbox(self):
        url = f"{API_BASE}/direct_v2/inbox/"
        error_streak = 0

        while not self.circuit_open:
            try:
                now = time.monotonic()
                if now < self.cooldown_until:
                    await asyncio.sleep(min(self.cooldown_until - now, 5.0))
                    continue

                resp = await self.session.get(url, params=self.inbox_params, allow_redirects=False)
                self._sync_state(resp)
                state = self._check_response(resp)
                if state == "fatal":
                    break
                if state == "ratelimit":
                    await asyncio.sleep(10.0)
                    continue

                if resp.status_code == 200:
                    error_streak = 0
                    cmds = self._process_inbox_payload(resp.json())
                    for tid, text in cmds:
                        print(f"[CMD] {text} (thread {tid})")
                        asyncio.create_task(self.handle_command(tid, text))
                else:
                    error_streak += 1
                    print(f"[!] Inbox status {resp.status_code}: {resp.text[:200]}")
                    if error_streak >= 3:
                        await asyncio.sleep(10.0)
                        continue
            except Exception as e:
                print(f"[!] Poll error: {e}")

            await asyncio.sleep(random.uniform(1.2, 2.0))

        self._cancel_all_cs()
        print("[!] Worker halted cleanly.")

    async def run(self):
        try:
            ok = await self.bootstrap()
            if not ok:
                return
            await self.poll_inbox()
        finally:
            self._cancel_all_cs()
            await self.session.close()


if __name__ == "__main__":
    asyncio.run(InstaBot().run())
