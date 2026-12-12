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
RAW_COOKIES = os.environ["IG_COOKIE"]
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

ZW_CHARS = ("\u200b", "\u200c", "\u2060")

REQ_TIMEOUT = 15.0
LOCK_TIMEOUT = 25.0
FATAL_CAP = 1800.0  # max 30m offline per account

INBOX_PARAM_PROFILES = [
    {
        "visual_message_return_type": "unseen",
        "thread_message_limit": "3",
        "persistentBadging": "true",
        "limit": "10",
        "folder": "0",
        "is_prefetching": "false",
    },
    {"limit": "10", "thread_message_limit": "3", "folder": "0"},
    {},
]


def split_sessions(raw: str) -> list[str]:
    raw = raw.strip()
    if not raw:
        return []
    if "|||" in raw:
        return [c.strip() for c in raw.split("|||") if c.strip()]

    lines = [line.strip() for line in raw.splitlines() if line.strip()]
    if len(lines) > 1:
        out = []
        for line in lines:
            if ";" not in line and "," in line:
                out.extend(p.strip() for p in line.split(",") if p.strip())
            else:
                out.append(line)
        return out

    if ";" not in raw or raw.count("sessionid=") > 1:
        return [p.strip() for p in raw.split(",") if p.strip()]
    return [raw]


def parse_cookies(raw: str) -> dict:
    cleaned = raw.strip().strip('"').strip("'")
    cleaned = re.sub(r"^cookie\s*:\s*", "", cleaned, flags=re.IGNORECASE)
    cleaned = cleaned.replace("\r", "").replace("\n", "")

    if "=" not in cleaned:
        return {"sessionid": cleaned} if cleaned else {}

    cookies = {}
    for part in cleaned.split(";"):
        if "=" in part:
            k, v = part.strip().split("=", 1)
            if k:
                cookies[k.strip()] = v.strip()
    return cookies


def generate_otid() -> str:
    return str((int(time.time() * 1000) << 22) | random.getrandbits(22))


def extract_error_code(text: str) -> int | None:
    try:
        data = json.loads(text)
        code = data.get("error_code") or (data.get("payload") or {}).get("error_code")
        return int(code) if code is not None else None
    except Exception:
        return None


def salt_text(text: str) -> str:
    salt = "".join(random.choices(ZW_CHARS, k=random.randint(2, 4)))
    if " " in text:
        parts = text.split(" ")
        pos = random.randrange(len(parts))
        parts[pos] = parts[pos] + salt
        return " ".join(parts)
    return text + salt


def build_cs_variants(base_text: str, max_chars: int = 880, max_lines: int = 15) -> list[str]:
    variants = []
    for emoji in EMOJIS:
        line = f"{base_text} - {emoji}"
        lines = []
        total = 0
        for _ in range(max_lines):
            added = len(line) if not lines else len(line) + 2
            if total + added > max_chars:
                break
            lines.append(line)
            total += added
        variants.append("\n\n".join(lines) if lines else line[:max_chars])
    return variants


def build_gcnc_variants(base_name: str, max_chars: int = 95) -> list[str]:
    return [f"{base_name} - {emoji}"[:max_chars] for emoji in EMOJIS]


class IGAccount:
    def __init__(self, raw_cookie: str, index: int):
        self.index = index
        self.username = f"acc{index}"
        self.cookies = parse_cookies(raw_cookie)
        raw_sid = self.cookies.get("sessionid", "")
        if not raw_sid:
            raise RuntimeError(f"Session #{index} is missing 'sessionid'.")

        self.sessionid = unquote(raw_sid)
        self.bot_id = self.cookies.get("ds_user_id") or self.sessionid.split(":")[0]
        self.csrf = self.cookies.get("csrftoken", "")
        self.mid = self.cookies.get("mid", "")

        # Recovery state (replaces permanent circuit_open)
        self.fatal_until = 0.0
        self.fatal_streak = 0

        # Rate-limit state
        self.dm_cooldown_until = 0.0
        self.title_cooldown_until = 0.0
        self.poll_cooldown_until = 0.0
        self.dm_rl_streak = 0
        self.title_rl_streak = 0
        self.poll_rl_streak = 0

        self.dm_sent = 0
        self.title_sent = 0
        self.dm_lock = asyncio.Lock()

        auth_payload = json.dumps(
            {"ds_user_id": self.bot_id, "sessionid": self.sessionid},
            separators=(",", ":"),
        )
        self.auth_header = "Bearer IGT:2:" + base64.b64encode(auth_payload.encode()).decode()

        seed = self.bot_id or self.sessionid[:16]
        self.device_uuid = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"ig-dev-{seed}"))
        self.android_id = "android-" + hashlib.md5(seed.encode()).hexdigest()[:16]
        self.pigeon_session = f"UFS-{uuid.uuid4()}-0"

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
            max_clients=20,
        )

    # --- health ---
    def is_dead(self) -> bool:
        return time.monotonic() < self.fatal_until

    def mark_fatal(self, why: str):
        self.fatal_streak += 1
        wait = min(60.0 * (2 ** (self.fatal_streak - 1)), FATAL_CAP)
        self.fatal_until = time.monotonic() + wait
        print(f"[ACC#{self.index}!] FATAL #{self.fatal_streak} ({why}) — offline {wait:.0f}s")

    def mark_healthy(self):
        self.fatal_until = 0.0
        self.fatal_streak = 0

    def sync_state(self, resp):
        lower_headers = {k.lower(): v for k, v in resp.headers.items()}
        new_claim = lower_headers.get("x-ig-set-www-claim")
        if new_claim and new_claim != "0":
            self.session.headers["X-IG-WWW-Claim"] = new_claim

        new_mid = lower_headers.get("ig-set-x-mid") or resp.cookies.get("mid")
        if new_mid:
            self.mid = new_mid
            self.session.headers["X-MID"] = new_mid

        new_csrf = resp.cookies.get("csrftoken") or self.session.cookies.get("csrftoken")
        if not new_csrf:
            set_cookies = (
                resp.headers.get_list("set-cookie")
                if hasattr(resp.headers, "get_list")
                else [lower_headers.get("set-cookie", "")]
            )
            for sc in set_cookies:
                m = re.search(r"csrftoken=([^;]+)", sc or "")
                if m and m.group(1):
                    new_csrf = m.group(1)
                    break

        if new_csrf:
            self.csrf = new_csrf
            self.session.headers["X-CSRFToken"] = new_csrf

    def reset_cooldowns(self):
        self.dm_cooldown_until = 0.0
        self.title_cooldown_until = 0.0
        self.poll_cooldown_until = 0.0
        self.dm_rl_streak = 0
        self.title_rl_streak = 0
        self.poll_rl_streak = 0

    def check_response(self, resp, kind: str = "poll") -> str:
        if resp.status_code in (301, 302):
            self.mark_fatal(f"redirect {resp.status_code}")
            return "fatal"

        body = resp.text.lower()
        hard_fatal_flags = ("challenge_required", "checkpoint_required", "login_required")
        if resp.status_code == 401 or any(f in body for f in hard_fatal_flags):
            self.mark_fatal(f"auth {resp.status_code}")
            print(f"[ACC#{self.index}!] auth body: {resp.text[:180]}")
            return "fatal"

        if "feedback_required" in body:
            if kind == "title":
                self.title_cooldown_until = time.monotonic() + 300.0
            else:
                self.dm_cooldown_until = time.monotonic() + 300.0
            print(f"[ACC#{self.index}!] feedback_required — resting {kind} 300s")
            return "ratelimit"

        if resp.status_code in (403, 429) or "please wait a few minutes" in body:
            code = extract_error_code(resp.text)
            code_info = f", code={code}" if code is not None else ""

            if kind == "dm":
                self.dm_rl_streak += 1
                if code == 1404006:
                    steps = (60.0, 300.0, 900.0, 1800.0)
                    wait = steps[min(self.dm_rl_streak - 1, len(steps) - 1)]
                else:
                    wait = min(20.0 * (2 ** (self.dm_rl_streak - 1)), 180.0)
                self.dm_cooldown_until = time.monotonic() + wait
                print(f"[ACC#{self.index}!] DM block ({resp.status_code}{code_info}) — rest {wait:.0f}s")
            elif kind == "title":
                self.title_rl_streak += 1
                wait = min(30.0 * (2 ** (self.title_rl_streak - 1)), 300.0)
                self.title_cooldown_until = time.monotonic() + wait
                print(f"[ACC#{self.index}!] Title block ({resp.status_code}{code_info}) — rest {wait:.0f}s")
            else:
                self.poll_rl_streak += 1
                wait = min(10.0 * (2 ** (self.poll_rl_streak - 1)), 60.0)
                self.poll_cooldown_until = time.monotonic() + wait
                print(f"[ACC#{self.index}!] Poll throttle ({resp.status_code}{code_info}) — cool {wait:.0f}s")
            return "ratelimit"

        if resp.status_code >= 500:
            if kind == "dm":
                self.dm_cooldown_until = max(self.dm_cooldown_until, time.monotonic() + 1.5)
            elif kind == "title":
                self.title_cooldown_until = max(self.title_cooldown_until, time.monotonic() + 1.5)
            return "server_error"

        if resp.status_code == 200:
            self.mark_healthy()
            if kind == "dm":
                self.dm_rl_streak = 0
            elif kind == "title":
                self.title_rl_streak = 0
            else:
                self.poll_rl_streak = 0
        return "ok"

    async def send_dm(self, thread_id: str, text: str) -> str:
        if self.is_dead():
            return "fatal"
        if time.monotonic() < self.dm_cooldown_until:
            return "ratelimit"

        otid = generate_otid()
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
        }
        if self.csrf:
            payload["_csrftoken"] = self.csrf

        async def _do() -> str:
            async with self.dm_lock:
                if self.is_dead() or time.monotonic() < self.dm_cooldown_until:
                    return "ratelimit"
                try:
                    resp = await self.session.post(
                        f"{API_BASE}/direct_v2/threads/broadcast/text/",
                        data=payload,
                        allow_redirects=False,
                        timeout=REQ_TIMEOUT,
                    )
                except Exception as e:
                    print(f"[ACC#{self.index}!] send net: {type(e).__name__}")
                    self.dm_cooldown_until = max(
                        self.dm_cooldown_until, time.monotonic() + 3.0
                    )
                    return "error"
                self.sync_state(resp)
                state = self.check_response(resp, kind="dm")
                if state == "ok":
                    if resp.status_code == 200:
                        self.dm_sent += 1
                    else:
                        print(f"[ACC#{self.index}!] send {resp.status_code}: {resp.text[:140]}")
                        return "error"
                return state

        try:
            return await asyncio.wait_for(_do(), timeout=LOCK_TIMEOUT)
        except asyncio.TimeoutError:
            print(f"[ACC#{self.index}!] send hard-timeout {LOCK_TIMEOUT}s — releasing lock")
            return "error"

    async def update_title(self, thread_id: str, title: str) -> str:
        if self.is_dead():
            return "fatal"
        if time.monotonic() < self.title_cooldown_until:
            return "ratelimit"

        payload = {"title": title, "_uuid": self.device_uuid}
        if self.csrf:
            payload["_csrftoken"] = self.csrf

        async def _do() -> str:
            try:
                resp = await self.session.post(
                    f"{API_BASE}/direct_v2/threads/{thread_id}/update_title/",
                    data=payload,
                    allow_redirects=False,
                    timeout=REQ_TIMEOUT,
                )
            except Exception as e:
                print(f"[ACC#{self.index}!] title net: {type(e).__name__}")
                self.title_cooldown_until = max(
                    self.title_cooldown_until, time.monotonic() + 3.0
                )
                return "error"
            self.sync_state(resp)
            state = self.check_response(resp, kind="title")
            if state == "ok":
                if resp.status_code == 200:
                    self.title_sent += 1
                else:
                    print(f"[ACC#{self.index}!] title {resp.status_code}: {resp.text[:140]}")
                    return "error"
            return state

        try:
            return await asyncio.wait_for(_do(), timeout=LOCK_TIMEOUT)
        except asyncio.TimeoutError:
            print(f"[ACC#{self.index}!] title hard-timeout {LOCK_TIMEOUT}s")
            return "error"


class InstaBot:
    def __init__(self):
        chunks = split_sessions(RAW_COOKIES)
        if not chunks:
            raise RuntimeError("IG_COOKIE is empty.")

        self.accounts = [IGAccount(c, i + 1) for i, c in enumerate(chunks)]
        self.listener = self.accounts[0]

        self.owner_username = OWNER.lower()
        self.owner_id: str | None = OWNER if OWNER.isdigit() else None
        self.seen_set: set[str] = set()
        self.seen_order: deque[str] = deque()
        self.initialized = False
        self.inbox_params: dict | None = None

        self.cs_tasks: dict[str, asyncio.Task] = {}
        self.gcnc_tasks: dict[str, asyncio.Task] = {}

        print(f"[*] Loaded {len(self.accounts)} account(s) | Listener ID: {self.listener.bot_id}")

    def _alive_accounts(self) -> list[IGAccount]:
        return [a for a in self.accounts if not a.is_dead()]

    def _failover_listener(self) -> bool:
        for acc in self.accounts:
            if not acc.is_dead():
                self.listener = acc
                print(f"[*] Listener → ACC#{acc.index} (ID: {acc.bot_id})")
                return True
        return False

    def _mark_seen(self, item_id: str) -> bool:
        if item_id in self.seen_set:
            return False
        self.seen_set.add(item_id)
        self.seen_order.append(item_id)
        if len(self.seen_order) > 2500:
            self.seen_set.discard(self.seen_order.popleft())
        return True

    def _try_resolve_owner(self, data: dict):
        if self.owner_id:
            return
        viewer = data.get("viewer") or {}
        if str(viewer.get("username", "")).lower() == self.owner_username:
            self.owner_id = str(viewer.get("pk") or viewer.get("pk_id") or viewer.get("id"))
            print(f"[*] Resolved owner @{self.owner_username} -> ID {self.owner_id}")
            return

        for thread in data.get("inbox", {}).get("threads", []):
            for user in thread.get("users", []):
                if str(user.get("username", "")).lower() == self.owner_username:
                    self.owner_id = str(user.get("pk") or user.get("pk_id") or user.get("id"))
                    print(f"[*] Resolved owner @{self.owner_username} -> ID {self.owner_id}")
                    return

    async def _warm_account(self, acc: IGAccount):
        try:
            if not acc.csrf or acc.session.headers.get("X-IG-WWW-Claim") == "0":
                warm = await acc.session.get(
                    f"{API_BASE}/direct_v2/inbox/",
                    params={"limit": "1", "thread_message_limit": "1", "folder": "0"},
                    allow_redirects=False,
                    timeout=REQ_TIMEOUT,
                )
                acc.sync_state(warm)

            if acc.session.headers.get("X-IG-WWW-Claim") == "0":
                rr = await acc.session.get(
                    f"{API_BASE}/direct_v2/ranked_recipients/",
                    params={"mode": "raven", "show_threads": "true"},
                    allow_redirects=False,
                    timeout=REQ_TIMEOUT,
                )
                acc.sync_state(rr)

            if not acc.csrf:
                fh = await acc.session.get(
                    f"{API_BASE}/si/fetch_headers/",
                    params={"challenge_type": "signup", "guid": acc.device_uuid.replace("-", "")},
                    allow_redirects=False,
                    timeout=REQ_TIMEOUT,
                )
                acc.sync_state(fh)
        except Exception as e:
            print(f"[ACC#{acc.index}] warm failed: {type(e).__name__}")

    async def bootstrap(self) -> bool:
        for acc in self.accounts:
            try:
                me = await acc.session.get(
                    f"{API_BASE}/accounts/current_user/",
                    params={"edit": "true"},
                    allow_redirects=False,
                    timeout=REQ_TIMEOUT,
                )
                acc.sync_state(me)
                if acc.check_response(me, kind="poll") == "fatal":
                    continue
                if me.status_code == 200:
                    acc.username = me.json().get("user", {}).get("username", f"acc{acc.index}")

                await self._warm_account(acc)
                claim_ok = acc.session.headers.get("X-IG-WWW-Claim", "0") != "0"
                print(
                    f"[*] ACC#{acc.index} @{acc.username} "
                    f"| csrf={'OK' if acc.csrf else 'MISSING'} | claim={'OK' if claim_ok else '0'}"
                )
            except Exception as e:
                print(f"[ACC#{acc.index}] bootstrap error: {type(e).__name__}")
                acc.mark_fatal("bootstrap")

        if self.listener.is_dead() and not self._failover_listener():
            print("[!] No live listener at boot — poll loop will wait for recovery")
            return True  # don't exit; poll_inbox will handle waits

        url = f"{API_BASE}/direct_v2/inbox/"
        for idx, params in enumerate(INBOX_PARAM_PROFILES, start=1):
            try:
                resp = await self.listener.session.get(
                    url, params=params, allow_redirects=False, timeout=REQ_TIMEOUT
                )
            except Exception:
                continue
            self.listener.sync_state(resp)
            if self.listener.check_response(resp, kind="poll") == "fatal":
                if not self._failover_listener():
                    return True
                continue
            if resp.status_code == 200:
                self.inbox_params = params
                print(f"[*] Inbox connected (profile #{idx})")
                self._process_inbox_payload(resp.json())
                return True
            await asyncio.sleep(0.8)

        # fall back to default params
        self.inbox_params = INBOX_PARAM_PROFILES[-1]
        return True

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
            print(f"[*] Online | accs {len(self._alive_accounts())}/{len(self.accounts)} | threads {len(threads)} | owner {status}")

        return queued_cmds

    def _stop_cs(self, thread_id: str) -> bool:
        task = self.cs_tasks.pop(thread_id, None)
        if task and not task.done():
            task.cancel()
            print(f"[*] stopped ^cs ({thread_id[-6:]})")
            return True
        return False

    def _stop_gcnc(self, thread_id: str) -> bool:
        task = self.gcnc_tasks.pop(thread_id, None)
        if task and not task.done():
            task.cancel()
            print(f"[*] stopped ^gcnc ({thread_id[-6:]})")
            return True
        return False

    def _spawn(self, store: dict, thread_id: str, coro):
        task = asyncio.create_task(coro)
        store[thread_id] = task

        def _cleanup(t: asyncio.Task):
            if store.get(thread_id) is t:
                store.pop(thread_id, None)

        task.add_done_callback(_cleanup)

    def _cancel_all(self):
        for tid in list(self.cs_tasks.keys()):
            self._stop_cs(tid)
        for tid in list(self.gcnc_tasks.keys()):
            self._stop_gcnc(tid)

    async def _cs_round_robin_loop(self, thread_id: str, variants: list[str], delay: float):
        pool = list(range(len(variants)))
        random.shuffle(pool)
        idx = 0
        last_variant = -1
        acc_cursor = 0
        inflight: set[asyncio.Task] = set()

        try:
            while True:
                alive = self._alive_accounts()
                if not alive:
                    await asyncio.sleep(3.0)  # wait for recovery, DO NOT break
                    continue

                now = time.monotonic()
                chosen = None
                for offset in range(len(alive)):
                    candidate = alive[(acc_cursor + offset) % len(alive)]
                    if now >= candidate.dm_cooldown_until and not candidate.dm_lock.locked():
                        chosen = candidate
                        acc_cursor = (acc_cursor + offset + 1) % len(alive)
                        break

                if chosen is None:
                    soonest = min(
                        (a.dm_cooldown_until for a in alive if not a.dm_lock.locked()),
                        default=now + 2.0,
                    )
                    await asyncio.sleep(min(max(soonest - now, 0.3), 2.0))
                    continue

                # backpressure on in-flight sends
                if len(inflight) >= len(alive) * 2:
                    await asyncio.wait(inflight, return_when=asyncio.FIRST_COMPLETED)

                if idx >= len(pool):
                    random.shuffle(pool)
                    if pool and pool[0] == last_variant:
                        pool[0], pool[-1] = pool[-1], pool[0]
                    idx = 0

                v_idx = pool[idx]
                idx += 1
                last_variant = v_idx

                msg = salt_text(variants[v_idx])
                t = asyncio.create_task(chosen.send_dm(thread_id, msg))
                inflight.add(t)

                def _done(tt: asyncio.Task):
                    inflight.discard(tt)
                    if not tt.cancelled() and tt.exception():
                        print(f"[!] send_dm exception: {tt.exception()!r}")

                t.add_done_callback(_done)

                if delay > 0:
                    await asyncio.sleep(delay + random.uniform(0.02, max(delay * 0.15, 0.06)))
                else:
                    await asyncio.sleep(0.05)
        except asyncio.CancelledError:
            for t in list(inflight):
                if not t.done():
                    t.cancel()
            raise
        finally:
            print(f"[*] cs loop exited ({thread_id[-6:]})")

    async def _gcnc_round_robin_loop(self, thread_id: str, variants: list[str], delay: float):
        pool = list(range(len(variants)))
        random.shuffle(pool)
        idx = 0
        last_variant = -1
        acc_cursor = 0

        try:
            while True:
                alive = self._alive_accounts()
                if not alive:
                    await asyncio.sleep(3.0)  # wait for recovery
                    continue

                now = time.monotonic()
                chosen = None
                for offset in range(len(alive)):
                    candidate = alive[(acc_cursor + offset) % len(alive)]
                    if now >= candidate.title_cooldown_until:
                        chosen = candidate
                        acc_cursor = (acc_cursor + offset + 1) % len(alive)
                        break

                if chosen is None:
                    soonest = min(a.title_cooldown_until for a in alive)
                    await asyncio.sleep(min(max(soonest - now, 0.5), 3.0))
                    continue

                if idx >= len(pool):
                    random.shuffle(pool)
                    if pool and pool[0] == last_variant:
                        pool[0], pool[-1] = pool[-1], pool[0]
                    idx = 0

                v_idx = pool[idx]
                idx += 1
                last_variant = v_idx

                state = await chosen.update_title(thread_id, variants[v_idx])
                if state == "server_error":
                    await asyncio.sleep(1.5)
                    continue
                if state == "ratelimit":
                    continue

                if delay > 0:
                    await asyncio.sleep(delay + random.uniform(0.05, max(delay * 0.15, 0.1)))
                else:
                    await asyncio.sleep(0.05)
        except asyncio.CancelledError:
            raise
        finally:
            print(f"[*] gcnc loop exited ({thread_id[-6:]})")

    @staticmethod
    def _parse_text_and_delay(args: str, default_delay: float = 0.5) -> tuple[str, float]:
        delay = default_delay
        text = args
        split_tail = args.rsplit(" ", 1)
        if len(split_tail) == 2:
            try:
                delay = max(float(split_tail[1]), 0.0)
                text = split_tail[0].strip()
            except ValueError:
                pass
        return text, delay

    async def _reply(self, thread_id: str, text: str):
        seen_ids: set[int] = set()
        ordered: list[IGAccount] = []
        for acc in [self.listener, *self._alive_accounts()]:
            if id(acc) not in seen_ids:
                seen_ids.add(id(acc))
                ordered.append(acc)

        for acc in ordered:
            if acc.is_dead() or time.monotonic() < acc.dm_cooldown_until:
                continue
            state = await acc.send_dm(thread_id, text)
            if state == "ok":
                return

    async def handle_command(self, thread_id: str, raw_text: str):
        parts = raw_text[len(PREFIX):].strip().split(" ", 1)
        cmd = parts[0].lower()
        args = parts[1].strip() if len(parts) > 1 else ""

        if cmd == "ping":
            alive = self._alive_accounts()
            ready = sum(1 for a in alive if time.monotonic() >= a.dm_cooldown_until)
            await self._reply(thread_id, f"online ({ready}/{len(alive)} ready).")
        elif cmd == "status":
            now = time.monotonic()
            lines = []
            for a in self.accounts:
                if a.is_dead():
                    rem = int(a.fatal_until - now)
                    st = f"recovering {rem}s (streak {a.fatal_streak})"
                else:
                    dm_wait = max(0, int(a.dm_cooldown_until - now))
                    t_wait = max(0, int(a.title_cooldown_until - now))
                    st = f"dm:{dm_wait}s title:{t_wait}s" if (dm_wait or t_wait) else "ready"
                lines.append(f"ACC#{a.index} @{a.username}: {st} (dm:{a.dm_sent} title:{a.title_sent})")
            await self._reply(thread_id, "\n".join(lines))
        elif cmd == "reset":
            for a in self.accounts:
                a.reset_cooldowns()
            await self._reply(thread_id, "cooldowns cleared.")
        elif cmd == "say":
            if args:
                await self._reply(thread_id, args)
        elif cmd == "id":
            await self._reply(thread_id, f"thread: {thread_id}")
        elif cmd == "help":
            await self._reply(
                thread_id,
                "cmds: ^cs <msg> <sec> | ^uncs | ^gcnc <name> <sec> | ^ungcnc | ^stop | ^stopall | ^status | ^reset | ^say <msg> | ^ping | ^id",
            )
        elif cmd == "cs":
            if not args:
                return
            msg_text, delay = self._parse_text_and_delay(args, 0.5)
            if not msg_text:
                return
            self._stop_cs(thread_id)
            variants = build_cs_variants(msg_text)
            active = self._alive_accounts()
            print(f"[*] ^cs START ({thread_id[-6:]}) pool={len(active)} delay={delay}s '{msg_text}'")
            self._spawn(self.cs_tasks, thread_id,
                        self._cs_round_robin_loop(thread_id, variants, delay))
        elif cmd in ("uncs", "unspam"):
            self._stop_cs(thread_id)
        elif cmd == "gcnc":
            if not args:
                return
            gc_name, delay = self._parse_text_and_delay(args, 0.8)
            if not gc_name:
                return
            self._stop_gcnc(thread_id)
            variants = build_gcnc_variants(gc_name)
            active = self._alive_accounts()
            print(f"[*] ^gcnc START ({thread_id[-6:]}) pool={len(active)} delay={delay}s '{gc_name}'")
            self._spawn(self.gcnc_tasks, thread_id,
                        self._gcnc_round_robin_loop(thread_id, variants, delay))
        elif cmd == "ungcnc":
            self._stop_gcnc(thread_id)
        elif cmd == "stop":
            self._stop_cs(thread_id)
            self._stop_gcnc(thread_id)
        elif cmd == "stopall":
            self._cancel_all()

    async def poll_inbox(self):
        url = f"{API_BASE}/direct_v2/inbox/"
        error_streak = 0

        while True:
            if self.listener.is_dead():
                if not self._failover_listener():
                    print("[!] All accounts recovering — waiting 15s")
                    await asyncio.sleep(15.0)
                    continue

            try:
                now = time.monotonic()
                if now < self.listener.poll_cooldown_until:
                    await asyncio.sleep(min(self.listener.poll_cooldown_until - now, 4.0))
                    continue

                resp = await self.listener.session.get(
                    url, params=self.inbox_params, allow_redirects=False, timeout=REQ_TIMEOUT
                )
                self.listener.sync_state(resp)
                state = self.listener.check_response(resp, kind="poll")

                if state == "fatal":
                    if not self._failover_listener():
                        await asyncio.sleep(10.0)
                    continue

                if state == "ratelimit":
                    await asyncio.sleep(5.0)
                    continue

                if resp.status_code == 200:
                    error_streak = 0
                    for tid, text in self._process_inbox_payload(resp.json()):
                        print(f"[CMD] {text} ({tid[-6:]})")
                        asyncio.create_task(self.handle_command(tid, text))
                else:
                    error_streak += 1
                    print(f"[!] inbox {resp.status_code}: {resp.text[:160]}")
                    if error_streak >= 3:
                        await asyncio.sleep(8.0)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                print(f"[!] poll error: {type(e).__name__}: {e}")

            await asyncio.sleep(random.uniform(0.8, 1.3))

    async def run(self):
        try:
            await self.bootstrap()
            await self.poll_inbox()
        finally:
            self._cancel_all()
            for acc in self.accounts:
                try:
                    await acc.session.close()
                except Exception:
                    pass


async def main():
    attempt = 0
    while True:
        attempt += 1
        try:
            print(f"[SUP] starting bot (attempt {attempt})")
            await InstaBot().run()
            print("[SUP] run() returned — restarting in 5s")
            await asyncio.sleep(5)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            import traceback
            traceback.print_exc()
            backoff = min(5 * attempt, 60)
            print(f"[SUP] crash: {type(e).__name__} — restart in {backoff}s")
            await asyncio.sleep(backoff)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("[SUP] keyboard interrupt — exiting")
