# ig_bot.py — patched & optimized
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
from http.cookies import SimpleCookie
from urllib.parse import unquote

from curl_cffi.requests import AsyncSession

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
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
FATAL_CAP = 1800.0
INITIAL_CMD_WINDOW_SEC = 60.0  # process commands up to 60s old on first poll

# Preferred impersonation target; falls back at session construction time.
IMPERSONATE = "chrome124"

# Higher thread_message_limit so we don't silently drop commands.
INBOX_PARAM_PROFILES = [
    {
        "visual_message_return_type": "unseen",
        "thread_message_limit": "20",
        "persistentBadging": "true",
        "limit": "20",
        "folder": "0",
        "is_prefetching": "false",
    },
    {"limit": "20", "thread_message_limit": "20", "folder": "0"},
    {"limit": "10", "thread_message_limit": "20", "folder": "0"},
    {},
]


# ---------------------------------------------------------------------------
# Parsing helpers
# ---------------------------------------------------------------------------
def split_sessions(raw: str) -> list[str]:
    raw = raw.strip()
    if not raw:
        return []
    if "|||" in raw:
        return [c.strip() for c in raw.split("|||") if c.strip()]

    lines = [ln.strip() for ln in raw.splitlines() if ln.strip()]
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
    # Separate multi-line inputs with a semicolon instead of gluing lines.
    cleaned = cleaned.replace("\r", ";").replace("\n", ";")
    cleaned = re.sub(r";\s*;+", ";", cleaned)

    if "=" not in cleaned:
        val = cleaned.strip("; ")
        return {"sessionid": val} if val else {}

    cookies = {}
    for part in cleaned.split(";"):
        part = part.strip()
        if "=" in part:
            k, v = part.split("=", 1)
            k, v = k.strip(), v.strip()
            if k:
                cookies[k] = v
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
    # IG group-chat titles are often capped ~75 chars; 95 tended to 400.
    return [f"{base_name} - {e}"[:max_chars] for e in EMOJIS]


# ---------------------------------------------------------------------------
# Account
# ---------------------------------------------------------------------------
class IGAccount:
    def __init__(self, raw_cookie: str, index: int):
        self.index = index
        self.username = f"acc{index}"
        self.cookies = parse_cookies(raw_cookie)

        raw_sid = self.cookies.get("sessionid", "")
        if not raw_sid:
            raise RuntimeError(f"Session #{index} is missing 'sessionid'.")

        # Keep both forms: raw for the Cookie header, decoded for IGT:2 blob.
        self.raw_sessionid = raw_sid
        self.sessionid = unquote(raw_sid)
        self.bot_id = self.cookies.get("ds_user_id") or self.sessionid.split(":")[0]
        self.csrf = self.cookies.get("csrftoken", "")
        self.mid = self.cookies.get("mid", "")

        # Recovery / rate-limit state
        self.fatal_until = 0.0
        self.fatal_streak = 0
        self.dm_cooldown_until = 0.0
        self.title_cooldown_until = 0.0
        self.poll_cooldown_until = 0.0
        self.dm_rl_streak = 0
        self.title_rl_streak = 0
        self.poll_rl_streak = 0

        self.dm_sent = 0
        self.title_sent = 0
        self.dm_lock = asyncio.Lock()
        self.title_lock = asyncio.Lock()

        # Auth blob uses the *decoded* sessionid (colon form), which is what
        # Instagram expects inside the IGT:2 payload.
        auth_payload = json.dumps(
            {"ds_user_id": self.bot_id, "sessionid": self.sessionid},
            separators=(",", ":"),
        )
        self.auth_header = "Bearer IGT:2:" + base64.b64encode(auth_payload.encode()).decode()

        seed = self.bot_id or self.sessionid[:16]
        self.device_uuid = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"ig-dev-{seed}"))
        self.android_id = "android-" + hashlib.md5(seed.encode()).hexdigest()[:16]
        self.pigeon_session = f"UFS-{uuid.uuid4()}-0"

        # Source of truth for cookie header (explicit, not implicit jar).
        self._cookie_parts = dict(self.cookies)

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
            "Cookie": self._cookie_header(),
        }
        if self.mid:
            headers["X-MID"] = self.mid

        self.session = self._build_session(headers)

    # -- session construction with curl_cffi version fallbacks --------------
    def _build_session(self, headers):
        base = dict(default_headers=False, headers=headers)
        for imp in (IMPERSONATE, "chrome120", "chrome116", "chrome110", None):
            for mc in (10, None):
                kw = dict(base)
                if imp:
                    kw["impersonate"] = imp
                if mc:
                    kw["max_clients"] = mc
                try:
                    return AsyncSession(**kw)
                except (TypeError, ValueError):
                    continue
        raise RuntimeError("Incompatible curl_cffi — no supported AsyncSession config")

    def _cookie_header(self) -> str:
        return "; ".join(f"{k}={v}" for k, v in self._cookie_parts.items())

    # -- health ------------------------------------------------------------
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

    def _cool(self, kind: str, seconds: float):
        now = time.monotonic()
        if kind == "dm":
            self.dm_cooldown_until = max(self.dm_cooldown_until, now + seconds)
        elif kind == "title":
            self.title_cooldown_until = max(self.title_cooldown_until, now + seconds)
        else:
            self.poll_cooldown_until = max(self.poll_cooldown_until, now + seconds)

    def _reset_streak(self, kind: str):
        if kind == "dm":
            self.dm_rl_streak = 0
        elif kind == "title":
            self.title_rl_streak = 0
        else:
            self.poll_rl_streak = 0

    def _escalate(self, kind: str, code, feedback: bool = False):
        now = time.monotonic()
        if kind == "dm":
            self.dm_rl_streak += 1
            if feedback or code == 1404006:
                steps = (300.0, 900.0, 1800.0, 3600.0, FATAL_CAP)
                wait = steps[min(self.dm_rl_streak - 1, len(steps) - 1)]
            else:
                wait = min(20.0 * (2 ** (self.dm_rl_streak - 1)), 180.0)
            self.dm_cooldown_until = now + wait
            print(f"[ACC#{self.index}!] DM block — rest {wait:.0f}s (streak {self.dm_rl_streak})")
        elif kind == "title":
            self.title_rl_streak += 1
            wait = min(30.0 * (2 ** (self.title_rl_streak - 1)), 600.0)
            self.title_cooldown_until = now + wait
            print(f"[ACC#{self.index}!] Title block — rest {wait:.0f}s")
        else:
            self.poll_rl_streak += 1
            wait = min(10.0 * (2 ** (self.poll_rl_streak - 1)), 120.0)
            self.poll_cooldown_until = now + wait
            print(f"[ACC#{self.index}!] Poll throttle — cool {wait:.0f}s")

    def reset_cooldowns(self):
        self.dm_cooldown_until = 0.0
        self.title_cooldown_until = 0.0
        self.poll_cooldown_until = 0.0
        self.dm_rl_streak = 0
        self.title_rl_streak = 0
        self.poll_rl_streak = 0

    # -- response handling -------------------------------------------------
    def sync_state(self, resp):
        try:
            lower = {k.lower(): v for k, v in resp.headers.items()}
        except Exception:
            lower = {}

        new_claim = lower.get("x-ig-set-www-claim")
        if new_claim and new_claim != "0":
            self.session.headers["X-IG-WWW-Claim"] = new_claim

        updated = False

        def _apply(name: str, value: str):
            nonlocal updated
            nl = name.lower()
            if nl not in ("csrftoken", "mid", "sessionid", "ds_user_id", "rur"):
                return
            if self._cookie_parts.get(name) != value:
                self._cookie_parts[name] = value
                updated = True
            if nl == "csrftoken":
                self.csrf = value
                self.session.headers["X-CSRFToken"] = value
            elif nl == "mid":
                self.mid = value
                self.session.headers["X-MID"] = value

        # Preferred source: response cookie jar.
        try:
            if resp.cookies:
                for name, value in resp.cookies.items():
                    if name and value:
                        _apply(name, value)
        except Exception:
            pass

        # Fallback: parse raw set-cookie headers.
        try:
            get_list = getattr(resp.headers, "get_list", None)
            set_cookies = get_list("set-cookie") if get_list else []
        except Exception:
            set_cookies = []
        for sc in set_cookies:
            try:
                jar = SimpleCookie()
                jar.load(sc)
                for name, morsel in jar.items():
                    _apply(name, morsel.value)
            except Exception:
                continue

        if updated:
            self.session.headers["Cookie"] = self._cookie_header()

    def check_response(self, resp, kind: str = "poll") -> str:
        text = resp.text
        body = text.lower()

        # Pre-parse error_code once (used for escalation).
        code = None
        if resp.status_code != 200 or '"status":"fail"' in body.replace(" ", ""):
            code = extract_error_code(text)

        # 1) Redirects: only fatal if they point to auth challenges.
        if resp.status_code in (301, 302, 307, 308):
            loc = (resp.headers.get("location", "") or "").lower()
            if any(x in loc for x in ("login", "challenge", "checkpoint")):
                self.mark_fatal(f"auth-redirect {resp.status_code}")
                return "fatal"
            self._cool(kind, 3.0)
            return "error"

        # 2) Hard auth failures.
        if resp.status_code == 401:
            self.mark_fatal("auth 401")
            print(f"[ACC#{self.index}!] auth body: {text[:180]}")
            return "fatal"
        if any(f in body for f in ("challenge_required", "checkpoint_required", "login_required")):
            self.mark_fatal("challenge")
            print(f"[ACC#{self.index}!] auth body: {text[:180]}")
            return "fatal"

        # 3) Rate-limit signals on any status.
        feedback = "feedback_required" in body
        if resp.status_code in (403, 429) or feedback or "please wait a few minutes" in body:
            self._escalate(kind, code, feedback=feedback)
            return "ratelimit"

        # 4) Server errors.
        if resp.status_code >= 500:
            self._cool(kind, 1.5)
            return "server_error"

        # 5) 200 but body signals an error — do NOT count as a successful send.
        if resp.status_code == 200:
            if code is not None or '"status":"fail"' in body.replace(" ", ""):
                self._escalate(kind, code, feedback=feedback)
                return "ratelimit"
            self.mark_healthy()
            self._reset_streak(kind)
            return "ok"

        # 6) Anything else.
        if resp.status_code >= 400:
            self._cool(kind, 2.0)
            return "error"
        return "ok"

    # -- sending -----------------------------------------------------------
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
                    resp = await asyncio.wait_for(
                        self.session.post(
                            f"{API_BASE}/direct_v2/threads/broadcast/text/",
                            data=payload,
                            allow_redirects=False,
                            timeout=REQ_TIMEOUT,
                        ),
                        timeout=REQ_TIMEOUT + 2.0,
                    )
                except asyncio.TimeoutError:
                    print(f"[ACC#{self.index}!] send timeout")
                    self._cool("dm", 3.0)
                    return "error"
                except Exception as e:
                    print(f"[ACC#{self.index}!] send net: {type(e).__name__}")
                    self._cool("dm", 3.0)
                    return "error"
                self.sync_state(resp)
                state = self.check_response(resp, kind="dm")
                if state == "ok":
                    self.dm_sent += 1
                return state

        try:
            return await asyncio.wait_for(_do(), timeout=LOCK_TIMEOUT)
        except asyncio.TimeoutError:
            print(f"[ACC#{self.index}!] send hard-timeout {LOCK_TIMEOUT}s")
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
            async with self.title_lock:  # serialise title updates per account
                if self.is_dead() or time.monotonic() < self.title_cooldown_until:
                    return "ratelimit"
                try:
                    resp = await asyncio.wait_for(
                        self.session.post(
                            f"{API_BASE}/direct_v2/threads/{thread_id}/update_title/",
                            data=payload,
                            allow_redirects=False,
                            timeout=REQ_TIMEOUT,
                        ),
                        timeout=REQ_TIMEOUT + 2.0,
                    )
                except asyncio.TimeoutError:
                    print(f"[ACC#{self.index}!] title timeout")
                    self._cool("title", 3.0)
                    return "error"
                except Exception as e:
                    print(f"[ACC#{self.index}!] title net: {type(e).__name__}")
                    self._cool("title", 3.0)
                    return "error"
                self.sync_state(resp)
                state = self.check_response(resp, kind="title")
                if state == "ok":
                    self.title_sent += 1
                return state

        try:
            return await asyncio.wait_for(_do(), timeout=LOCK_TIMEOUT)
        except asyncio.TimeoutError:
            print(f"[ACC#{self.index}!] title hard-timeout {LOCK_TIMEOUT}s")
            return "error"


# ---------------------------------------------------------------------------
# Bot
# ---------------------------------------------------------------------------
class InstaBot:
    def __init__(self):
        raw_cookies = os.environ.get("IG_COOKIE", "").strip()
        owner_env = os.environ.get("OWNER", "").strip().lstrip("@")
        if not raw_cookies:
            raise RuntimeError("Missing required env var: IG_COOKIE")
        if not owner_env:
            raise RuntimeError("Missing required env var: OWNER")

        chunks = split_sessions(raw_cookies)
        if not chunks:
            raise RuntimeError("IG_COOKIE parsed to zero sessions.")

        self.accounts: list[IGAccount] = []
        for i, c in enumerate(chunks):
            try:
                self.accounts.append(IGAccount(c, i + 1))
            except Exception as e:
                print(f"[!] Failed to init account #{i + 1}: {e}")
        if not self.accounts:
            raise RuntimeError("No usable accounts after parsing IG_COOKIE.")
        self.listener = self.accounts[0]

        self.owner_username = owner_env.lower()
        self.owner_id: str | None = owner_env if owner_env.isdigit() else None

        self.seen_set: set[str] = set()
        self.seen_order: deque[str] = deque()
        self.initialized = False
        self.inbox_params: dict | None = None

        self.cs_tasks: dict[str, asyncio.Task] = {}
        self.gcnc_tasks: dict[str, asyncio.Task] = {}
        self.cs_lock = asyncio.Lock()
        self.gcnc_lock = asyncio.Lock()

        self.cmd_tasks: set[asyncio.Task] = set()
        self.thread_cmd_locks: dict[str, asyncio.Lock] = {}

        print(f"[*] Loaded {len(self.accounts)} account(s) | Listener ID: {self.listener.bot_id}")
        if not self.owner_id:
            print(f"[*] Owner is @{self.owner_username} (will resolve via inbox)")

    # -- helpers -----------------------------------------------------------
    def _alive_accounts(self) -> list[IGAccount]:
        return [a for a in self.accounts if not a.is_dead()]

    async def _failover_listener(self) -> bool:
        for acc in self.accounts:
            if acc.is_dead():
                continue
            if acc is self.listener:
                return True
            self.listener = acc
            print(f"[*] Listener → ACC#{acc.index} (ID: {acc.bot_id})")
            await self._warm_account(acc)
            return True
        return False

    def _mark_seen(self, item_id) -> bool:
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
        for thread in data.get("inbox", {}).get("threads", []):
            for user in thread.get("users", []):
                if str(user.get("username", "")).lower() == self.owner_username:
                    pk = user.get("pk") or user.get("pk_id") or user.get("id")
                    if pk:
                        self.owner_id = str(pk)
                        print(f"[*] Resolved owner @{self.owner_username} -> ID {self.owner_id}")
                        return

    def _spawn_cmd(self, thread_id: str, text: str):
        lock = self.thread_cmd_locks.setdefault(thread_id, asyncio.Lock())

        async def _run():
            async with lock:
                try:
                    await self.handle_command(thread_id, text)
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    print(f"[!] cmd error ({thread_id[-6:]}): {type(e).__name__}: {e}")

        t = asyncio.create_task(_run())
        self.cmd_tasks.add(t)
        t.add_done_callback(self.cmd_tasks.discard)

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
        return task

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
                    params={"challenge_type": "signup",
                            "guid": acc.device_uuid.replace("-", "")},
                    allow_redirects=False,
                    timeout=REQ_TIMEOUT,
                )
                acc.sync_state(fh)
        except Exception as e:
            print(f"[ACC#{acc.index}] warm failed: {type(e).__name__}")

    async def _reply(self, thread_id: str, text: str) -> bool:
        ordered = [self.listener] + [a for a in self.accounts if a is not self.listener]
        for acc in ordered:
            if acc.is_dead():
                continue
            if time.monotonic() < acc.dm_cooldown_until:
                continue
            state = await acc.send_dm(thread_id, text)
            if state == "ok":
                return True
        print(f"[!] reply failed ({thread_id[-6:]}): all accounts on cooldown/dead")
        return False

    # -- bootstrap ---------------------------------------------------------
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
                    try:
                        uname = me.json().get("user", {}).get("username")
                        if uname:
                            acc.username = uname
                    except Exception:
                        pass

                await self._warm_account(acc)
                claim_ok = acc.session.headers.get("X-IG-WWW-Claim", "0") != "0"
                print(f"[*] ACC#{acc.index} @{acc.username} "
                      f"| csrf={'OK' if acc.csrf else 'MISSING'} "
                      f"| claim={'OK' if claim_ok else '0'}")
            except Exception as e:
                print(f"[ACC#{acc.index}] bootstrap error: {type(e).__name__}")
                # Transient network errors shouldn't take the account offline.
                if not any(k in type(e).__name__ for k in
                           ("Timeout", "Connection", "Network", "SSL")):
                    acc.mark_fatal("bootstrap")

        if self.listener.is_dead():
            if not await self._failover_listener():
                print("[!] No live listener at boot — poll loop will wait for recovery")
                return True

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
                if not await self._failover_listener():
                    return True
                continue
            if resp.status_code == 200:
                self.inbox_params = params
                print(f"[*] Inbox connected (profile #{idx})")
                self._process_inbox_payload(resp.json())
                return True
            await asyncio.sleep(0.8)

        self.inbox_params = INBOX_PARAM_PROFILES[-1]
        return True

    # -- inbox processing --------------------------------------------------
    def _process_inbox_payload(self, data: dict) -> list[tuple[str, str]]:
        self._try_resolve_owner(data)
        threads = data.get("inbox", {}).get("threads", [])
        queued: list[tuple[str, str]] = []

        our_ids = {str(a.bot_id) for a in self.accounts}
        cutoff_us = (
            (time.time() - INITIAL_CMD_WINDOW_SEC) * 1_000_000
            if not self.initialized else 0
        )

        for thread in threads:
            tid = str(thread["thread_id"])
            for item in reversed(thread.get("items", [])):
                item_id = item.get("item_id")
                if not item_id or not self._mark_seen(item_id):
                    continue

                # On the first successful poll, only handle *recent* commands.
                ts = item.get("timestamp") or 0
                if cutoff_us and ts and ts < cutoff_us:
                    continue

                sender_id = str(item.get("user_id", ""))
                if sender_id in our_ids:
                    continue  # never react to our own messages

                text = item.get("text", "")
                if (self.owner_id and sender_id == self.owner_id
                        and isinstance(text, str) and text.startswith(PREFIX)):
                    queued.append((tid, text))

        if not self.initialized:
            self.initialized = True
            status = (f"ID {self.owner_id}" if self.owner_id
                      else f"waiting for @{self.owner_username}")
            print(f"[*] Online | accs {len(self._alive_accounts())}/{len(self.accounts)}"
                  f" | threads {len(threads)} | owner {status}")

        return queued

    # -- looping workers ---------------------------------------------------
    async def _cs_round_robin_loop(self, thread_id: str, variants: list[str], delay: float):
        n = len(variants)
        pool = list(range(n))
        random.shuffle(pool)
        idx = 0
        last_variant = -1
        acc_cursor = 0
        inflight: set[asyncio.Task] = set()

        jitter_min = 0.02
        jitter_max = max(delay * 0.15, 0.06)

        try:
            while True:
                alive = self._alive_accounts()
                if not alive:
                    await asyncio.sleep(3.0)
                    continue

                now = time.monotonic()
                n_alive = len(alive)
                chosen = None
                for offset in range(n_alive):
                    cand = alive[(acc_cursor + offset) % n_alive]
                    if now >= cand.dm_cooldown_until and not cand.dm_lock.locked():
                        chosen = cand
                        acc_cursor = (acc_cursor + offset + 1) % n_alive
                        break

                if chosen is None:
                    soonest = now + 2.0
                    for a in alive:
                        if not a.dm_lock.locked() and a.dm_cooldown_until < soonest:
                            soonest = a.dm_cooldown_until
                    await asyncio.sleep(min(max(soonest - now, 0.3), 2.0))
                    continue

                if len(inflight) >= n_alive * 2:
                    await asyncio.wait(inflight, return_when=asyncio.FIRST_COMPLETED)

                if idx >= n:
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
                    if tt.cancelled():
                        return
                    exc = tt.exception()
                    if exc:
                        print(f"[!] send_dm exception: {exc!r}")

                t.add_done_callback(_done)

                if delay > 0:
                    await asyncio.sleep(delay + random.uniform(jitter_min, jitter_max))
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
        n = len(variants)
        pool = list(range(n))
        random.shuffle(pool)
        idx = 0
        last_variant = -1
        acc_cursor = 0

        try:
            while True:
                alive = self._alive_accounts()
                if not alive:
                    await asyncio.sleep(3.0)
                    continue

                now = time.monotonic()
                chosen = None
                n_alive = len(alive)
                for offset in range(n_alive):
                    cand = alive[(acc_cursor + offset) % n_alive]
                    if now >= cand.title_cooldown_until and not cand.title_lock.locked():
                        chosen = cand
                        acc_cursor = (acc_cursor + offset + 1) % n_alive
                        break

                if chosen is None:
                    soonest = now + 3.0
                    for a in alive:
                        if not a.title_lock.locked() and a.title_cooldown_until < soonest:
                            soonest = a.title_cooldown_until
                    await asyncio.sleep(min(max(soonest - now, 0.5), 3.0))
                    continue

                if idx >= n:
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

    # -- command handling --------------------------------------------------
    @staticmethod
    def _parse_text_and_delay(args: str, default_delay: float = 0.5) -> tuple[str, float]:
        delay = default_delay
        text = args
        tail = args.rsplit(" ", 1)
        if len(tail) == 2:
            try:
                delay = max(float(tail[1]), 0.0)
                text = tail[0].strip()
            except ValueError:
                pass
        return text, delay

    async def handle_command(self, thread_id: str, raw_text: str):
        body = raw_text[len(PREFIX):].strip()
        if not body:
            return
        parts = body.split(" ", 1)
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
                    st = f"recovering {int(a.fatal_until - now)}s (streak {a.fatal_streak})"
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
                "cmds: ^cs <msg> <sec> | ^uncs | ^gcnc <name> <sec> | ^ungcnc | "
                "^stop | ^stopall | ^status | ^reset | ^say <msg> | ^ping | ^id",
            )
        elif cmd == "cs":
            if not args:
                return
            msg_text, delay = self._parse_text_and_delay(args, 0.5)
            if not msg_text:
                return
            async with self.cs_lock:
                self._stop_cs(thread_id)
                variants = build_cs_variants(msg_text)
                self._spawn(self.cs_tasks, thread_id,
                            self._cs_round_robin_loop(thread_id, variants, delay))
            print(f"[*] ^cs START ({thread_id[-6:]}) delay={delay}s '{msg_text}'")
        elif cmd in ("uncs", "unspam"):
            stopped = self._stop_cs(thread_id)
            await self._reply(thread_id, "^cs stopped." if stopped else "no ^cs running.")
        elif cmd == "gcnc":
            if not args:
                return
            gc_name, delay = self._parse_text_and_delay(args, 0.8)
            if not gc_name:
                return
            async with self.gcnc_lock:
                self._stop_gcnc(thread_id)
                variants = build_gcnc_variants(gc_name)
                self._spawn(self.gcnc_tasks, thread_id,
                            self._gcnc_round_robin_loop(thread_id, variants, delay))
            print(f"[*] ^gcnc START ({thread_id[-6:]}) delay={delay}s '{gc_name}'")
        elif cmd == "ungcnc":
            stopped = self._stop_gcnc(thread_id)
            await self._reply(thread_id, "^gcnc stopped." if stopped else "no ^gcnc running.")
        elif cmd == "stop":
            s1 = self._stop_cs(thread_id)
            s2 = self._stop_gcnc(thread_id)
            if s1 or s2:
                await self._reply(thread_id, "stopped.")
        elif cmd == "stopall":
            await self._cancel_all()
            await self._reply(thread_id, "all loops stopped.")

    # -- polling -----------------------------------------------------------
    async def poll_inbox(self):
        url = f"{API_BASE}/direct_v2/inbox/"
        error_streak = 0
        param_retry_at = 0.0
        profile_idx = INBOX_PARAM_PROFILES.index(self.inbox_params) if self.inbox_params in INBOX_PARAM_PROFILES else len(INBOX_PARAM_PROFILES) - 1

        while True:
            if self.listener.is_dead():
                if not await self._failover_listener():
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
                    if not await self._failover_listener():
                        await asyncio.sleep(10.0)
                    continue
                if state == "ratelimit":
                    await asyncio.sleep(5.0)
                    continue

                if resp.status_code == 200:
                    error_streak = 0
                    for tid, text in self._process_inbox_payload(resp.json()):
                        print(f"[CMD] {text} ({tid[-6:]})")
                        self._spawn_cmd(tid, text)
                else:
                    error_streak += 1
                    print(f"[!] inbox {resp.status_code}: {resp.text[:160]}")
                    if error_streak >= 3 and now >= param_retry_at:
                        profile_idx = (profile_idx + 1) % len(INBOX_PARAM_PROFILES)
                        self.inbox_params = INBOX_PARAM_PROFILES[profile_idx]
                        print(f"[*] inbox params → profile #{profile_idx + 1}")
                        param_retry_at = now + 60.0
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
            await self._cancel_all()
            for acc in self.accounts:
                try:
                    await acc.session.close()
                except Exception:
                    pass


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
async def main():
    attempt = 0
    while True:
        attempt += 1
        started = time.monotonic()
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
            uptime = time.monotonic() - started
            if uptime > 120:  # healthy long run → reset backoff
                attempt = 1
            backoff = min(5 * attempt, 60)
            print(f"[SUP] crash: {type(e).__name__} — restart in {backoff}s")
            await asyncio.sleep(backoff)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("[SUP] keyboard interrupt — exiting")
