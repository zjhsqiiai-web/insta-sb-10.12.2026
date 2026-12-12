# main.py — pure-speed Railway worker for IG GC spam
import asyncio, base64, hashlib, json, os, random, re, signal, sys, time, uuid
from collections import deque
from http.cookies import SimpleCookie
from urllib.parse import unquote

from aiohttp import web
from curl_cffi.requests import AsyncSession

# ---------------------------------------------------------------------------
# Tuning — the speed knobs
# ---------------------------------------------------------------------------
PREFIX = "^"
API_BASE = "https://i.instagram.com/api/v1"
ANDROID_UA = (
    "Instagram 449.0.0.52.84 Android (33/13; 480dpi; 1080x2400; "
    "Samsung; SM-S918B; dm3q; qcom; en_US; 658957819)"
)

# How many DM streams per account.  curl_cffi multiplexes over HTTP/2;
# 64 streams on one TLS connection ≈ RTT/64 effective per message.
MAX_CONCURRENCY = int(os.environ.get("MAX_CONCURRENCY", "64"))
REQ_TIMEOUT = 12.0
FATAL_CAP = 1800.0
INITIAL_CMD_WINDOW_SEC = 10.0  # short so redeploy doesn't replay old cmds
STATE_PATH = os.environ.get("STATE_PATH", "/data/state.json")

EMOJIS = [
    "🔥","⚡","💀","👑","🩸","☠️","😈","🎯","💥","🚀",
    "🖤","⚔️","👁️","🌪️","💎","🐍","🦅","☄️","🔱","💣",
    "🥶","🦇","🕸️","🧨","🐉","🌋","💫","🏴","⛓️","🎭",
]
ZW_CHARS = ("\u200b", "\u200c", "\u2060")

INBOX_PARAM_PROFILES = [
    {"visual_message_return_type":"unseen","thread_message_limit":"50",
     "persistentBadging":"true","limit":"20","folder":"0","is_prefetching":"false"},
    {"limit":"20","thread_message_limit":"50","folder":"0"},
    {"limit":"10","thread_message_limit":"50","folder":"0"},
    {},
]

# ---------------------------------------------------------------------------
# State persistence (Railway redeploys)
# ---------------------------------------------------------------------------
def load_state() -> dict:
    try:
        with open(STATE_PATH) as f: return json.load(f)
    except Exception: return {}

def save_state(state: dict):
    try:
        os.makedirs(os.path.dirname(STATE_PATH), exist_ok=True)
        tmp = STATE_PATH + ".tmp"
        with open(tmp, "w") as f: json.dump(state, f)
        os.replace(tmp, STATE_PATH)
    except Exception as e:
        print(f"[!] state save: {e!r}", flush=True)

# ---------------------------------------------------------------------------
# Cookie helpers
# ---------------------------------------------------------------------------
def split_sessions(raw: str) -> list[str]:
    raw = raw.strip()
    if not raw: return []
    if "|||" in raw: return [c.strip() for c in raw.split("|||") if c.strip()]
    lines = [ln.strip() for ln in raw.splitlines() if ln.strip()]
    if len(lines) > 1:
        out = []
        for line in lines:
            if ";" not in line and "," in line:
                out.extend(p.strip() for p in line.split(",") if p.strip())
            else: out.append(line)
        return out
    if ";" not in raw or raw.count("sessionid=") > 1:
        return [p.strip() for p in raw.split(",") if p.strip()]
    return [raw]

def parse_cookies(raw: str) -> dict:
    cleaned = raw.strip().strip('"').strip("'")
    cleaned = re.sub(r"^cookie\s*:\s*", "", cleaned, flags=re.I)
    cleaned = cleaned.replace("\r", ";").replace("\n", ";")
    cleaned = re.sub(r";\s*;+", ";", cleaned)
    if "=" not in cleaned:
        v = cleaned.strip("; ")
        return {"sessionid": v} if v else {}
    cookies = {}
    for part in cleaned.split(";"):
        if "=" in part:
            k, v = part.split("=", 1)
            k, v = k.strip(), v.strip()
            if k: cookies[k] = v
    return cookies

def generate_otid() -> str:
    return str((int(time.time() * 1000) << 22) | random.getrandbits(22))

def extract_error_code(text: str):
    try:
        d = json.loads(text)
        c = d.get("error_code") or (d.get("payload") or {}).get("error_code")
        return int(c) if c is not None else None
    except Exception: return None

def salt_text(text: str) -> str:
    if not text: return text
    salt = "".join(random.choices(ZW_CHARS, k=random.randint(2, 4)))
    if " " not in text: return text + salt
    parts = text.split(" ")
    parts[random.randrange(len(parts))] += salt
    return " ".join(parts)

def build_cs_variants(base: str, max_chars: int = 880, max_lines: int = 15) -> list[str]:
    variants = []
    for e in EMOJIS:
        line = f"{base} - {e}"
        lines, total = [], 0
        for _ in range(max_lines):
            added = len(line) if not lines else len(line) + 2
            if total + added > max_chars: break
            lines.append(line); total += added
        variants.append("\n\n".join(lines) if lines else line[:max_chars])
    return variants

def build_gcnc_variants(base: str, max_chars: int = 75) -> list[str]:
    return [f"{base} - {e}"[:max_chars] for e in EMOJIS]

# ---------------------------------------------------------------------------
# Account — no lock, high concurrency, semaphore only to bound tasks
# ---------------------------------------------------------------------------
class IGAccount:
    def __init__(self, raw_cookie: str, index: int, overrides: dict | None = None):
        overrides = overrides or {}
        self.index = index
        self.username = f"acc{index}"
        self.cookies = parse_cookies(raw_cookie)
        raw_sid = self.cookies.get("sessionid", "")
        if not raw_sid: raise RuntimeError(f"Session #{index} missing sessionid")
        self.raw_sessionid = raw_sid
        self.sessionid = unquote(raw_sid)
        self.bot_id = self.cookies.get("ds_user_id") or self.sessionid.split(":")[0]
        self.csrf = self.cookies.get("csrftoken", "")
        self.mid = self.cookies.get("mid", "")

        self.fatal_until = 0.0; self.fatal_streak = 0
        self.dm_cooldown_until = 0.0; self.title_cooldown_until = 0.0
        self.poll_cooldown_until = 0.0
        self.dm_rl_streak = 0; self.title_rl_streak = 0; self.poll_rl_streak = 0
        self.dm_sent = 0; self.title_sent = 0

        # ---- SPEED: semaphore instead of Lock ----
        self.dm_sem = asyncio.Semaphore(MAX_CONCURRENCY)
        self.title_sem = asyncio.Semaphore(MAX_CONCURRENCY)

        auth = json.dumps({"ds_user_id": self.bot_id, "sessionid": self.sessionid},
                          separators=(",", ":"))
        self.auth_header = "Bearer IGT:2:" + base64.b64encode(auth.encode()).decode()

        seed = self.bot_id or self.sessionid[:16]
        self.device_uuid = overrides.get("device") or str(
            uuid.uuid5(uuid.NAMESPACE_DNS, f"ig-dev-{seed}"))
        self.android_id = overrides.get("android") or (
            "android-" + hashlib.md5(seed.encode()).hexdigest()[:16])
        self.pigeon_session = overrides.get("pigeon") or (
            f"UFS-{uuid.uuid5(uuid.NAMESPACE_DNS, f'ig-pigeon-{seed}')}-0")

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
        if self.mid: headers["X-MID"] = self.mid
        self.session = self._build_session(headers)

    def _build_session(self, headers):
        proxy = os.environ.get("PROXY", "").strip()
        base = dict(default_headers=False, headers=headers)
        if proxy: base["proxies"] = {"https": proxy, "http": proxy}
        for imp in ("chrome124","chrome120","chrome116","chrome110",None):
            for mc in (MAX_CONCURRENCY + 8, None):
                kw = dict(base)
                if imp: kw["impersonate"] = imp
                if mc: kw["max_clients"] = mc
                try: return AsyncSession(**kw)
                except (TypeError, ValueError): continue
        raise RuntimeError("curl_cffi incompatible")

    def _cookie_header(self) -> str:
        return "; ".join(f"{k}={v}" for k, v in self._cookie_parts.items())

    def is_dead(self) -> bool:
        return time.monotonic() < self.fatal_until

    def mark_fatal(self, why: str):
        self.fatal_streak += 1
        wait = min(60.0 * (2 ** (self.fatal_streak - 1)), FATAL_CAP)
        self.fatal_until = time.monotonic() + wait
        print(f"[ACC#{self.index}!] FATAL #{self.fatal_streak} ({why}) offline {wait:.0f}s", flush=True)

    def mark_healthy(self):
        self.fatal_until = 0.0; self.fatal_streak = 0

    def _cool(self, kind: str, sec: float):
        now = time.monotonic()
        if kind == "dm": self.dm_cooldown_until = max(self.dm_cooldown_until, now + sec)
        elif kind == "title": self.title_cooldown_until = max(self.title_cooldown_until, now + sec)
        else: self.poll_cooldown_until = max(self.poll_cooldown_until, now + sec)

    def _reset_streak(self, kind: str):
        if kind == "dm": self.dm_rl_streak = 0
        elif kind == "title": self.title_rl_streak = 0
        else: self.poll_rl_streak = 0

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
            print(f"[ACC#{self.index}!] DM block rest {wait:.0f}s (streak {self.dm_rl_streak})", flush=True)
        elif kind == "title":
            self.title_rl_streak += 1
            wait = min(30.0 * (2 ** (self.title_rl_streak - 1)), 600.0)
            self.title_cooldown_until = now + wait
        else:
            self.poll_rl_streak += 1
            wait = min(10.0 * (2 ** (self.poll_rl_streak - 1)), 120.0)
            self.poll_cooldown_until = now + wait

    def reset_cooldowns(self):
        self.dm_cooldown_until = 0.0; self.title_cooldown_until = 0.0
        self.poll_cooldown_until = 0.0
        self.dm_rl_streak = 0; self.title_rl_streak = 0; self.poll_rl_streak = 0

    def sync_state(self, resp):
        try:
            lower = {k.lower(): v for k, v in resp.headers.items()}
        except Exception: lower = {}
        new_claim = lower.get("x-ig-set-www-claim")
        if new_claim and new_claim != "0":
            self.session.headers["X-IG-WWW-Claim"] = new_claim
        updated = False
        def _apply(name: str, value: str):
            nonlocal updated
            nl = name.lower()
            if nl not in ("csrftoken","mid","sessionid","ds_user_id","rur"): return
            if self._cookie_parts.get(name) != value:
                self._cookie_parts[name] = value; updated = True
            if nl == "csrftoken":
                self.csrf = value; self.session.headers["X-CSRFToken"] = value
            elif nl == "mid":
                self.mid = value; self.session.headers["X-MID"] = value
        try:
            if resp.cookies:
                for n, v in resp.cookies.items():
                    if n and v: _apply(n, v)
        except Exception: pass
        try:
            get_list = getattr(resp.headers, "get_list", None)
            scs = get_list("set-cookie") if get_list else []
        except Exception: scs = []
        for sc in scs:
            try:
                jar = SimpleCookie(); jar.load(sc)
                for n, m in jar.items(): _apply(n, m.value)
            except Exception: continue
        if updated: self.session.headers["Cookie"] = self._cookie_header()

    def check_response(self, resp, kind: str = "poll") -> str:
        text = resp.text; body = text.lower(); bn = body.replace(" ", "")
        code = None
        if resp.status_code != 200 or '"status":"fail"' in bn:
            code = extract_error_code(text)
        if resp.status_code in (301,302,307,308):
            loc = (resp.headers.get("location","") or "").lower()
            if any(x in loc for x in ("login","challenge","checkpoint")):
                self.mark_fatal(f"auth-redirect {resp.status_code}"); return "fatal"
            self._cool(kind, 3.0); return "error"
        if resp.status_code == 401:
            self.mark_fatal("auth 401"); print(f"[ACC#{self.index}!] 401 code={code}", flush=True)
            return "fatal"
        if any(f in body for f in ("challenge_required","checkpoint_required","login_required")):
            self.mark_fatal("challenge"); print(f"[ACC#{self.index}!] challenge code={code}", flush=True)
            return "fatal"
        feedback = "feedback_required" in body
        if resp.status_code in (403,429) or feedback or "please wait a few minutes" in body:
            self._escalate(kind, code, feedback=feedback); return "ratelimit"
        if resp.status_code >= 500: self._cool(kind, 1.5); return "server_error"
        if resp.status_code == 200:
            # FIX: code == 0 is success, not failure
            if (code is not None and code != 0) or '"status":"fail"' in bn:
                self._escalate(kind, code, feedback=feedback); return "ratelimit"
            self.mark_healthy(); self._reset_streak(kind); return "ok"
        if resp.status_code >= 400: self._cool(kind, 2.0); return "error"
        return "ok"

    async def send_dm(self, thread_id: str, text: str) -> str:
        if self.is_dead(): return "fatal"
        if time.monotonic() < self.dm_cooldown_until: return "ratelimit"
        otid = generate_otid()
        payload = {
            "action": "send_item", "is_shh_mode": "0",
            "send_attribution": "direct_thread",
            "thread_ids": f"[{thread_id}]", "text": text,
            "client_context": otid, "mutation_token": otid,
            "offline_threading_id": otid,
            "_uuid": self.device_uuid, "device_id": self.android_id,
        }
        if self.csrf: payload["_csrftoken"] = self.csrf
        # SPEED: semaphore, not lock — many requests in flight
        async with self.dm_sem:
            if self.is_dead() or time.monotonic() < self.dm_cooldown_until:
                return "ratelimit"
            try:
                resp = await asyncio.wait_for(
                    self.session.post(f"{API_BASE}/direct_v2/threads/broadcast/text/",
                                      data=payload, allow_redirects=False, timeout=REQ_TIMEOUT),
                    timeout=REQ_TIMEOUT + 2.0)
            except asyncio.TimeoutError:
                print(f"[ACC#{self.index}!] send timeout", flush=True); self._cool("dm", 3.0); return "error"
            except Exception as e:
                print(f"[ACC#{self.index}!] send net: {type(e).__name__}", flush=True); self._cool("dm", 3.0); return "error"
            self.sync_state(resp)
            st = self.check_response(resp, kind="dm")
            if st == "ok": self.dm_sent += 1
            return st

    async def update_title(self, thread_id: str, title: str) -> str:
        if self.is_dead(): return "fatal"
        if time.monotonic() < self.title_cooldown_until: return "ratelimit"
        payload = {"title": title, "_uuid": self.device_uuid}
        if self.csrf: payload["_csrftoken"] = self.csrf
        async with self.title_sem:
            if self.is_dead() or time.monotonic() < self.title_cooldown_until:
                return "ratelimit"
            try:
                resp = await asyncio.wait_for(
                    self.session.post(f"{API_BASE}/direct_v2/threads/{thread_id}/update_title/",
                                      data=payload, allow_redirects=False, timeout=REQ_TIMEOUT),
                    timeout=REQ_TIMEOUT + 2.0)
            except asyncio.TimeoutError:
                print(f"[ACC#{self.index}!] title timeout", flush=True); self._cool("title", 3.0); return "error"
            except Exception as e:
                print(f"[ACC#{self.index}!] title net: {type(e).__name__}", flush=True); self._cool("title", 3.0); return "error"
            self.sync_state(resp)
            st = self.check_response(resp, kind="title")
            if st == "ok": self.title_sent += 1
            return st

# ---------------------------------------------------------------------------
# Bot — fire-and-forget loops, no artificial waiting
# ---------------------------------------------------------------------------
class InstaBot:
    def __init__(self):
        raw = os.environ.get("IG_COOKIE","").strip()
        owner = os.environ.get("OWNER","").strip().lstrip("@")
        if not raw: raise RuntimeError("Missing IG_COOKIE")
        if not owner: raise RuntimeError("Missing OWNER")
        chunks = split_sessions(raw)
        if not chunks: raise RuntimeError("Zero sessions parsed")

        state = load_state()
        self.accounts: list[IGAccount] = []
        for i, c in enumerate(chunks):
            ov = state.get("accounts", {}).get(str(i+1), {})
            try: self.accounts.append(IGAccount(c, i+1, ov))
            except Exception as e: print(f"[!] init acc#{i+1}: {e}", flush=True)
        if not self.accounts: raise RuntimeError("No usable accounts")

        self.listener = self.accounts[0]
        self.owner_username = owner.lower()
        self.owner_id = owner if owner.isdigit() else None
        self.seen_set: set[str] = set(state.get("seen", []))
        self.seen_order = deque(self.seen_set)
        self.initialized = state.get("initialized", False)
        self.inbox_params = None
        self.cs_tasks = {}; self.gcnc_tasks = {}
        self.cs_lock = asyncio.Lock(); self.gcnc_lock = asyncio.Lock()
        self.cmd_tasks = set(); self.thread_cmd_locks = {}
        self._dead_since = None

        print(f"[*] Loaded {len(self.accounts)} account(s) | listener {self.listener.bot_id}", flush=True)

    def _alive(self) -> list[IGAccount]:
        return [a for a in self.accounts if not a.is_dead()]

    async def _failover(self) -> bool:
        for a in self.accounts:
            if a.is_dead(): continue
            if a is self.listener: return True
            self.listener = a
            print(f"[*] listener → ACC#{a.index}", flush=True)
            await self._warm(a)
            return True
        return False

    def _mark_seen(self, item_id) -> bool:
        if item_id in self.seen_set: return False
        self.seen_set.add(item_id); self.seen_order.append(item_id)
        if len(self.seen_order) > 2500:
            self.seen_set.discard(self.seen_order.popleft())
        return True

    def _resolve_owner(self, data: dict):
        if self.owner_id: return
        for t in data.get("inbox",{}).get("threads",[]):
            for u in t.get("users",[]):
                if str(u.get("username","")).lower() == self.owner_username:
                    pk = u.get("pk") or u.get("pk_id") or u.get("id")
                    if pk:
                        self.owner_id = str(pk)
                        print(f"[*] owner resolved {self.owner_id}", flush=True); return

    def _spawn_cmd(self, tid: str, text: str):
        lock = self.thread_cmd_locks.setdefault(tid, asyncio.Lock())
        async def _run():
            async with lock:
                try: await self.handle_command(tid, text)
                except asyncio.CancelledError: raise
                except Exception as e: print(f"[!] cmd err: {e!r}", flush=True)
        t = asyncio.create_task(_run()); self.cmd_tasks.add(t)
        t.add_done_callback(self.cmd_tasks.discard)

    def _stop_cs(self, tid: str) -> bool:
        t = self.cs_tasks.pop(tid, None)
        if t and not t.done(): t.cancel(); print(f"[*] stop cs {tid[-6:]}", flush=True); return True
        return False

    def _stop_gcnc(self, tid: str) -> bool:
        t = self.gcnc_tasks.pop(tid, None)
        if t and not t.done(): t.cancel(); print(f"[*] stop gcnc {tid[-6:]}", flush=True); return True
        return False

    def _spawn(self, store: dict, tid: str, coro):
        t = asyncio.create_task(coro); store[tid] = t
        def _cl(x):
            if store.get(tid) is x: store.pop(tid, None)
        t.add_done_callback(_cl); return t

    async def _cancel_all(self):
        tasks = []
        for store in (self.cs_tasks, self.gcnc_tasks):
            for t in list(store.values()):
                if not t.done(): t.cancel(); tasks.append(t)
            store.clear()
        for t in list(self.cmd_tasks):
            if not t.done(): t.cancel(); tasks.append(t)
        self.cmd_tasks.clear()
        if tasks: await asyncio.gather(*tasks, return_exceptions=True)

    async def _warm(self, acc: IGAccount):
        try:
            if not acc.csrf or acc.session.headers.get("X-IG-WWW-Claim") == "0":
                r = await acc.session.get(f"{API_BASE}/direct_v2/inbox/",
                    params={"limit":"1","thread_message_limit":"1","folder":"0"},
                    allow_redirects=False, timeout=REQ_TIMEOUT)
                acc.sync_state(r)
            if acc.session.headers.get("X-IG-WWW-Claim") == "0":
                r = await acc.session.get(f"{API_BASE}/direct_v2/ranked_recipients/",
                    params={"mode":"raven","show_threads":"true"},
                    allow_redirects=False, timeout=REQ_TIMEOUT)
                acc.sync_state(r)
            if not acc.csrf:
                r = await acc.session.get(f"{API_BASE}/si/fetch_headers/",
                    params={"challenge_type":"signup","guid":acc.device_uuid.replace("-","")},
                    allow_redirects=False, timeout=REQ_TIMEOUT)
                acc.sync_state(r)
        except Exception as e: print(f"[ACC#{acc.index}] warm fail {type(e).__name__}", flush=True)

    async def _reply(self, tid: str, text: str) -> bool:
        for a in [self.listener] + [x for x in self.accounts if x is not self.listener]:
            if a.is_dead() or time.monotonic() < a.dm_cooldown_until: continue
            st = await a.send_dm(tid, text)
            if st == "ok": return True
        return False

    async def bootstrap(self) -> bool:
        for a in self.accounts:
            try:
                me = await a.session.get(f"{API_BASE}/accounts/current_user/",
                    params={"edit":"true"}, allow_redirects=False, timeout=REQ_TIMEOUT)
                a.sync_state(me)
                if a.check_response(me, kind="poll") == "fatal": continue
                if me.status_code == 200:
                    try:
                        u = me.json().get("user",{}).get("username")
                        if u: a.username = u
                    except Exception: pass
                await self._warm(a)
                claim = a.session.headers.get("X-IG-WWW-Claim","0") != "0"
                print(f"[*] ACC#{a.index} @{a.username} csrf={'OK' if a.csrf else 'MISS'} claim={'OK' if claim else '0'}", flush=True)
            except Exception as e:
                print(f"[ACC#{a.index}] bootstrap {type(e).__name__}", flush=True)
                if not any(k in type(e).__name__ for k in ("Timeout","Connection","Network","SSL")):
                    a.mark_fatal("bootstrap")

        if self.listener.is_dead():
            if not await self._failover():
                print("[!] no live listener at boot", flush=True); return True

        url = f"{API_BASE}/direct_v2/inbox/"
        for idx, params in enumerate(INBOX_PARAM_PROFILES, 1):
            try: resp = await self.listener.session.get(url, params=params, allow_redirects=False, timeout=REQ_TIMEOUT)
            except Exception: continue
            self.listener.sync_state(resp)
            if self.listener.check_response(resp, kind="poll") == "fatal":
                if not await self._failover(): return True
                continue
            if resp.status_code == 200:
                self.inbox_params = params
                print(f"[*] inbox connected profile #{idx}", flush=True)
                self._process_inbox(resp.json()); return True
            await asyncio.sleep(0.5)
        self.inbox_params = INBOX_PARAM_PROFILES[-1]
        return True

    def _process_inbox(self, data: dict) -> list[tuple[str,str]]:
        self._resolve_owner(data)
        threads = data.get("inbox",{}).get("threads",[])
        queued = []
        our_ids = {str(a.bot_id) for a in self.accounts}
        cutoff = ((time.time() - INITIAL_CMD_WINDOW_SEC) * 1_000_000
                  if not self.initialized else 0)
        for t in threads:
            tid = str(t["thread_id"])
            for item in reversed(t.get("items",[])):
                iid = item.get("item_id")
                if not iid or not self._mark_seen(iid): continue
                ts = item.get("timestamp") or 0
                if cutoff and ts and ts < cutoff: continue
                sender = str(item.get("user_id",""))
                if sender in our_ids: continue
                txt = item.get("text","")
                if (self.owner_id and sender == self.owner_id
                        and isinstance(txt,str) and txt.startswith(PREFIX)):
                    queued.append((tid, txt))
        if not self.initialized:
            self.initialized = True
            st = f"ID {self.owner_id}" if self.owner_id else f"waiting @{self.owner_username}"
            print(f"[*] online accs {len(self._alive())}/{len(self.accounts)} threads {len(threads)} owner {st}", flush=True)
        return queued

    # ------------------------------------------------------------------
    # SPEED loops — no sleep except when nothing is sendable
    # ------------------------------------------------------------------
    async def _cs_loop(self, tid: str, variants: list[str], delay: float):
        n = len(variants); pool = list(range(n)); random.shuffle(pool)
        idx = 0; last = -1; cursor = 0
        inflight: set[asyncio.Task] = set()
        try:
            while True:
                alive = self._alive()
                if not alive: await asyncio.sleep(1.0); continue
                now = time.monotonic()
                chosen = None
                for off in range(len(alive)):
                    c = alive[(cursor + off) % len(alive)]
                    if now >= c.dm_cooldown_until and not c.dm_sem.locked():
                        chosen = c; cursor = (cursor + off + 1) % len(alive); break
                if chosen is None:
                    if inflight:
                        await asyncio.wait(inflight, return_when=asyncio.FIRST_COMPLETED)
                    else:
                        await asyncio.sleep(0.02)
                    continue
                # rolling window — don't let inflight grow unbounded
                if len(inflight) >= MAX_CONCURRENCY * len(alive):
                    await asyncio.wait(inflight, return_when=asyncio.FIRST_COMPLETED)
                if idx >= n:
                    random.shuffle(pool)
                    if pool and pool[0] == last: pool[0], pool[-1] = pool[-1], pool[0]
                    idx = 0
                vi = pool[idx]; idx += 1; last = vi
                msg = salt_text(variants[vi])
                t = asyncio.create_task(chosen.send_dm(tid, msg))
                inflight.add(t)
                t.add_done_callback(lambda x: inflight.discard(x))
                # default delay 0 → fire as fast as semaphore allows
                if delay > 0:
                    await asyncio.sleep(delay + random.uniform(0, max(delay*0.15, 0.02)))
                else:
                    await asyncio.sleep(0)  # yield only
        except asyncio.CancelledError:
            for t in inflight: t.cancel()
            raise
        finally:
            print(f"[*] cs exit {tid[-6:]}", flush=True)

    async def _gcnc_loop(self, tid: str, variants: list[str], delay: float):
        n = len(variants); pool = list(range(n)); random.shuffle(pool)
        idx = 0; last = -1; cursor = 0
        try:
            while True:
                alive = self._alive()
                if not alive: await asyncio.sleep(1.0); continue
                now = time.monotonic(); chosen = None
                for off in range(len(alive)):
                    c = alive[(cursor + off) % len(alive)]
                    if now >= c.title_cooldown_until and not c.title_sem.locked():
                        chosen = c; cursor = (cursor + off + 1) % len(alive); break
                if chosen is None:
                    soonest = now + 2.0
                    for a in alive:
                        if not a.title_sem.locked() and a.title_cooldown_until < soonest:
                            soonest = a.title_cooldown_until
                    await asyncio.sleep(min(max(soonest - now, 0.02), 2.0))
                    continue
                if idx >= n:
                    random.shuffle(pool)
                    if pool and pool[0] == last: pool[0], pool[-1] = pool[-1], pool[0]
                    idx = 0
                vi = pool[idx]; idx += 1; last = vi
                st = await chosen.update_title(tid, variants[vi])
                if st in ("server_error","ratelimit"): continue
                if delay > 0:
                    await asyncio.sleep(delay + random.uniform(0, max(delay*0.15, 0.02)))
                else:
                    await asyncio.sleep(0)
        except asyncio.CancelledError: raise
        finally: print(f"[*] gcnc exit {tid[-6:]}", flush=True)

    @staticmethod
    def _parse_args(args: str, default_delay: float = 0.0):
        delay = default_delay; text = args
        m = re.match(r"^(.*?)\s+(\d+(?:\.\d+)?)\s*$", args)
        if m:
            text = m.group(1).strip(); delay = min(float(m.group(2)), 3600.0)
        return text, delay

    async def handle_command(self, tid: str, raw: str):
        body = raw[len(PREFIX):].strip()
        if not body: return
        parts = body.split(" ", 1)
        cmd = parts[0].lower(); args = parts[1].strip() if len(parts) > 1 else ""

        if cmd == "ping":
            alive = self._alive()
            ready = sum(1 for a in alive if time.monotonic() >= a.dm_cooldown_until)
            await self._reply(tid, f"online ({ready}/{len(alive)} ready)")
        elif cmd == "status":
            now = time.monotonic(); lines = []
            for a in self.accounts:
                if a.is_dead(): st = f"dead {int(a.fatal_until-now)}s"
                else:
                    dm = max(0,int(a.dm_cooldown_until-now)); ti = max(0,int(a.title_cooldown_until-now))
                    st = f"dm:{dm}s title:{ti}s" if (dm or ti) else "ready"
                lines.append(f"ACC#{a.index} @{a.username}: {st} (dm:{a.dm_sent} title:{a.title_sent})")
            await self._reply(tid, "\n".join(lines))
        elif cmd == "reset":
            for a in self.accounts: a.reset_cooldowns()
            await self._reply(tid, "cooldowns cleared")
        elif cmd == "say":
            if args: await self._reply(tid, args)
        elif cmd == "id":
            await self._reply(tid, f"thread: {tid}")
        elif cmd == "help":
            await self._reply(tid, "cmds: ^cs <msg> [sec] | ^uncs | ^gcnc <name> [sec] | ^ungcnc | ^stop | ^stopall | ^status | ^reset | ^say <msg> | ^ping | ^id")
        elif cmd == "cs":
            if not args: return
            txt, dl = self._parse_args(args, 0.0)
            if not txt: return
            async with self.cs_lock:
                self._stop_cs(tid)
                variants = build_cs_variants(txt)
                self._spawn(self.cs_tasks, tid, self._cs_loop(tid, variants, dl))
            print(f"[*] ^cs START {tid[-6:]} delay={dl}s '{txt}'", flush=True)
        elif cmd in ("uncs","unspam"):
            stopped = self._stop_cs(tid); await self._reply(tid, "^cs stopped" if stopped else "no ^cs")
        elif cmd == "gcnc":
            if not args: return
            name, dl = self._parse_args(args, 0.0)
            if not name: return
            async with self.gcnc_lock:
                self._stop_gcnc(tid)
                variants = build_gcnc_variants(name)
                self._spawn(self.gcnc_tasks, tid, self._gcnc_loop(tid, variants, dl))
            print(f"[*] ^gcnc START {tid[-6:]} delay={dl}s '{name}'", flush=True)
        elif cmd == "ungcnc":
            stopped = self._stop_gcnc(tid); await self._reply(tid, "^gcnc stopped" if stopped else "no ^gcnc")
        elif cmd == "stop":
            s1 = self._stop_cs(tid); s2 = self._stop_gcnc(tid)
            if s1 or s2: await self._reply(tid, "stopped")
        elif cmd == "stopall":
            await self._cancel_all(); await self._reply(tid, "all loops stopped")

    # ------------------------------------------------------------------
    async def poll_inbox(self):
        url = f"{API_BASE}/direct_v2/inbox/"
        err_streak = 0; retry_at = 0.0
        pidx = INBOX_PARAM_PROFILES.index(self.inbox_params) if self.inbox_params in INBOX_PARAM_PROFILES else len(INBOX_PARAM_PROFILES)-1
        while True:
            if self.listener.is_dead():
                if not await self._failover():
                    print("[!] all dead — wait 15s", flush=True); await asyncio.sleep(15.0); continue
            try:
                now = time.monotonic()
                if now < self.listener.poll_cooldown_until:
                    await asyncio.sleep(min(self.listener.poll_cooldown_until-now, 4.0)); continue
                resp = await self.listener.session.get(url, params=self.inbox_params,
                    allow_redirects=False, timeout=REQ_TIMEOUT)
                self.listener.sync_state(resp)
                st = self.listener.check_response(resp, kind="poll")
                if st == "fatal":
                    if not await self._failover(): await asyncio.sleep(10.0)
                    continue
                if st == "ratelimit": await asyncio.sleep(5.0); continue
                if resp.status_code == 200:
                    err_streak = 0
                    for tid, txt in self._process_inbox(resp.json()):
                        print(f"[CMD] {txt} ({tid[-6:]})", flush=True)
                        self._spawn_cmd(tid, txt)
                else:
                    err_streak += 1
                    print(f"[!] inbox {resp.status_code}: {resp.text[:120]}", flush=True)
                    if err_streak >= 3 and now >= retry_at:
                        pidx = (pidx+1) % len(INBOX_PARAM_PROFILES)
                        self.inbox_params = INBOX_PARAM_PROFILES[pidx]
                        print(f"[*] inbox profile #{pidx+1}", flush=True)
                        retry_at = now + 60.0; await asyncio.sleep(8.0)
            except asyncio.CancelledError: raise
            except Exception as e: print(f"[!] poll {type(e).__name__}: {e}", flush=True)

            # watchdog: all accounts fatal > 10 min → exit for Railway restart
            if all(a.is_dead() for a in self.accounts):
                self._dead_since = self._dead_since or time.monotonic()
                if time.monotonic() - self._dead_since > 600:
                    raise RuntimeError("all fatal >10min — restart")
            else:
                self._dead_since = None
            await asyncio.sleep(random.uniform(0.8, 1.3))

    def snapshot_state(self) -> dict:
        return {
            "initialized": True,
            "seen": list(self.seen_order),
            "owner_id": self.owner_id,
            "accounts": {str(a.index): {"device": a.device_uuid,
                                        "android": a.android_id,
                                        "pigeon": a.pigeon_session}
                         for a in self.accounts},
        }

    async def run(self):
        try:
            await self.bootstrap(); await self.poll_inbox()
        finally:
            save_state(self.snapshot_state())
            await self._cancel_all()
            for a in self.accounts:
                try: await a.session.close()
                except Exception: pass

# ---------------------------------------------------------------------------
# Healthcheck + graceful shutdown
# ---------------------------------------------------------------------------
_current_bot: InstaBot | None = None
_shutdown = asyncio.Event()

async def _healthz(request):
    b = _current_bot
    alive = sum(1 for a in b.accounts if not a.is_dead()) if b else 0
    return web.json_response({"ok": b is not None, "alive": alive,
                              "total": len(b.accounts) if b else 0})

async def _start_health():
    app = web.Application(); app.router.add_get("/healthz", _healthz)
    runner = web.AppRunner(app); await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", int(os.environ.get("PORT","8080")))
    await site.start()

async def main():
    global _current_bot
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try: loop.add_signal_handler(sig, _shutdown.set)
        except NotImplementedError: pass

    await _start_health()
    attempt = 0
    while not _shutdown.is_set():
        attempt += 1
        started = time.monotonic()
        try:
            print(f"[SUP] start attempt {attempt}", flush=True)
            _current_bot = InstaBot()
            run_task = asyncio.create_task(_current_bot.run())
            stop_task = asyncio.create_task(_shutdown.wait())
            done, _ = await asyncio.wait([run_task, stop_task], return_when=asyncio.FIRST_COMPLETED)
            if _shutdown.is_set():
                print("[SUP] SIGTERM — draining", flush=True)
                save_state(_current_bot.snapshot_state())
                await _current_bot._cancel_all()
                for a in _current_bot.accounts:
                    try: await a.session.close()
                    except Exception: pass
                return
            save_state(_current_bot.snapshot_state())
        except asyncio.CancelledError: raise
        except Exception as e:
            import traceback; traceback.print_exc()
            uptime = time.monotonic() - started
            if uptime > 120: attempt = 1
            backoff = min(5 * attempt, 60)
            print(f"[SUP] crash {type(e).__name__} — restart {backoff}s", flush=True)
            await asyncio.sleep(backoff)

if __name__ == "__main__":
    try: asyncio.run(main())
    except KeyboardInterrupt: print("[SUP] interrupted", flush=True)
