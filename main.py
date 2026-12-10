import asyncio
import base64
import hashlib
import json
import os
import random
import re
import time
import uuid
from urllib.parse import unquote

from curl_cffi import AsyncSession

RAW_COOKIE = os.environ["IG_COOKIE"]
OWNER = os.environ["OWNER"].strip().lstrip("@")
PREFIX = "^"

API_BASE = "https://i.instagram.com/api/v1"
ANDROID_UA = (
    "Instagram 449.0.0.52.84 Android (33/13; 480dpi; 1080x2400; "
    "Samsung; SM-S918B; dm3q; qcom; en_US; 658957819)"
)

OKHTTP4_ANDROID10_JA3 = ",".join([
    "771",
    "4865-4866-4867-49195-49196-52393-49199-49200-52392-49171-49172-156-157-47-53",
    "0-23-65281-10-11-35-16-5-13-51-45-43-21",
    "29-23-24",
    "0",
])
OKHTTP4_ANDROID10_AKAMAI = "4:16777216|16711681|0|m,p,a,s"

# Safe REST fallback interval: never below 300s (5 min).
# Polling faster than this is the single strongest bot signal.
FALLBACK_POLL_MIN = 300
FALLBACK_POLL_MAX = 600

INBOX_PARAM_PROFILES = [
    {
        "visual_message_return_type": "unseen",
        "thread_message_limit": "5",
        "persistentBadging": "true",
        "limit": "20",
        "folder": "0",
        "is_prefetching": "false",
    },
    {"limit": "10", "thread_message_limit": "5", "folder": "0"},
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


def jittered_backoff(attempt: int, base: float = 2.0, cap: float = 300.0) -> float:
    delay = min(cap, base * (2 ** attempt))
    return delay + random.uniform(0, delay * 0.25)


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

        self.seen_items: set[str] = set()
        self.SEEN_CAP = 2000
        self.SEEN_TRIM = 1000

        self.initialized = False
        self.circuit_open = False
        self.inbox_params: dict | None = None
        self.send_queue: asyncio.Queue = asyncio.Queue()

        auth_payload = json.dumps(
            {"ds_user_id": self.bot_id, "sessionid": self.sessionid},
            separators=(",", ":"),
        )
        self.auth_header = (
            "Bearer IGT:2:" + base64.b64encode(auth_payload.encode()).decode()
        )

        seed = self.bot_id or self.sessionid[:16]
        self.device_uuid = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"ig-dev-{seed}"))
        self.android_id = "android-" + hashlib.md5(seed.encode()).hexdigest()[:16]
        self.pigeon_session = f"UFS-{uuid.uuid4()}-0"

        print(
            f"[*] Loaded session | ds_user_id={self.bot_id} "
            f"| auth=IGT:2 | device={self.android_id}"
        )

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
            default_headers=False,
            headers=headers,
            ja3=OKHTTP4_ANDROID10_JA3,
            akamai=OKHTTP4_ANDROID10_AKAMAI,
        )

    def _sync_state(self, resp):
        new_claim = resp.headers.get("x-ig-set-www-claim")
        if new_claim and new_claim != "0":
            self.session.headers["X-IG-WWW-Claim"] = new_claim
        new_csrf = resp.cookies.get("csrftoken") or self.session.cookies.get("csrftoken")
        if new_csrf:
            self.csrf = new_csrf
            self.session.headers["X-CSRFToken"] = new_csrf

    def _classify_response(self, resp) -> str:
        if resp.status_code in (301, 302):
            return "fatal"
        body = resp.text.lower()
        if "challenge_required" in body or "checkpoint_required" in body:
            return "fatal"
        if "4415001" in body or "contribution" in body:
            return "recoverable"
        if resp.status_code == 429:
            return "throttle"
        if resp.status_code in (401, 403):
            return "fatal"
        if resp.status_code == 200:
            return "ok"
        return "recoverable"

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

    async def bootstrap(self) -> bool:
        me_resp = await self.session.get(
            f"{API_BASE}/accounts/current_user/",
            params={"edit": "true"},
            allow_redirects=False,
        )
        self._sync_state(me_resp)
        if self._classify_response(me_resp) == "fatal":
            return False
        if me_resp.status_code == 200:
            uname = me_resp.json().get("user", {}).get("username", "unknown")
            print(f"[*] Mobile auth verified as @{uname}")

        url = f"{API_BASE}/direct_v2/inbox/"
        for idx, params in enumerate(INBOX_PARAM_PROFILES, start=1):
            resp = await self.session.get(url, params=params, allow_redirects=False)
            self._sync_state(resp)
            cls = self._classify_response(resp)
            if cls == "fatal":
                return False
            if resp.status_code == 200:
                self.inbox_params = params
                print(f"[*] Inbox connected (profile #{idx})")
                self._process_inbox_payload(resp.json())
                return True
            print(f"[!] Inbox profile #{idx} failed ({resp.status_code})")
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
                if not item_id or item_id in self.seen_items:
                    continue
                self.seen_items.add(item_id)
                if not self.initialized:
                    continue
                sender_id = str(item.get("user_id", ""))
                text = item.get("text", "")
                if (
                    self.owner_id
                    and sender_id == self.owner_id
                    and isinstance(text, str)
                    and text.startswith(PREFIX)
                ):
                    queued_cmds.append((tid, text))

        if not self.initialized:
            self.initialized = True
            status = (
                f"ID {self.owner_id}"
                if self.owner_id
                else f"waiting for @{self.owner_username}"
            )
            print(f"[*] Bot online (ID: {self.bot_id}) | Owner: {status}")

        if len(self.seen_items) > self.SEEN_CAP:
            self.seen_items = set(list(self.seen_items)[-self.SEEN_TRIM:])
        return queued_cmds

    async def send_dm(self, thread_id: str, text: str):
        if self.circuit_open:
            return
        await asyncio.sleep(min(max(len(text) * random.uniform(0.04, 0.09), 0.8), 4.0))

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
        resp = await self.session.post(url, data=payload, allow_redirects=False)
        self._sync_state(resp)
        cls = self._classify_response(resp)

        if cls == "ok":
            print(f"[+] Sent to {thread_id}: {text[:50]}")
        elif cls == "recoverable":
            print(f"[!] Send throttled (recoverable): {resp.text[:200]}")
        elif cls == "throttle":
            wait = jittered_backoff(0, base=30.0, cap=300.0)
            print(f"[!] Send rate-limited; sleeping {wait:.0f}s")
            await asyncio.sleep(wait)
        else:
            print(f"[!] Send fatal ({resp.status_code}): {resp.text[:200]}")
            self.circuit_open = True

    async def sender_worker(self):
        while True:
            thread_id, text = await self.send_queue.get()
            try:
                await self.send_dm(thread_id, text)
                await asyncio.sleep(random.uniform(1.2, 2.5))
            except Exception as e:
                print(f"[!] Send error: {e}")
            finally:
                self.send_queue.task_done()

    async def handle_command(self, thread_id: str, raw_text: str):
        parts = raw_text[len(PREFIX):].strip().split(" ", 1)
        cmd = parts[0].lower()
        args = parts[1].strip() if len(parts) > 1 else ""

        if cmd == "ping":
            await self.send_queue.put((thread_id, "online."))
        elif cmd == "say":
            if args:
                await self.send_queue.put((thread_id, args))
            else:
                await self.send_queue.put((thread_id, "usage: ^say <msg>"))
        elif cmd == "id":
            await self.send_queue.put((thread_id, f"thread: {thread_id}"))
        elif cmd == "help":
            await self.send_queue.put(
                (thread_id, "commands: ^ping | ^say <msg> | ^id | ^help")
            )

    async def mqtt_listener(self):
        """
        Fast path: push delivery over WebSocket.
        Latency: 100-500ms. No polling.
        The AsyncSession inherits the same cookies and TLS fingerprint.
        """
        mqtt_url = "wss://edge-mqtt.facebook.com/mqtt"
        try:
            async with self.session.ws_connect(mqtt_url) as ws:
                print("[*] MQTT listener connected. Push delivery active.")
                async for message in ws:
                    try:
                        payload = json.loads(message)
                    except json.JSONDecodeError:
                        continue
                    threads = (
                        payload.get("data", {})
                        .get("direct_v2", {})
                        .get("inbox", {})
                        .get("threads", [])
                    )
                    for thread in threads:
                        tid = str(thread.get("thread_id", ""))
                        if not tid:
                            continue
                        for item in reversed(thread.get("items", [])):
                            item_id = item.get("item_id")
                            if not item_id or item_id in self.seen_items:
                                continue
                            self.seen_items.add(item_id)
                            sender_id = str(item.get("user_id", ""))
                            text = item.get("text", "")
                            if (
                                self.owner_id
                                and sender_id == self.owner_id
                                and isinstance(text, str)
                                and text.startswith(PREFIX)
                            ):
                                print(f"[MQTT CMD] {text} (thread {tid})")
                                await self.handle_command(tid, text)
                    if len(self.seen_items) > self.SEEN_CAP:
                        self.seen_items = set(list(self.seen_items)[-self.SEEN_TRIM:])
        except Exception as e:
            print(f"[!] MQTT listener error: {e}. Falling back to REST polling.")

    async def poll_inbox_fallback(self):
        """
        Safety net: slow REST poll. Never tightens below 300s.
        Catches any events missed by MQTT.
        """
        url = f"{API_BASE}/direct_v2/inbox/"
        error_streak = 0
        while not self.circuit_open:
            try:
                resp = await self.session.get(
                    url, params=self.inbox_params, allow_redirects=False
                )
                self._sync_state(resp)
                cls = self._classify_response(resp)
                if cls == "fatal":
                    self.circuit_open = True
                    break
                if cls in ("recoverable", "throttle"):
                    error_streak += 1
                    wait = jittered_backoff(error_streak, base=30.0, cap=600.0)
                    print(f"[!] Fallback poll {cls}; sleeping {wait:.0f}s")
                    await asyncio.sleep(wait)
                    continue
                if resp.status_code == 200:
                    error_streak = 0
                    cmds = self._process_inbox_payload(resp.json())
                    for tid, text in cmds:
                        print(f"[CMD] {text} (thread {tid})")
                        await self.handle_command(tid, text)
            except Exception as e:
                print(f"[!] Fallback poll error: {e}")
                error_streak += 1
            await asyncio.sleep(random.uniform(FALLBACK_POLL_MIN, FALLBACK_POLL_MAX))

    async def run(self):
        try:
            ok = await self.bootstrap()
            if not ok:
                return

            worker = asyncio.create_task(self.sender_worker())
            fallback = asyncio.create_task(self.poll_inbox_fallback())
            mqtt = asyncio.create_task(self.mqtt_listener())

            try:
                await mqtt
            finally:
                worker.cancel()
                fallback.cancel()
        finally:
            await self.session.close()


if __name__ == "__main__":
    asyncio.run(InstaBot().run())
