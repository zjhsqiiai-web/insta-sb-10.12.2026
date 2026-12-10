import asyncio
import os
import random
import re
import time
from curl_cffi.requests import AsyncSession

# --- ONLY 2 ENV VARS NEEDED IN RAILWAY ---
RAW_COOKIE = os.environ["IG_COOKIE"]
OWNER = os.environ["OWNER"].strip().lstrip("@")  # Username OR numeric user ID
PREFIX = "^"

API_BASE = "https://i.instagram.com/api/v1"
MOBILE_UA = (
    "Instagram 355.0.0.46.103 Android (33/13; 480dpi; 1080x2400; "
    "Samsung; SM-S918B; dm3q; qcom; en_US; 658957819)"
)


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


class InstaBot:
    def __init__(self):
        self.cookies = parse_cookies(RAW_COOKIE)
        self.csrf = self.cookies.get("csrftoken", "")
        self.bot_id = self.cookies.get("ds_user_id", "")
        self.owner_username = OWNER.lower()
        self.owner_id: str | None = OWNER if OWNER.isdigit() else None
        self.seen_items: set[str] = set()
        self.initialized = False
        self.circuit_open = False
        self.using_mobile_ua = False
        self.send_queue: asyncio.Queue = asyncio.Queue()

        if not self.cookies.get("sessionid"):
            raise RuntimeError("IG_COOKIE is missing 'sessionid'. Check your Railway variable.")

        print(
            f"[*] Loaded cookie | ds_user_id={self.bot_id or 'missing'} "
            f"| sessionid=OK | csrftoken={'OK' if self.csrf else 'missing'}"
        )

        self.session = AsyncSession(
            impersonate="chrome",
            cookies=self.cookies,
            headers={
                "x-csrftoken": self.csrf,
                "x-ig-app-id": "936619743392459",
                "x-asbd-id": "359341",
                "x-ig-www-claim": "0",
                "x-requested-with": "XMLHttpRequest",
                "origin": "https://www.instagram.com",
                "referer": "https://www.instagram.com/",
                "accept": "*/*",
                "accept-language": "en-US,en;q=0.9",
            },
        )

    def _sync_state(self, resp):
        new_claim = resp.headers.get("x-ig-set-www-claim")
        if new_claim and new_claim != "0":
            self.session.headers["x-ig-www-claim"] = new_claim

        new_csrf = resp.cookies.get("csrftoken") or self.session.cookies.get("csrftoken")
        if new_csrf:
            self.csrf = new_csrf
            self.session.headers["x-csrftoken"] = new_csrf

    def _switch_to_mobile_ua(self):
        self.using_mobile_ua = True
        self.session.headers["user-agent"] = MOBILE_UA
        self.session.headers["x-ig-app-id"] = "936619743392459"
        print("[*] Switched to mobile User-Agent for i.instagram.com")

    def _is_safe(self, resp) -> bool:
        if resp.status_code in (301, 302):
            self.circuit_open = True
            print(f"[!] Session redirected ({resp.status_code}) -> {resp.headers.get('location')}. Refresh IG_COOKIE.")
            return False

        body = resp.text.lower()
        flags = ("challenge_required", "checkpoint_required", "feedback_required", "login_required")
        if resp.status_code in (401, 403, 429) or any(f in body for f in flags):
            self.circuit_open = True
            print(f"[!] SAFETY TRIP ({resp.status_code}): {resp.text[:250]}")
            return False
        return True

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

    async def send_dm(self, thread_id: str, text: str):
        if self.circuit_open:
            return
        await asyncio.sleep(min(max(len(text) * random.uniform(0.04, 0.09), 0.8), 4.0))

        otid = generate_otid()
        url = f"{API_BASE}/direct_v2/threads/broadcast/text/"
        payload = {
            "action": "send_item",
            "thread_ids": f"[{thread_id}]",
            "text": text,
            "client_context": otid,
            "mutation_token": otid,
            "is_shh_mode": "0",
            "send_attribution": "direct_thread",
        }
        resp = await self.session.post(url, data=payload, allow_redirects=False)
        self._sync_state(resp)
        if self._is_safe(resp):
            if resp.status_code == 200:
                print(f"[+] Sent to {thread_id}: {text[:50]}")
            else:
                print(f"[!] Send failed ({resp.status_code}): {resp.text[:200]}")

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
        elif cmd == "id":
            await self.send_queue.put((thread_id, f"thread: {thread_id}"))
        elif cmd == "help":
            await self.send_queue.put((thread_id, "commands: ^ping | ^say <msg> | ^id | ^help"))

    async def poll_inbox(self):
        url = (
            f"{API_BASE}/direct_v2/inbox/"
            "?visual_message_return_type=unseen&thread_message_limit=5"
            "&persistentBadging=true&limit=20"
        )
        while not self.circuit_open:
            try:
                resp = await self.session.get(url, allow_redirects=False)
                self._sync_state(resp)

                if resp.status_code == 400 and "useragent mismatch" in resp.text.lower() and not self.using_mobile_ua:
                    self._switch_to_mobile_ua()
                    continue

                if not self._is_safe(resp):
                    break

                if resp.status_code == 200:
                    data = resp.json()
                    self._try_resolve_owner(data)
                    threads = data.get("inbox", {}).get("threads", [])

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

                            if self.owner_id and sender_id == self.owner_id and isinstance(text, str) and text.startswith(PREFIX):
                                print(f"[CMD] {text} (thread {tid})")
                                await self.handle_command(tid, text)

                    if not self.initialized:
                        self.initialized = True
                        status = f"ID {self.owner_id}" if self.owner_id else f"waiting for @{self.owner_username} in inbox"
                        print(f"[*] Bot online (ID: {self.bot_id}) | Threads: {len(threads)} | Owner: {status}")

                    if len(self.seen_items) > 2000:
                        self.seen_items = set(list(self.seen_items)[-1000:])
                else:
                    print(f"[!] Inbox status {resp.status_code}: {resp.text[:250]}")

            except Exception as e:
                print(f"[!] Poll error: {e}")

            await asyncio.sleep(random.uniform(2.5, 4.5))

        print("[!] Worker halted cleanly. Fix issue above and redeploy.")

    async def run(self):
        worker = asyncio.create_task(self.sender_worker())
        try:
            await self.poll_inbox()
        finally:
            worker.cancel()
            await self.session.close()


if __name__ == "__main__":
    asyncio.run(InstaBot().run())
