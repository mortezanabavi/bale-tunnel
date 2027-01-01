"""Shared transport of the Bale tunnel (used by bale_vpn_client.py and bale_vpn_server.py).

Every direction has one or more bots. A bot's command list is a one-packet mailbox ("lane"),
so N bots allow N packets per direction on the way at once. Packets carry a global sequence
number, the receiver delivers them in order and returns a cumulative ack.

meta command: "session|epoch|seq|ack|mode|extra"
  mode I = inline (extra: base64 length), F = file (extra: file_id), A = ack only
"""
import asyncio
import base64
import json
import os
import struct
import sys
import time
import zlib

import aiohttp

BALE_API = "https://tapi.bale.ai"


def load_config():
    """Tokens and chat id live in config.json (never commit it). BALE_CONFIG overrides the path."""
    path = os.environ.get("BALE_CONFIG") or os.path.join(os.path.dirname(os.path.abspath(__file__)), "config.json")
    try:
        with open(path, encoding="utf-8-sig") as f:
            cfg = json.load(f)
        chat_id = int(cfg["chat_id"])
        c2s, s2c = list(cfg["client_to_server_tokens"]), list(cfg["server_to_client_tokens"])
    except FileNotFoundError:
        sys.exit(f"{path} not found: copy config.example.json to config.json and fill it in")
    except (KeyError, TypeError, ValueError) as e:
        sys.exit(f"{path} is invalid: {e!r}")
    tokens = c2s + s2c
    if not c2s or not s2c or len(set(tokens)) != len(tokens):
        sys.exit(f"{path}: each direction needs at least one bot and every token must be different")
    return chat_id, c2s, s2c


CHAT_ID, C2S_TOKENS, S2C_TOKENS = load_config()

CHUNK_SIZE = 248
MAX_INLINE_B64 = 9500        # bigger packets go as a file
READ_SIZE = 65536
MAX_QUEUED = 4 * 1024 * 1024  # stop reading sockets above this
COALESCE = 0.03              # wait a moment so small frames share one packet

# Requests per second and burst, per bot. Bale allows 120 messages per minute into a
# chat, so file uploads (which are messages) get the strictest budget.
LIMITS = {"setMyCommands": (8.0, 10), "getMyCommands": (10.0, 10), "sendDocument": (1.5, 8)}
POLL_FAST = 0.12
POLL_IDLE = 1.0
ACTIVE_FOR = 5.0             # seconds of fast polling after the last traffic
HEDGE_AFTER = 1.0            # a file download now and then stalls for seconds: race another

F_OPEN = 1
F_DATA = 3
F_CLOSE = 4


def pack_frames(frames):
    buf = bytearray()
    for ftype, sid, body in frames:
        buf += struct.pack("!BII", ftype, sid, len(body))
        buf += body
    return bytes(buf)


def unpack_frames(raw):
    out, pos = [], 0
    while pos + 9 <= len(raw):
        ftype, sid, length = struct.unpack("!BII", raw[pos:pos + 9])
        pos += 9
        out.append((ftype, sid, raw[pos:pos + length]))
        pos += length
    return out


class Bucket:
    def __init__(self, rate, burst):
        self.rate, self.burst = rate, burst
        self.tokens, self.stamp = burst, time.monotonic()
        self.blocked_until = 0.0

    async def take(self):
        while True:
            now = time.monotonic()
            self.tokens = min(self.burst, self.tokens + (now - self.stamp) * self.rate)
            self.stamp = now
            wait = max(self.blocked_until - now, (1 - self.tokens) / self.rate)
            if wait <= 0:
                self.tokens -= 1
                return
            await asyncio.sleep(wait)


class Lane:
    def __init__(self, token):
        self.token = token
        self.lock = asyncio.Lock()
        self.current = None  # (seq, mode, extra, chunks) while unacked


class Tunnel:
    def __init__(self, tx_tokens, rx_tokens, max_batch, tag=""):
        self.tx_tokens, self.rx_tokens = tx_tokens, rx_tokens
        self.max_batch = max_batch
        self.tag = tag
        self.buckets = {}
        self.http = None
        self.session_id = ""
        self.epoch = 0
        self.lanes = []
        self.tasks = []
        self.downloads = {}
        self.queue = []

    # ---------------- HTTP ----------------
    async def _http_api(self, token, method, payload=None, blob=None):
        url = f"{BALE_API}/bot{token}/{method}"
        if blob is not None:
            form = aiohttp.FormData()
            form.add_field("chat_id", str(CHAT_ID))
            form.add_field("document", blob, filename="p.bin", content_type="application/octet-stream")
            req = self.http.post(url, data=form)
        elif payload is not None:
            req = self.http.post(url, json=payload)
        else:
            req = self.http.get(url)
        async with req as r:
            res = await r.json(content_type=None)
            if r.status == 429:
                res = dict(res or {}, error_code=429, retry_header=r.headers.get("Retry-After"))
            return res

    async def download(self, token, file_id):
        async with self.http.get(f"{BALE_API}/file/bot{token}/{file_id}") as r:
            if r.status != 200:
                raise RuntimeError(f"file download failed: HTTP {r.status}")
            return await r.read()

    async def api(self, token, method, payload=None, blob=None):
        key = (token, method)
        if key not in self.buckets:
            self.buckets[key] = Bucket(*LIMITS[method])
        bucket = self.buckets[key]
        await bucket.take()
        res = await self._http_api(token, method, payload, blob)
        if not res.get("ok"):
            if res.get("error_code") == 429:
                retry = float((res.get("parameters") or {}).get("retry_after") or res.get("retry_header") or 5)
                bucket.blocked_until = time.monotonic() + retry
                print(f"[{self.tag}LIMIT] {method}: pausing this bot {retry:.0f}s")
            raise RuntimeError(f"{method} rejected: {res.get('description')}")
        return res.get("result")

    # ---------------- session ----------------
    def reset(self, session_id):
        """Drop all transport state and start the lanes for a (new) session."""
        for task in self.tasks + [t for _, t in self.downloads.values()]:
            task.cancel()
        self.session_id = session_id
        self.queue = []
        self.queued_bytes = 0
        self.next_seq = 1      # next packet we send
        self.peer_ack = 0      # highest of our packets the peer has
        self.rx_seq = 0        # highest peer packet delivered
        self.ack_sent = -1     # -1: say hello even with nothing to ack
        self.downloads = {}    # seq -> (lane token, task returning the raw bytes)
        self.last_activity = time.monotonic()
        self.have_data = asyncio.Event()
        self.space = asyncio.Event()
        self.space.set()
        self.ack_changed = asyncio.Event()
        self.lanes = [Lane(t) for t in self.tx_tokens]
        self.tasks = []
        if session_id:
            self.tasks = [asyncio.create_task(self._tx_lane(lane)) for lane in self.lanes]
            self.tasks.append(asyncio.create_task(self._ack_loop()))

    # ---------------- sending ----------------
    def send(self, ftype, sid, body=b""):
        self.queue.append((ftype, sid, body))
        self.queued_bytes += len(body)
        self.last_activity = time.monotonic()
        self.have_data.set()
        if self.queued_bytes > MAX_QUEUED:
            self.space.clear()

    def _take_batch(self):
        size = count = 0
        while count < len(self.queue) and (count == 0 or size + len(self.queue[count][2]) <= self.max_batch):
            size += len(self.queue[count][2])
            count += 1
        batch, self.queue = self.queue[:count], self.queue[count:]
        self.queued_bytes -= size
        if self.queued_bytes <= MAX_QUEUED:
            self.space.set()
        if not self.queue:
            self.have_data.clear()
        return batch

    async def _write(self, lane):
        """Write the lane's mailbox with the newest ack. Caller holds lane.lock."""
        seq, mode, extra, chunks = lane.current or (0, "A", "", [])
        ack = self.rx_seq
        meta = f"{self.session_id}|{self.epoch}|{seq}|{ack}|{mode}|{extra}"
        cmds = [{"command": "meta", "description": meta}]
        cmds += [{"command": f"c{i}", "description": c} for i, c in enumerate(chunks)]
        await self.api(lane.token, "setMyCommands", {"commands": cmds})
        self.ack_sent = max(self.ack_sent, ack)

    async def _tx_lane(self, lane):
        while True:
            await self.have_data.wait()
            # a bot that Bale has paused must not pick up data: leave it to the others
            paused = max((b.blocked_until for (t, _), b in self.buckets.items() if t == lane.token), default=0)
            if paused > time.monotonic():
                await asyncio.sleep(min(paused - time.monotonic(), 1.0))
                continue
            await asyncio.sleep(COALESCE)
            batch = self._take_batch()
            if not batch:
                continue
            seq = self.next_seq  # no await since _take_batch: order is preserved
            self.next_seq += 1
            raw = pack_frames(batch)
            comp = zlib.compress(raw, 1)
            b64 = base64.b64encode(comp).decode("ascii")
            packet = None
            if len(b64) <= MAX_INLINE_B64:
                chunks = [b64[i:i + CHUNK_SIZE] for i in range(0, len(b64), CHUNK_SIZE)]
                packet = (seq, "I", str(len(b64)), chunks)
            # retry this same packet until it is in the mailbox: nothing may be lost
            while True:
                try:
                    if packet is None:
                        res = await self.api(lane.token, "sendDocument", blob=comp)
                        packet = (seq, "F", res["document"]["file_id"], [])
                    async with lane.lock:
                        lane.current = packet
                        await self._write(lane)
                    break
                except Exception as e:
                    print(f"[{self.tag}TX ERR] {type(e).__name__}: {e}")
                    await asyncio.sleep(0.5)
            if len(raw) > 100_000:
                print(f"[{self.tag}TX] seq={seq} {len(raw) // 1024}KB")
            while self.peer_ack < seq:
                self.ack_changed.clear()
                await self.ack_changed.wait()
            lane.current = None

    async def _ack_loop(self):
        while True:
            await asyncio.sleep(0.05)
            if self.rx_seq <= self.ack_sent:
                continue
            # a free lane if there is one, else rewrite an unacked packet with the new ack
            lane = next((l for l in self.lanes if l.current is None and not l.lock.locked()), self.lanes[0])
            try:
                async with lane.lock:
                    if self.rx_seq > self.ack_sent:  # a data write may have carried it
                        await self._write(lane)
            except Exception as e:
                print(f"[{self.tag}ACK ERR] {type(e).__name__}: {e}")
                await asyncio.sleep(0.5)

    # ---------------- receiving ----------------
    async def _read_lane(self, token):
        cmds = await self.api(token, "getMyCommands") or []
        by_name = {c.get("command"): c.get("description", "") for c in cmds}
        parts = by_name.get("meta", "").split("|")
        if len(parts) != 6 or not all(p.isdigit() for p in parts[:4]):
            return None
        return token, parts, by_name

    async def _fetch(self, token, mode, extra, by_name):
        if mode == "F":
            comp = await self._hedged_download(token, extra)
        else:
            b64 = ""
            i = 0
            while f"c{i}" in by_name:
                b64 += by_name[f"c{i}"]
                i += 1
            if len(b64) != int(extra):
                raise RuntimeError("partial mailbox read")
            comp = base64.b64decode(b64)
        return zlib.decompress(comp)

    async def _hedged_download(self, token, file_id):
        """Start a second (third) request if the first is slow; the first success wins."""
        tries, error = set(), None
        try:
            for attempt in range(3):
                tries.add(asyncio.create_task(self.download(token, file_id)))
                wait = HEDGE_AFTER * (attempt + 1) if attempt < 2 else None
                while tries:
                    done, tries = await asyncio.wait(tries, timeout=wait, return_when=asyncio.FIRST_COMPLETED)
                    if not done:
                        break  # still slow: add another request
                    for task in done:
                        if task.exception() is None:
                            return task.result()
                        error = task.exception()
            raise error
        finally:
            for task in tries:
                task.cancel()

    def accept(self, boxes):
        """Decide which session the mailboxes belong to; return those to process."""
        raise NotImplementedError

    async def rx_loop(self):
        while True:
            try:
                results = await asyncio.gather(*(self._read_lane(t) for t in self.rx_tokens), return_exceptions=True)
                for r in results:
                    if isinstance(r, Exception):
                        print(f"[{self.tag}RX ERR] {type(r).__name__}: {r}")
                for token, parts, by_name in self.accept([r for r in results if isinstance(r, tuple)]):
                    seq, ack, mode, extra = int(parts[2]), int(parts[3]), parts[4], parts[5]
                    if ack > self.peer_ack:
                        self.peer_ack = ack
                        self.last_activity = time.monotonic()
                        self.ack_changed.set()
                    if mode in ("I", "F") and seq > self.rx_seq and seq not in self.downloads:
                        self.downloads[seq] = (token, asyncio.create_task(self._fetch(token, mode, extra, by_name)))
                self._deliver()
            except Exception as e:
                print(f"[{self.tag}RX ERR] {type(e).__name__}: {e}")
            if not self.session_id:
                delay = POLL_IDLE * 2
            elif time.monotonic() - self.last_activity < ACTIVE_FOR or self.downloads:
                delay = POLL_FAST
            else:
                delay = POLL_IDLE
            await asyncio.sleep(delay)

    def _deliver(self):
        for seq, (_, task) in list(self.downloads.items()):
            if task.done() and task.exception() is not None:
                print(f"[{self.tag}RX] seq={seq} {task.exception()}, retrying")
                del self.downloads[seq]  # still unacked, so still in the mailbox
        while self.rx_seq + 1 in self.downloads and self.downloads[self.rx_seq + 1][1].done():
            raw = self.downloads.pop(self.rx_seq + 1)[1].result()
            self.rx_seq += 1
            self.last_activity = time.monotonic()
            for frame in unpack_frames(raw):
                self.handle_frame(*frame)

    def handle_frame(self, ftype, sid, body):
        raise NotImplementedError

    def open_http(self):
        self.http = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=90, connect=15))
