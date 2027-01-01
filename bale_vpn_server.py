"""Exit side of the Bale tunnel: opens the TCP connections the client asks for."""
import asyncio
import time

from bale_tunnel import C2S_TOKENS, S2C_TOKENS, F_CLOSE, F_DATA, F_OPEN, READ_SIZE, Tunnel


class BaleTunnelServer(Tunnel):
    def __init__(self):
        super().__init__(S2C_TOKENS, C2S_TOKENS, max_batch=768 * 1024, tag="SRV ")
        self.streams = {}  # sid -> (queue of data for the target, task)
        self.seen = set()  # older sessions, never switch back to them
        self.boot = int(time.time())

    def accept(self, boxes):
        newest = max((b[1][0] for b in boxes if b[1][0] not in self.seen), key=int, default=None)
        if newest and newest != self.session_id:
            if self.session_id:
                self.seen.add(self.session_id)
            self.seen.update(b[1][0] for b in boxes if b[1][0] != newest)
            print(f"[SESSION] New client session: {newest}")
            for _, task in self.streams.values():
                task.cancel()
            self.streams = {}
            self.epoch = self.boot
            self.reset(newest)
        return [b for b in boxes if b[1][0] == self.session_id]

    def handle_frame(self, ftype, sid, body):
        if ftype == F_OPEN:
            queue = asyncio.Queue()
            task = asyncio.create_task(self._run_stream(sid, body.decode("utf-8", "ignore"), queue))
            self.streams[sid] = (queue, task)
        elif sid in self.streams:
            if ftype == F_DATA:
                self.streams[sid][0].put_nowait(body)
            elif ftype == F_CLOSE:
                self.streams.pop(sid)[1].cancel()

    async def _run_stream(self, sid, target, queue):
        writer = pump = None
        try:
            host, port = target.rsplit(":", 1)
            reader, writer = await asyncio.wait_for(asyncio.open_connection(host, int(port)), timeout=10)
            print(f"[OPEN OK] sid={sid} -> {target}")

            async def to_target():
                while True:
                    writer.write(await queue.get())
                    await writer.drain()

            pump = asyncio.create_task(to_target())
            while True:
                data = await reader.read(READ_SIZE)
                if not data:
                    break
                self.send(F_DATA, sid, data)
                await self.space.wait()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            print(f"[STREAM] sid={sid} -> {target}: {type(e).__name__} {e}")
        finally:
            if pump:
                pump.cancel()
            if writer:
                writer.close()
            # tell the client, unless it closed the stream or started a new session
            entry = self.streams.get(sid)
            if entry and entry[0] is queue:
                del self.streams[sid]
                self.send(F_CLOSE, sid)

    async def start(self):
        self.open_http()
        self.reset("")
        print("🚀 Bale VPN Tunnel Server started (waiting for client)...")
        await self.rx_loop()


if __name__ == "__main__":
    asyncio.run(BaleTunnelServer().start())
