"""Local SOCKS5 proxy whose traffic goes through Bale bots to bale_vpn_server.py."""
import asyncio
import os
import socket
import struct
import time

from bale_tunnel import C2S_TOKENS, S2C_TOKENS, F_CLOSE, F_DATA, F_OPEN, READ_SIZE, Tunnel

LISTEN_HOST = "127.0.0.1"
LISTEN_PORT = int(os.environ.get("BALE_PORT", "10808"))


class BaleTunnelClient(Tunnel):
    def __init__(self):
        # upload from a home line is slow, so keep upstream packets moderate
        super().__init__(C2S_TOKENS, S2C_TOKENS, max_batch=128 * 1024)
        self.streams = {}  # sid -> writer
        self.next_sid = 1
        self.server_epoch = 0

    def new_session(self):
        for writer in self.streams.values():
            writer.close()
        self.streams.clear()
        self.next_sid = 1
        self.reset(str(int(time.time() * 1000)))
        print(f"[SESSION] {self.session_id}")

    def accept(self, boxes):
        mine = [b for b in boxes if b[1][0] == self.session_id]
        epoch = max((int(b[1][1]) for b in mine), default=0)
        if epoch > self.server_epoch:
            restarted = self.server_epoch != 0
            self.server_epoch = epoch
            if restarted:
                print("[SESSION] server restarted, opening a new session")
                self.new_session()
                return []
        return [b for b in mine if int(b[1][1]) == self.server_epoch]

    def handle_frame(self, ftype, sid, body):
        writer = self.streams.get(sid)
        if writer is None:
            return
        if ftype == F_DATA:
            writer.write(body)
        elif ftype == F_CLOSE:
            del self.streams[sid]
            writer.close()

    async def handle_socks5(self, reader, writer):
        sid = session = None
        try:
            ver_n = await asyncio.wait_for(reader.readexactly(2), timeout=10)
            if ver_n[0] != 5:
                return
            await reader.readexactly(ver_n[1])
            writer.write(b"\x05\x00")

            req = await asyncio.wait_for(reader.readexactly(4), timeout=10)
            if req[1] != 1:  # Only CONNECT
                writer.write(b"\x05\x07\x00\x01\x00\x00\x00\x00\x00\x00")
                return
            atyp = req[3]
            if atyp == 1:
                host = socket.inet_ntoa(await reader.readexactly(4))
            elif atyp == 3:
                dlen = (await reader.readexactly(1))[0]
                host = (await reader.readexactly(dlen)).decode("utf-8", "ignore")
            elif atyp == 4:
                host = socket.inet_ntop(socket.AF_INET6, await reader.readexactly(16))
            else:
                return
            port = struct.unpack("!H", await reader.readexactly(2))[0]

            sid, session = self.next_sid, self.session_id
            self.next_sid += 1
            self.streams[sid] = writer
            print(f"[SOCKS5] OPEN sid={sid} -> {host}:{port}")
            self.send(F_OPEN, sid, f"{host}:{port}".encode("utf-8"))
            # answer right away (saves a round trip); a failed connect closes the stream
            writer.write(b"\x05\x00\x00\x01\x00\x00\x00\x00\x00\x00")
            await writer.drain()

            while self.streams.get(sid) is writer:
                data = await reader.read(READ_SIZE)
                if not data or session != self.session_id:
                    break
                self.send(F_DATA, sid, data)
                await self.space.wait()
        except (OSError, asyncio.IncompleteReadError, asyncio.TimeoutError):
            pass
        finally:
            if sid is not None and session == self.session_id and self.streams.pop(sid, None) is writer:
                self.send(F_CLOSE, sid)
            writer.close()

    async def start(self):
        self.open_http()
        self.new_session()
        server = await asyncio.start_server(self.handle_socks5, LISTEN_HOST, LISTEN_PORT)
        print(f"🚀 Bale VPN SOCKS5 Client listening on {LISTEN_HOST}:{LISTEN_PORT}")
        try:
            async with server:
                await asyncio.gather(server.serve_forever(), self.rx_loop())
        finally:
            await self.http.close()


if __name__ == "__main__":
    try:
        asyncio.run(BaleTunnelClient().start())
    except KeyboardInterrupt:
        pass
