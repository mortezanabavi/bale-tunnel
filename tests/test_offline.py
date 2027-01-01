"""Offline end-to-end test of the tunnel with a fake Bale (latency, errors, partial reads, 429)."""
import asyncio, builtins, collections, json, os, random, re, struct, sys, tempfile, time
here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(here))
# fake credentials: the test never talks to Bale
fake = os.path.join(tempfile.mkdtemp(), "config.json")
with open(fake, "w") as f:
    json.dump({"chat_id": 1, "client_to_server_tokens": [f"c{i}" for i in range(4)],
               "server_to_client_tokens": [f"s{i}" for i in range(4)]}, f)
os.environ["BALE_CONFIG"] = fake
import bale_tunnel as T, bale_vpn_client as C, bale_vpn_server as S

boxes, files, calls = {}, {}, collections.Counter()
_print = builtins.print
logs = []
T.print = C.print = S.print = lambda *a, **k: logs.append(" ".join(map(str, a)))

async def lag():
    await asyncio.sleep(random.uniform(0.02, 0.15))
    if random.random() < 0.05:
        raise OSError("simulated network error")

async def fake_api(self, token, method, payload=None, blob=None):
    await lag()
    calls[method] += 1
    if method != "getMyCommands" and random.random() < 0.01:
        return {"ok": False, "error_code": 429, "parameters": {"retry_after": 1}}
    if method == "sendDocument":
        fid = f"f{len(files)}"
        files[fid] = (token, blob)
        return {"ok": True, "result": {"document": {"file_id": fid}}}
    if method == "setMyCommands":
        cmds = payload["commands"]
        if len(cmds) > 100 or any(not re.fullmatch(r"[a-z0-9_]{2,32}", c["command"]) or len(c["description"]) > 256 for c in cmds):
            return {"ok": False, "description": "bad command format"}
        boxes[token] = [dict(c) for c in cmds]
        return {"ok": True, "result": True}
    res = boxes.get(token, [])
    if len(res) > 1 and random.random() < 0.15:
        res = res[:random.randrange(1, len(res))]
    return {"ok": True, "result": res}

async def fake_download(self, token, fid):
    await lag()
    owner, blob = files[fid]
    assert owner == token, "file fetched with another bot"
    return blob

T.Tunnel._http_api, T.Tunnel.download = fake_api, fake_download

async def echo(r, w):
    try:
        while data := await r.read(65536):
            w.write(data); await w.drain()
    except OSError:
        pass
    w.close()

async def socks(port):
    r, w = await asyncio.open_connection("127.0.0.1", C.LISTEN_PORT)
    w.write(b"\x05\x01\x00"); await r.readexactly(2)
    w.write(b"\x05\x01\x00\x01\x7f\x00\x00\x01" + struct.pack("!H", port))
    await r.readexactly(10)
    return r, w

async def transfer(port, size):
    r, w = await socks(port)
    data = os.urandom(size)
    w.write(data); await w.drain()
    got = await r.readexactly(size)
    w.close()
    assert got == data, "corrupted"

async def main():
    C.LISTEN_PORT = 18808
    es = await asyncio.start_server(echo, "127.0.0.1", 0)
    port = es.sockets[0].getsockname()[1]
    # a leftover mailbox from the old client version must be ignored
    boxes[T.C2S_TOKENS[0]] = [{"command": "meta", "description": "fddde5|23|18|I|"}]
    client, server = C.BaleTunnelClient(), S.BaleTunnelServer()
    tasks = [asyncio.create_task(server.start()), asyncio.create_task(client.start())]
    await asyncio.sleep(1)
    failed = 0
    async def step(name, coro, timeout):
        nonlocal failed
        t = time.monotonic()
        try:
            await asyncio.wait_for(coro, timeout)
            _print(f"PASS {name} {time.monotonic() - t:.1f}s")
        except Exception as e:
            failed += 1
            _print(f"FAIL {name}: {type(e).__name__} {e}")
    await step("small echo", transfer(port, 100), 25)
    await step("3MB echo", transfer(port, 3_000_000), 90)
    await step("30 parallel 20KB", asyncio.gather(*(transfer(port, 20_000) for _ in range(30))), 60)
    async def refused():
        r, w = await socks(1)
        assert await r.read() == b""
    await step("refused port closes the stream", refused(), 30)
    await step("sequential 20 x 5KB", asyncio.gather(*[transfer(port, 5000)]), 30)
    for _ in range(20):
        await step("seq", transfer(port, 5000), 30)
    # server process restart
    tasks[0].cancel()
    for t in server.tasks:
        t.cancel()
    await asyncio.sleep(1.1)
    fresh = S.BaleTunnelServer()
    tasks.append(asyncio.create_task(fresh.start()))
    await asyncio.sleep(3)
    await step("after server restart", transfer(port, 200_000), 40)
    # client process restart
    tasks[1].cancel()
    for t in client.tasks:
        t.cancel()
    await asyncio.sleep(0.5)
    client2 = C.BaleTunnelClient()
    C.LISTEN_PORT = 18809
    tasks.append(asyncio.create_task(client2.start()))
    await asyncio.sleep(1)
    await step("after client restart", transfer(port, 200_000), 40)
    before, t0 = calls.copy(), time.monotonic()
    await asyncio.sleep(12)
    d = calls - before
    _print(f"idle-ish 12s: {dict(d)}")
    _print("failed:", failed, "| 429 pauses:", sum("LIMIT" in l for l in logs))
    _print("unexpected log lines:", [l for l in logs if "Traceback" in l or "KeyError" in l or "TypeError" in l or "AttributeError" in l][:5])
    sys.stdout.flush()
    os._exit(1 if failed else 0)

asyncio.run(main())
