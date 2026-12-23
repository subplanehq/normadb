"""rough.py PORT TARGET_PORT SEED: an HTTP proxy that treats some writes badly, as networks and proxies do.

Each PUT has a 5% chance of each of these. Everything else passes.
  lost reply    the server applies it, and the client's connection is cut
  lost request  the client's connection is cut, and the server never sees it
  late          the client's connection is cut, and the request arrives up to 3 seconds later
  twice         the server gets it twice, and the client sees the second reply
Counts go to standard error at the end.
"""
import asyncio, collections, random, signal, sys

port, target, seed = map(int, sys.argv[1:4])
rng, counts = random.Random(seed), collections.Counter()
FATES = ["lost reply", "lost request", "late", "twice"]
later = set()


async def message(r, reply_to=None):
    """One HTTP message as bytes, and whether the connection stays open."""
    head = await r.readuntil(b"\r\n\r\n")
    fields = {k.strip().lower(): v.strip() for k, _, v in (l.partition(b":") for l in head.split(b"\r\n")[1:]) if k}
    body = b""
    bare = reply_to == b"HEAD" or (reply_to and head.split(b" ", 2)[1][:3] in (b"204", b"304"))
    if not bare and fields.get(b"transfer-encoding", b"").lower() == b"chunked":
        while True:
            line = await r.readuntil(b"\r\n")
            chunk = await r.readexactly(int(line.split(b";")[0], 16) + 2)
            body += line + chunk
            if len(chunk) == 2:
                break
    elif not bare:
        body = await r.readexactly(int(fields.get(b"content-length", b"0")))
    return head + body, fields.get(b"connection", b"").lower() != b"close"


async def ask(request):
    """Sends a request on a new connection and answers the whole reply."""
    r, w = await asyncio.open_connection("127.0.0.1", target)
    try:
        w.write(request)
        await w.drain()
        return (await message(r, request.split(b" ", 1)[0]))[0]
    finally:
        w.close()


async def send_late(request, wait):
    await asyncio.sleep(wait)
    try:
        await ask(request)
    except (OSError, EOFError, asyncio.LimitOverrunError):
        counts["late, and never arrived"] += 1


async def serve(r, w):
    try:
        while True:
            request, keep = await message(r)
            fate = "fine"
            if request.startswith(b"PUT ") and rng.random() < 0.2:
                fate = rng.choice(FATES)
            counts[fate] += 1
            if fate == "lost request":
                break
            if fate == "late":
                t = asyncio.create_task(send_late(request, rng.random() * 3))
                later.add(t)
                t.add_done_callback(later.discard)
                break
            reply = await ask(request)
            if fate == "lost reply":
                break
            if fate == "twice":
                reply = await ask(request)
            w.write(reply)
            await w.drain()
            if not keep:
                break
    except (OSError, EOFError, asyncio.LimitOverrunError):
        pass  # The server is down, or the client has gone. Either way, the client sees a cut connection.
    finally:
        w.close()


async def main():
    stop = asyncio.Event()
    for s in (signal.SIGTERM, signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(s, stop.set)
    async with await asyncio.start_server(serve, "127.0.0.1", port, limit=1 << 20):
        await stop.wait()
    print("  proxy:", ", ".join(f"{k} {v}" for k, v in sorted(counts.items())), file=sys.stderr)


asyncio.run(main())
