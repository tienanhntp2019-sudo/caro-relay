"""Exercise the packaged relay with two players and separate rooms."""

import argparse
import asyncio
import json
import re
import ssl

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidStatus


async def receive(ws):
    return await asyncio.wait_for(ws.recv(), 5)


async def event(ws, kind, **fields):
    message = json.loads(await receive(ws))
    assert message == {"type": kind, **fields}, message


async def quiet(ws):
    try:
        unexpected = await asyncio.wait_for(ws.recv(), 0.2)
    except asyncio.TimeoutError:
        return
    raise AssertionError(f"Unexpected message: {unexpected!r}")


async def create(ws):
    await ws.send("create")
    message = json.loads(await receive(ws))
    assert re.fullmatch("[0-9A-HJKMNP-TV-Z]{8}", message["room"]), message
    assert message == {"type": "created", "room": message["room"], "role": "host"}
    return message["room"]


async def check(args):
    connection_options = {"proxy": None, "open_timeout": 5}
    if args.ca:
        connection_options["ssl"] = ssl.create_default_context(cafile=args.ca)

    def dial(source=None, **kwargs):
        if source:
            kwargs["local_addr"] = (source, 0)
        return connect(args.url, **connection_options, **kwargs)

    async with dial(args.source_a) as a, dial(args.source_b) as b, dial() as c, dial() as d:
        for ws in (a, b, c, d):
            await event(ws, "hello", protocol=1)

        await b.send("join INVALID")
        await event(b, "error", code="invalid_request")
        await b.send(b"\x01\x00")
        await event(b, "error", code="peer_unavailable")
        first = await create(a)
        await a.send("create")
        await event(a, "error", code="already_in_room")
        await b.send(f"join {first.lower()}")
        await event(b, "joined", room=first, role="guest")
        await event(a, "peer_joined", room=first)
        await c.send(f"join {first}")
        await event(c, "error", code="room_full")
        second = await create(c)
        assert first != second
        await d.send(f"join {second}")
        await event(d, "joined", room=second, role="guest")
        await event(c, "peer_joined", room=second)
        print("PASS  create/join, case-insensitive codes, room capacity")

        payloads = [b"\x01\x00\xff\x03", bytes(range(256)) * 32, b"\x02\x0a"]
        for payload in payloads:
            await a.send(payload)
        for payload in payloads:
            assert await receive(b) == payload
        await b.send([b"\x00\x07", b"\xff\x10"])
        assert await receive(a) == b"\x00\x07\xff\x10"
        await asyncio.gather(quiet(a), quiet(b), quiet(c), quiet(d))
        print("PASS  bidirectional binary relay, 8192-byte frames, FIFO, room isolation")

        b.transport.abort()
        await event(a, "peer_left", room=first)
        await a.send(b"\x07")
        await event(a, "error", code="peer_unavailable")
        await c.send("leave")
        await event(c, "left", room=second)
        await event(d, "peer_left", room=second)
        await d.send(f"join {first}")
        await event(d, "error", code="room_not_found")
        await a.send(f"join {second}")
        await event(a, "error", code="room_not_found")
        assert await create(a) not in (first, second)
        print("PASS  sudden disconnect, deliberate leave, room cleanup and reuse")

        async with dial() as oversized:
            await event(oversized, "hello", protocol=1)
            await oversized.send(b"\x00" * 8193)
            try:
                await receive(oversized)
            except ConnectionClosed as error:
                assert error.rcvd and error.rcvd.code == 1009, error
            else:
                raise AssertionError("Oversized packet accepted")
        print("PASS  oversized frames rejected")

    for target, status in [(args.url, 403), (args.url.removesuffix("/relay"), 404)]:
        try:
            async with connect(target, **connection_options, origin="https://example.invalid"):
                raise AssertionError("Unexpected upgrade")
        except InvalidStatus as error:
            assert error.response.status_code == status, error
    print("PASS  browser Origins and non-relay paths rejected")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("url")
    parser.add_argument("--ca", help="trusted certificate for TLS test")
    parser.add_argument("--source-a")
    parser.add_argument("--source-b")
    asyncio.run(check(parser.parse_args()))
