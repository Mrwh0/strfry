"""NIP-50 activation and latency on an isolated signed catalog (Linux)."""

import argparse
import asyncio
from contextlib import contextmanager
import json
from pathlib import Path
import re
import socket
import statistics
import subprocess
import tempfile
import time
from urllib.request import Request, urlopen

from nostr_sdk import EventBuilder, Keys, Kind, Tag, Timestamp
import websockets


def listing(key, index, name, timestamp):
    identifier = str(index)
    content = dict(id=identifier, name=name, stall_id="shop", currency="SAT", price=1000 + index,
                   description="Quilted lining" if index == 0 else "Waxed cotton lining")
    tags = [Tag.parse(["d", identifier]), Tag.parse(["t", "limited" if index < 2 else "travel"])]
    event = EventBuilder(Kind(30018), json.dumps(content)).tags(tags)
    return event.custom_created_at(Timestamp.from_secs(timestamp)).sign_with_keys(key).as_json()


def seed(work, baseline, count):
    sellers = [Keys.generate() for _ in range(500)]
    now = int(time.time()) - count - 2
    with (work / "catalog.jsonl").open("w+") as stream:
        for i in range(count):
            title = "Birchwood Tray" if i == 0 else f"Canvas Bag {i}"
            print(listing(sellers[i % len(sellers)], i, title, now + i), file=stream)
        stream.seek(0)
        result = subprocess.run([baseline, "--config=./base.conf", "import"], cwd=work, stdin=stream,
                                capture_output=True, text=True, check=True, timeout=180)
        assert f"{count} added, 0 rejected, 0 dups" in result.stderr, result.stderr[-400:]
    print(f"Imported {count} signed products from 500 sellers", flush=True)


@contextmanager
def relay(binary, work, search, nips):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    config = f'''db = "./db/"
relay {{
    bind = "127.0.0.1"
    port = {port}
    nofiles = 0
    info {{ nips = "{nips}" }}
    search {{ enabled = {search} backend = "lmdb" indexedKinds = "30018" }}
}}
'''
    (work / "relay.conf").write_text(config)
    with (work / "relay.log").open("a") as log:
        process = subprocess.Popen([binary, "--config=./relay.conf", "relay"], cwd=work,
                                   stdout=log, stderr=log)
        try:
            for _ in range(200):
                if process.poll() is not None:
                    raise RuntimeError((work / "relay.log").read_text()[-600:])
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=1):
                        break
                except OSError:
                    time.sleep(0.02)
            else:
                raise TimeoutError("missing loopback listener")
            yield port, process.pid
        finally:
            if process.poll() is None:
                process.terminate()
            process.wait(timeout=15)


def advertised(port):
    req = Request(f"http://127.0.0.1:{port}/", headers={"Accept": "application/nostr+json"})
    with urlopen(req, timeout=3) as response:
        return json.load(response)["supported_nips"]


async def query(ws, term, closed=False):
    request = {"search": term, "kinds": [30018], "limit": 100, "until": int(time.time())}
    await ws.send(json.dumps(["REQ", "catalog", request]))
    rows = []
    while True:
        msg = json.loads(await asyncio.wait_for(ws.recv(), timeout=8))
        if closed:
            assert msg[:2] == ["CLOSED", "catalog"], msg[:2]
            return
        if msg == ["EOSE", "catalog"]:
            await ws.send('["CLOSE","catalog"]')
            return rows
        assert msg[:2] == ["EVENT", "catalog"] and msg[2]["kind"] == 30018
        rows.append(msg[2])


async def benchmark(binary, baseline, work, count):
    (work / "db").mkdir()
    (work / "base.conf").write_text('db = "./db/"\n')
    seed(work, baseline, count)
    explicit = "[1,11,15,50,85]"
    with relay(binary, work, "false", explicit) as (port, _):
        assert advertised(port) == [1, 11, 15, 85]
        async with websockets.connect(f"ws://127.0.0.1:{port}/") as ws:
            await query(ws, "Birchwood", closed=True)

    start = time.monotonic()
    with relay(binary, work, "true", explicit) as (port, pid):
        assert advertised(port) == [1, 11, 15, 85]
        async with websockets.connect(f"ws://127.0.0.1:{port}/", compression=None) as ws:
            # A high-ID live write during backfill must not displace historical postings.
            raw = listing(Keys.generate(), count, "Birchwood Basket", int(time.time()) - 1)
            await ws.send('["EVENT",' + raw + ']')
            reply = json.loads(await asyncio.wait_for(ws.recv(), 5))
            assert reply[:3] == ["OK", json.loads(raw)["id"], True], reply
            while 50 not in advertised(port):
                if time.monotonic() - start > 300:
                    raise TimeoutError((work / "relay.log").read_text()[-600:])
                await asyncio.sleep(0.1)
            print(f"Ready without restart after {time.monotonic() - start:.2f}s", flush=True)
            assert advertised(port) == [1, 11, 15, 50, 85]
            assert len(await query(ws, "Birchwood")) == 2
            assert len(await query(ws, "quilted")) == 1
            assert not await query(ws, "limited")
            for term, expected in (("Birchwood Tray", 1), ("canvas", 100), ("missingword", 0)):
                samples = []
                for _ in range(40):
                    before = time.perf_counter()
                    rows = await query(ws, term)
                    samples.append((time.perf_counter() - before) * 1000)
                    assert len(rows) == expected and len({row["id"] for row in rows}) == expected
                    assert all(term.lower() in row["content"].lower() for row in rows)
                print(f"{term}: median {statistics.median(samples):.3f}ms p95 {sorted(samples)[37]:.3f}ms")
            status = Path(f"/proc/{pid}/status").read_text()
            for label in ("VmRSS", "VmHWM"):
                kb = int(re.search(rf"{label}:\s+(\d+)", status)[1])
                print(f"{label}: {kb / 1024:.1f} MiB")
    stats = subprocess.check_output([binary, "--config=./relay.conf", "search_index_stats"],
                                    cwd=work, text=True, stderr=subprocess.DEVNULL)
    meta = int(re.search(r"SearchDocMeta:\s+entries\s+:\s+(\d+)", stats)[1])
    assert meta == count + 1, meta
    print(f"Indexed {meta} products; allocated DB: {(work / 'db/data.mdb').stat().st_blocks / 2048:.1f} MiB")
    for nips, expected in (("", True), ("[1,11,15,85]", False)):
        with relay(binary, work, "true", nips) as (port, _):
            deadline = time.monotonic() + 5
            while expected and 50 not in advertised(port) and time.monotonic() < deadline:
                await asyncio.sleep(0.05)
            assert (50 in advertised(port)) == expected
            if not nips:
                assert {59, 77} <= set(advertised(port))
            async with websockets.connect(f"ws://127.0.0.1:{port}/") as ws:
                assert len(await query(ws, "Birchwood")) == 2
                await ws.send('["COUNT","count",{"kinds":[30018],"search":"Birchwood"}]')
                assert json.loads(await asyncio.wait_for(ws.recv(), 5))[:2] == ["CLOSED", "count"]
    print("PASS: readiness, explicit NIP list, auto-detection, live write, search and restart")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("./strfry"))
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--count", type=int, default=1500)
    args = parser.parse_args()
    if args.count < 1500:
        parser.error("use at least 1500 products to exercise catch-up across batches")
    with tempfile.TemporaryDirectory(prefix="strfry-market-") as directory:
        asyncio.run(benchmark(args.binary.resolve(), (args.baseline or args.binary).resolve(),
                              Path(directory), args.count))
