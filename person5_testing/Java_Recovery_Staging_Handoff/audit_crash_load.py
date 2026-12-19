import asyncio, hashlib, json, os, signal, tempfile, time, sys
from pathlib import Path
import websockets
from urllib.parse import parse_qs,urlsplit
base=Path(__file__).resolve().parents[2] / "person1_ingestion"
java="/usr/lib/jvm/java-21-openjdk-amd64/bin/java"
os.umask(0o077)
SOAK="--soak" in sys.argv
N=7200 if SOAK else 6000
DELAY=1 if SOAK else .05
start_stamp=1796333400000000
def event(n):
    return {"kind":"commit","time_us":start_stamp+n*(1000000 if SOAK else 10000),"did":"test",
            "commit":{"operation":"create","rkey":str(n),"rev":str(n),"record":{"langs":["en"]}}}
def identity(n):
    e=event(n);c=e["commit"]
    return hashlib.sha256(json.dumps([e["did"],c["rkey"],c["rev"],e["time_us"]],
        separators=(",",":")).encode()).hexdigest()+".json"
async def main():
    produced=0
    async def source(ws):
        nonlocal produced
        query=parse_qs(urlsplit(ws.request.path).query)
        cursor=int(query.get("cursor",["0"])[0])
        for n in range(1,N+1):
            if event(n)["time_us"]>=cursor:
                try:await ws.send(json.dumps(event(n)))
                except websockets.exceptions.ConnectionClosed:return
                await asyncio.sleep(DELAY)
        produced=N
        await ws.wait_closed()
    with tempfile.TemporaryDirectory(prefix="bsky-crash-load-") as tmp:
        root=Path(tmp);spool=root/"spool";spool.mkdir(mode=0o700)
        stored=set();duplicates=0;peak=0
        async def drain():
            nonlocal duplicates,peak
            release=time.monotonic()+(40 if SOAK else 7)
            while True:
                files=list(spool.glob("*.json"));peak=max(peak,len(files))
                for f in (files[:8] if time.monotonic()>=release else []):
                    if f.name in stored:duplicates+=1
                    stored.add(f.name)
                    try:f.unlink()
                    except FileNotFoundError:pass
                await asyncio.sleep(.05)
        async with websockets.serve(source,"127.0.0.1",0) as listener:
            port=listener.sockets[0].getsockname()[1]
            async def launch():
                return await asyncio.create_subprocess_exec(java,"-cp",str(base/"lib/*"),
                    str(base/"JetstreamSpool.java"),str(spool),f"ws://127.0.0.1:{port}/subscribe",
                    stdout=asyncio.subprocess.DEVNULL,stderr=asyncio.subprocess.DEVNULL)
            task=asyncio.create_task(drain());p=await launch()
            try:
                deadline=time.monotonic()+(7800 if SOAK else 480)
                while len(stored)<80 and time.monotonic()<deadline:
                    if p.returncode is not None:raise RuntimeError("receiver exited")
                    await asyncio.sleep(.1)
                assert len(stored)>=80,len(stored)
                p.kill();await p.wait()
                await asyncio.sleep(.5)
                p=await launch()
                while len(stored)<N and time.monotonic()<deadline:
                    if p.returncode is not None:raise RuntimeError("receiver exited")
                    await asyncio.sleep(.2)
                expected={identity(n) for n in range(1,N+1)}
                missing=expected-stored
                print("CRASH LOAD expected",N,"stored",len(stored),"missing",len(missing),
                      "duplicate files",duplicates,"peak queue",peak,flush=True)
                assert not missing and duplicates==0 and peak==32
            finally:
                if p.returncode is None:p.terminate();await p.wait()
                task.cancel();await asyncio.gather(task,return_exceptions=True)
asyncio.run(main())
