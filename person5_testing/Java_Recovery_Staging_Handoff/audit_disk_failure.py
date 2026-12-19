import asyncio, hashlib, json, os, tempfile
from pathlib import Path
from urllib.parse import parse_qs,urlsplit
import websockets
base=Path("/mnt/d/collage/Level_4/first_term/Spark/final pro/Bluesky-Language-Radar/person1_ingestion")
java="/usr/lib/jvm/java-21-openjdk-amd64/bin/java"
os.umask(0o077)
def event(n):
    return {"kind":"commit","time_us":1796333400000000+n*100000,"did":"test",
        "commit":{"operation":"create","rkey":str(n),"rev":str(n),"record":{"langs":["en"]}}}
def key(n):
    e=event(n)
    return hashlib.sha256(json.dumps(["test",str(n),str(n),e["time_us"]],separators=(",",":")).encode()).hexdigest()
async def main():
    connections=0
    async def server(ws):
        nonlocal connections
        connections+=1
        cursor=int(parse_qs(urlsplit(ws.request.path).query).get("cursor",["0"])[0])
        try:
            for n in range(1,11):
                if event(n)["time_us"]>=cursor:
                    await ws.send(json.dumps(event(n)))
                    await asyncio.sleep(.1)
            await ws.wait_closed()
        except websockets.exceptions.ConnectionClosed:pass
    with tempfile.TemporaryDirectory(prefix="bsky-disk-fault-") as tmp:
        spool=Path(tmp)/"spool";spool.mkdir(mode=0o700)
        # /dev/full returns ENOSPC for writes; the symlink exists only in this private test directory.
        fault=spool/"..state.tmp";fault.symlink_to("/dev/full")
        async with websockets.serve(server,"127.0.0.1",0) as srv:
            port=srv.sockets[0].getsockname()[1]
            p=await asyncio.create_subprocess_exec(java,"-cp",str(base/"lib/*"),str(base/"JetstreamSpool.java"),
                str(spool),f"ws://127.0.0.1:{port}/subscribe",stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL)
            try:
                await asyncio.sleep(6)
                assert not (spool/".state").exists()
                fault.unlink()
                for _ in range(240):
                    if len(list(spool.glob("*.json")))==10:break
                    if p.returncode is not None:raise RuntimeError("receiver exited")
                    await asyncio.sleep(.25)
                files={f.stem for f in spool.glob("*.json")}
                assert files=={key(n) for n in range(1,11)},(len(files),connections)
                assert connections>=2
                print("PASS disk-write fault: ENOSPC injected, no cursor committed during failure, 10/10 recovered after repair; connections",connections,flush=True)
            finally:
                if p.returncode is None:p.terminate()
                await p.wait()
asyncio.run(main())
