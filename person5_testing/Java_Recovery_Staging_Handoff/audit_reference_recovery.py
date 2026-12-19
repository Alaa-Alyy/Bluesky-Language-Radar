import asyncio, hashlib, json, os, subprocess, tempfile, time
from pathlib import Path
import websockets
base=Path("/mnt/d/collage/Level_4/first_term/Spark/final pro/Bluesky-Language-Radar/person5_testing/Integrated_Java_Recovery_Test")
java="/usr/lib/jvm/java-21-openjdk-amd64/bin/java"
jars="/home/aya/bluesky-tools/spark-3.5.1-bin-hadoop3-scala2.13/jars/*"
url="wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections=app.bsky.feed.post"
os.umask(0o077)
def key(e):
    try:
        c=e["commit"]; stamp=e["time_us"]
        if type(stamp) is not int or stamp<=0 or not all(isinstance(x,str) for x in [e["did"],c["rkey"],c["rev"]]):return None
        raw=json.dumps([e["did"],c["rkey"],c["rev"],stamp],ensure_ascii=False,separators=(",",":"))
        return hashlib.sha256(raw.encode()).hexdigest()
    except (KeyError,TypeError):return None
async def main():
    phase="before"; ref={"before":set(),"offline":set(),"after":set()}
    ready=asyncio.Event()
    async def reference():
        async with websockets.connect(url,max_size=2**21) as ws:
            ready.set()
            async for msg in ws:
                try:k=key(json.loads(msg))
                except (ValueError,TypeError):continue
                if k:ref[phase].add(k)
    with tempfile.TemporaryDirectory(prefix="bsky-reference-") as tmp:
        root=Path(tmp);spool=root/"spool";spool.mkdir(mode=0o700)
        async def start():
            return await asyncio.create_subprocess_exec(java,"-cp",jars,str(base/"IntegratedJetstream.java"),
                str(spool),url,stdout=asyncio.subprocess.DEVNULL,stderr=asyncio.subprocess.DEVNULL)
        async def stop(p):
            if p.returncode is None:p.terminate()
            await p.wait()
        async def drain():
            while True:
                for f in spool.glob("*.json"):
                    try:f.unlink()
                    except FileNotFoundError:pass
                await asyncio.sleep(.05)
        r=asyncio.create_task(reference())
        await asyncio.wait_for(ready.wait(),25)
        d=asyncio.create_task(drain())
        p=await start()
        try:
            await asyncio.sleep(7)
            await stop(p)
            phase="offline"
            await asyncio.sleep(4)
            phase="after"
            p=await start()
            await asyncio.sleep(12)
            await stop(p)
            state=json.loads((spool/".state").read_text())
            stored=set(state["seen"])
            offline=ref["offline"]
            assert len(offline)>0 and len(ref["before"])>0 and len(ref["after"])>0
            print("REFERENCE before",len(ref["before"]),"offline",len(offline),"after",len(ref["after"]),flush=True)
            print("OFFLINE recovered",len(offline & stored),"missing_vs_reference",len(offline-stored),flush=True)
            print("TOTAL stored",len(stored),"reference_unique",len(set.union(*ref.values())),flush=True)
            print("Comparison covers independently observed events only.",flush=True)
        finally:
            await stop(p)
            d.cancel();r.cancel()
            await asyncio.gather(d,r,return_exceptions=True)
asyncio.run(main())
