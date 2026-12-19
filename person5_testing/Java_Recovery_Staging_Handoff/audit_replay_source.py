import asyncio,json
from urllib.parse import parse_qs,urlsplit
import websockets
def event(n):
    return {"kind":"commit","time_us":1796333407000000+n*100000,"did":"test-did",
        "commit":{"operation":"create","rkey":str(n),"rev":str(n),
                  "record":{"langs":["en"],"text":"synthetic private"}}}
async def main():
    connections=0
    async def handler(ws):
        nonlocal connections
        connections+=1
        if connections==1:
            for n in range(1,4):await ws.send(json.dumps(event(n)))
            await asyncio.sleep(1)
            await ws.close()
        else:
            cursor=int(parse_qs(urlsplit(ws.request.path).query).get("cursor",["0"])[0])
            for n in range(1,10):
                if event(n)["time_us"]>=cursor:await ws.send(json.dumps(event(n)))
            await ws.wait_closed()
    async with websockets.serve(handler,"127.0.0.1",19101):
        await asyncio.Future()
asyncio.run(main())
