import asyncio
import json
import time
from urllib.parse import urlencode
import websockets

async def main():
    now = time.time_ns() // 1000
    requested = now - 2 * 3600 * 1_000_000
    url = 'wss://jetstream2.us-east.bsky.network/subscribe?' + urlencode({'wantedCollections':'app.bsky.feed.post','cursor':requested})
    async with websockets.connect(url, open_timeout=15, max_size=8_000_000) as ws:
        times = []
        for _ in range(20):
            msg = json.loads(await asyncio.wait_for(ws.recv(), 15))
            if 'time_us' in msg:
                times.append(msg['time_us'])
        print('requested_cursor_us', requested)
        print('first_event_time_us', times[0] if times else None)
        print('last_event_time_us', times[-1] if times else None)
        if times:
            print('first_event_age_seconds', round((now-times[0])/1e6, 2))
            print('first_event_minus_requested_seconds', round((times[0]-requested)/1e6, 2))

asyncio.run(main())
