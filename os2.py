import asyncio, json, os, websockets

async def test():
    headers = {"Authorization": f"Bearer {os.environ['MOSS_API_KEY']}"}
    async with websockets.connect(
        "wss://api.mosi.cn/v1/realtime?model=moss-live-1.0",
        additional_headers=headers
    ) as ws:
        print("connected")
        await ws.send(json.dumps({"action": "attach_session"}))
        while True:
            msg = await asyncio.wait_for(ws.recv(), timeout=10)
            print("recv:", msg)
            if "session_attached" in msg:
                break

asyncio.run(test())