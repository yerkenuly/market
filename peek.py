import asyncio, json, websockets

# top 20 levels of the BTCUSDT book, pushed every 100ms
URL = "wss://stream.binance.com:9443/ws/btcusdt@depth20@100ms"

async def main():
    async with websockets.connect(URL) as ws:
        for _ in range(5):                      # just 5 frames, then quit
            frame = json.loads(await ws.recv()) # wait for next push from Binance
            print(frame["bids"][:3])            # 3 best bids as [price, quantity]

asyncio.run(main())