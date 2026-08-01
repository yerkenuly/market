import asyncio, json, websockets
from redis.asyncio import Redis
import time

# top 20 levels of the BTCUSDT book, pushed every 100ms
URL  = "wss://stream.binance.com:9443/ws/btcusdt@depth20@100ms"

# Redis key names. ZSET holds prices (sorted), HASH holds quantity for each price.
BIDS = "orderbook:BTCUSDT:bids"      # ZSET: buy prices
BQTY = "orderbook:BTCUSDT:bid_qty"   # HASH: price -> how much
ASKS = "orderbook:BTCUSDT:asks"      # ZSET: sell prices
AQTY = "orderbook:BTCUSDT:ask_qty"   # HASH: price -> how much
META = "orderbook:BTCUSDT:meta"      # HASH: bookkeeping (update id, timestamp)

def levels_of(side):
    # [[price, qty], ...] -> {price: qty}, dropping qty 0 (means level was removed)
    return {p: q for p, q in side if float(q) != 0}

async def main():
    # decode_responses=True -> Redis gives back str, not bytes
    r = Redis.from_url("redis://localhost:6379", decode_responses = True)
    await r.ping()                      # fail now if Redis is not running
    print("redis ok")

    # sanity check: write a key with 30s expiry, read its TTL back.
    # much less than 30 means Redis' clock is off, so our expire(5) would misbehave.
    await r.set("__clock_probe", "1", ex=30)
    ttl = await r.ttl("__clock_probe")
    if ttl < 25:
        print(f"ВНИМАНИЕ: часы Redis разошлись с хостом, TTL 30 сек -> {ttl}")

    n = 0                               # frames processed so far
    last_id = -1                        # highest update id seen
    while True: # reconnect
        try:
            async with websockets.connect(URL) as ws:
                print("connected to websocket")

                while True: # read frames
                    frame = json.loads(await ws.recv())   # blocks until Binance pushes

                    # skip old/duplicate frames so we never overwrite newer prices
                    if frame["lastUpdateId"] <= last_id:
                        continue
                    last_id = frame["lastUpdateId"]


                    asks = levels_of(frame["asks"])
                    bids = levels_of(frame["bids"])


                    # transaction=True -> all commands below run as one atomic block,
                    # so a reader never sees a half-written book
                    pipe = r.pipeline(transaction=True)
                    pipe.delete(BIDS, BQTY, ASKS, AQTY)   # wipe old book, this frame replaces it
                    if bids:
                        # price is both the member and the score, so Redis sorts by price
                        pipe.zadd(BIDS, {p: float(p) for p in bids})
                        pipe.hset(BQTY, mapping=bids)     # same price strings as keys here
                    if asks:
                        pipe.zadd(ASKS, {p: float(p) for p in asks})
                        pipe.hset(AQTY, mapping=asks)
                    pipe.hset(META, mapping={
                        "lastUpdateId": frame["lastUpdateId"],
                        "ts_local": f"{time.time():.3f}",
                    })
                    # if this writer dies, keys vanish in 5s instead of serving stale prices
                    for key in (BIDS, BQTY, ASKS, AQTY, META):
                        pipe.expire(key, 5)
                    await pipe.execute()                  # send everything in one round-trip

                    n += 1
                    if n % 10 == 0:                       # progress print every 10th frame
                        print("write to Redis:", await r.zcard(BIDS), "bids,",
                              await r.zcard(ASKS), "asks")
                        print(n, "frames", frame["bids"][0][0], "/", frame["asks"][0][0])                        

        # dropped connection / network error -> wait and let the outer loop reconnect.
        # Binance closes sockets after 24h, so this is expected, not a bug.
        except (websockets.exceptions.ConnectionClosed, OSError, asyncio.TimeoutError) as e:
            print('reconnect in 3 seconds', e)
            await asyncio.sleep(3)

asyncio.run(main())