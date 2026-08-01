import asyncio
from redis.asyncio import Redis

async def side(r, zkey, hkey, n, reverse):
    # read n best prices from the ZSET.
    # reverse=True -> highest first (bids), False -> lowest first (asks)
    prices = await (r.zrevrange(zkey, 0, n-1) if reverse else r.zrange(zkey, 0, n-1))
    if not prices:
        return []
    qtys = await r.hmget(hkey, prices)   # one call for all quantities
    return list(zip(prices, qtys))       # [(price, qty), ...]

async def main():
    r = Redis.from_url("redis://localhost:6379", decode_responses=True)

    bids = await side(r, "orderbook:BTCUSDT:bids", "orderbook:BTCUSDT:bid_qty", 5, True)
    asks = await side(r, "orderbook:BTCUSDT:asks", "orderbook:BTCUSDT:ask_qty", 5, False)

    # keys expire after 5s, so empty means nothing is filling them
    if not bids or not asks:
        print("is book_writer running?")
        return

    print(f"{'ASK price':>14} {'quantity':>14}")
    for p, q in reversed(asks):          # print it top down
        print(f"{p:>14} {q:>14}")

    # bids[0] is the highest buy, asks[0] the lowest sell
    best_bid, best_ask = float(bids[0][0]), float(asks[0][0])
    spread = best_ask - best_bid          # gap between them, in dollars
    # x10000 converts the gap to basis points (1 bp = 0.01%)
    print(f"{'spread':>14} {spread:>12.2f}  ({spread/best_bid*10000:.2f})")

    print(f"{'BID price':>14} {'quantity':>12}")
    for p, q in bids:
        print(f"{p:>14} {q:>12}")

asyncio.run(main())