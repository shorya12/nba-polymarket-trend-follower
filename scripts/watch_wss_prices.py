"""Watch live WSS price updates to verify the feed is working."""

import asyncio
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from Fabric_Polymarket.ws_feed import WebSocketFeed
from Fabric_Polymarket.nba_discovery import NBADiscovery


async def main():
    discovery = NBADiscovery()
    markets = await discovery.fetch_todays_games()
    await discovery.close()

    active_tokens = {}
    for m in markets:
        for i, tid in enumerate(m.token_ids):
            active_tokens[tid] = f"{m.outcomes[i][:12]} ({m.title[:20]})"

    feed = WebSocketFeed(token_ids=list(active_tokens.keys()))
    task = asyncio.create_task(feed.run())
    await asyncio.sleep(3)

    print("Watching WSS price updates for 15s...\n")
    prev = {}
    for tid in active_tokens:
        s = feed.get_state(tid)
        if s:
            prev[tid] = (s.best_bid, s.best_ask)

    updates = 0
    for tick in range(15):
        await asyncio.sleep(1)
        for tid, label in active_tokens.items():
            s = feed.get_state(tid)
            if not s:
                continue
            old = prev.get(tid, (None, None))
            cur = (s.best_bid, s.best_ask)
            if cur != old:
                print(
                    f"  [{tick+1}s] {label}: "
                    f"bid {old[0]}->{s.best_bid}  ask {old[1]}->{s.best_ask}"
                )
                prev[tid] = cur
                updates += 1

    print(f"\n{updates} price updates in 15s.")
    if updates == 0:
        print("Markets are quiet - no order book changes happening.")
    await feed.close()
    task.cancel()


if __name__ == "__main__":
    asyncio.run(main())
