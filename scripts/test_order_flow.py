"""
Test script: Round-trip order flow — BUY (fill) then SELL on a live NBA market.

1. Discover active NBA market
2. BUY at best ask (crosses spread → immediate fill) — minimum $1
3. Confirm fill
4. Sync CTF allowance for the token
5. SELL at best bid (crosses spread → immediate fill)
6. Confirm sell fill
"""

import asyncio
import math
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.polymarket_client.client import PolymarketClient
from src.polymarket_client.types import OrderSide
from src.common.config import load_env_settings
from Fabric_Polymarket.nba_discovery import NBADiscovery


async def main():
    print("=" * 60)
    print("ROUND-TRIP ORDER FLOW TEST")
    print("BUY (fill) → sync CTF → SELL (fill)")
    print("=" * 60)

    # --- 1. Load credentials & init client ---
    env = load_env_settings()
    if not env.private_key:
        print("ERROR: POLYBOT_PRIVATE_KEY not set in .env")
        return

    client = PolymarketClient(
        host="https://clob.polymarket.com",
        chain_id=137,
        private_key=env.private_key,
        funder=env.funder_address or None,
        signature_type=env.signature_type,
    )
    print(f"Wallet: {client.address}")

    balance = await client.get_usdc_balance()
    print(f"USDC balance: ${balance:.2f}")

    # --- 2. Sync USDC allowance ---
    from py_clob_client.clob_types import AssetType, BalanceAllowanceParams

    try:
        usdc_params = BalanceAllowanceParams(asset_type=AssetType.COLLATERAL)
        await asyncio.to_thread(client._client.update_balance_allowance, usdc_params)
        print("USDC allowance synced")
    except Exception as e:
        print(f"USDC allowance sync failed: {e}")

    # --- 3. Discover NBA market ---
    print("\nDiscovering NBA markets...")
    discovery = NBADiscovery()
    try:
        markets = await discovery.fetch_todays_games()
        if not markets:
            import aiohttp
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as session:
                async with session.get(
                    "https://gamma-api.polymarket.com/events",
                    params={"series_id": "10345", "active": "true", "closed": "false", "limit": "10"},
                ) as resp:
                    if resp.status == 200:
                        events = await resp.json()
                        for event in events:
                            m = discovery._extract_best_moneyline(event)
                            if m and m.token_ids:
                                markets = [m]
                                break
    finally:
        await discovery.close()

    if not markets:
        print("ERROR: No active NBA markets found")
        return

    # Pick the market with highest liquidity
    market = max(markets, key=lambda m: m.liquidity)
    token_id = market.token_ids[0]
    outcome = market.outcomes[0]

    print(f"\nMarket: {market.title}")
    print(f"Outcome: {outcome}")
    print(f"Liquidity: ${market.liquidity:,.0f}")

    # --- 4. Fetch order book ---
    book = await client.get_order_book(token_id)
    print(f"\nOrder book:")
    print(f"  Best bid: {book.best_bid_price}  (depth: {book.bid_depth():.0f} tokens)")
    print(f"  Best ask: {book.best_ask_price}  (depth: {book.ask_depth():.0f} tokens)")
    print(f"  Spread:   {book.spread}")

    if not book.best_bid_price or not book.best_ask_price:
        print("ERROR: No bids or asks")
        return

    # --- 5. BUY at the ask (taker → immediate fill) ---
    buy_price = book.best_ask_price
    # Minimum marketable order is $1. Compute size to hit $1 exactly.
    buy_size = math.ceil(1.0 / buy_price)  # round UP to meet $1 minimum
    cost = buy_size * buy_price

    print(f"\n{'='*40}")
    print(f"STEP 1: BUY {buy_size} tokens @ {buy_price} (${cost:.2f})")
    print(f"{'='*40}")

    buy_order = None
    try:
        buy_order = await client.place_limit_order(
            token_id=token_id,
            side=OrderSide.BUY,
            price=buy_price,
            size=float(buy_size),
        )
        print(f"  BUY ORDER PLACED")
        print(f"  Order ID: {buy_order.id}")
        print(f"  Status: {buy_order.status.value}")
    except Exception as e:
        print(f"  BUY FAILED: {e}")
        return

    # --- 6. Wait for fill ---
    print(f"\nWaiting for BUY fill...")
    filled = False
    for i in range(10):
        await asyncio.sleep(2)
        open_orders = await client.get_open_orders(token_id=token_id)
        order_ids = [o.id for o in open_orders]
        if buy_order.id not in order_ids:
            print(f"  BUY filled (after {(i+1)*2}s)")
            filled = True
            break
        print(f"  Still open... ({(i+1)*2}s)")

    if not filled:
        print("  BUY did not fill in 20s — cancelling")
        await client.cancel_order(buy_order.id)
        return

    # Confirm via fills API
    fills = await client.get_fills(token_id=token_id)
    buy_fills = [f for f in fills if f.order_id == buy_order.id]
    if buy_fills:
        fill = buy_fills[0]
        print(f"  CONFIRMED: {fill.size} @ {fill.price} (fee: {fill.fee})")
    else:
        print(f"  Fill not in fills API yet (delayed), proceeding anyway")
        if fills:
            print(f"  Recent fills ({len(fills)}):")
            for f in fills[:3]:
                print(f"    {f.side.value} {f.size} @ {f.price}")

    # --- 7. Sync CTF allowance (CRITICAL for SELL) ---
    print(f"\nSyncing CTF allowance for token...")
    try:
        ctf_params = BalanceAllowanceParams(
            asset_type=AssetType.CONDITIONAL,
            token_id=token_id,
        )
        await asyncio.to_thread(client._client.update_balance_allowance, ctf_params)
        print("  CTF allowance synced")
    except Exception as e:
        print(f"  CTF sync failed: {e}")
        return

    # Let state propagate
    await asyncio.sleep(3)

    # --- 8. Refresh order book for SELL ---
    book = await client.get_order_book(token_id)
    print(f"\nRefreshed order book:")
    print(f"  Best bid: {book.best_bid_price}")
    print(f"  Best ask: {book.best_ask_price}")

    # --- 9. SELL at the bid (taker → immediate fill) ---
    sell_price = book.best_bid_price
    sell_size = float(buy_size)  # Sell everything we bought

    print(f"\n{'='*40}")
    print(f"STEP 2: SELL {sell_size} tokens @ {sell_price} (${sell_size * sell_price:.2f})")
    print(f"{'='*40}")

    sell_order = None
    try:
        sell_order = await client.place_limit_order(
            token_id=token_id,
            side=OrderSide.SELL,
            price=sell_price,
            size=sell_size,
        )
        print(f"  SELL ORDER PLACED")
        print(f"  Order ID: {sell_order.id}")
        print(f"  Status: {sell_order.status.value}")
    except Exception as e:
        print(f"  SELL FAILED: {e}")
        print(f"\n  Possible causes:")
        print(f"  - CTF allowance not propagated yet")
        print(f"  - Buy didn't fully fill")
        print(f"  - Minimum sell size not met")
        return

    # --- 10. Wait for sell fill ---
    print(f"\nWaiting for SELL fill...")
    sell_filled = False
    for i in range(10):
        await asyncio.sleep(2)
        open_orders = await client.get_open_orders(token_id=token_id)
        order_ids = [o.id for o in open_orders]
        if sell_order.id not in order_ids:
            print(f"  SELL filled (after {(i+1)*2}s)")
            sell_filled = True
            break
        print(f"  Still open... ({(i+1)*2}s)")

    if not sell_filled:
        print("  SELL did not fill in 20s — cancelling")
        await client.cancel_order(sell_order.id)

    # --- 11. Final state ---
    final_balance = await client.get_usdc_balance()
    spread_cost = buy_size * (buy_price - sell_price) if sell_order else 0

    print(f"\n{'='*60}")
    print(f"ROUND-TRIP TEST COMPLETE")
    print(f"{'='*60}")
    print(f"  Market:      {market.title} — {outcome}")
    print(f"  BUY:         {buy_size} @ {buy_price} = ${buy_size * buy_price:.2f}  FILLED")
    if sell_order:
        status = "FILLED" if sell_filled else "NOT FILLED (cancelled)"
        print(f"  SELL:        {sell_size:.0f} @ {sell_price} = ${sell_size * sell_price:.2f}  {status}")
    else:
        print(f"  SELL:        FAILED TO PLACE")
    print(f"  Balance:     ${balance:.2f} -> ${final_balance:.2f} (delta ${final_balance - balance:+.2f})")
    print(f"  Spread loss: ${spread_cost:.2f}")
    print(f"{'='*60}")


if __name__ == "__main__":
    asyncio.run(main())
