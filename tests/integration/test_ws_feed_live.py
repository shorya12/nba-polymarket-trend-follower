"""
Integration tests for WebSocket feed against live Polymarket CLOB.

Tests real WSS connectivity, price reception, REST price comparison,
reconnection behavior, and keepalive over extended periods.

Requires network access. Run with:
    pytest tests/integration/test_ws_feed_live.py -v -s
"""

import asyncio
import sys
import os

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from Fabric_Polymarket.ws_feed import WebSocketFeed, MarketState
from Fabric_Polymarket.nba_discovery import NBADiscovery


# ── Fixtures ───────────────────────────────────────────────────────────


@pytest.fixture
async def nba_token_ids():
    """Discover real NBA token IDs for testing."""
    discovery = NBADiscovery()
    try:
        markets = await discovery.fetch_todays_games()
        if not markets:
            # Fallback: any active NBA market
            import aiohttp

            async with aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=10)
            ) as session:
                async with session.get(
                    "https://gamma-api.polymarket.com/events",
                    params={
                        "series_id": "10345",
                        "active": "true",
                        "closed": "false",
                        "limit": "5",
                    },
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
        pytest.skip("No active NBA markets found")

    market = markets[0]
    return market.token_ids, market.title


# ── Test: WSS connects and receives events ─────────────────────────────


@pytest.mark.asyncio
async def test_wss_connects_and_receives_data(nba_token_ids):
    """Connect to live WSS, subscribe to NBA tokens, verify data arrives."""
    token_ids, title = nba_token_ids
    print(f"\nMarket: {title}")
    print(f"Token IDs: {[t[:20] + '...' for t in token_ids]}")

    feed = WebSocketFeed(token_ids=token_ids)
    task = asyncio.create_task(feed.run())

    try:
        # Wait for connection + initial book snapshots (up to 10s)
        for i in range(20):
            await asyncio.sleep(0.5)
            if feed.is_connected:
                break
        assert feed.is_connected, "Failed to connect to WSS within 10s"
        print(f"Connected after {(i+1)*0.5:.1f}s")

        # Wait for at least one token to have data (up to 15s)
        got_data = False
        for i in range(30):
            await asyncio.sleep(0.5)
            for tid in token_ids:
                state = feed.get_state(tid)
                if state is not None and (
                    state.best_bid is not None or state.best_ask is not None
                ):
                    got_data = True
                    break
            if got_data:
                break

        assert got_data, "No price data received from WSS within 15s"

        # Print received state
        for tid in token_ids:
            state = feed.get_state(tid)
            if state:
                print(
                    f"  Token {tid[:20]}...: "
                    f"bid={state.best_bid} ask={state.best_ask} "
                    f"price={state.price:.4f} stale={state.is_stale}"
                )
            else:
                print(f"  Token {tid[:20]}...: no data yet")

    finally:
        await feed.close()
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass


# ── Test: WSS prices match REST prices ─────────────────────────────────


@pytest.mark.asyncio
async def test_wss_prices_match_rest(nba_token_ids):
    """Compare WSS-cached prices against REST fetch_price() for same tokens."""
    token_ids, title = nba_token_ids
    print(f"\nMarket: {title}")

    feed = WebSocketFeed(token_ids=token_ids)
    task = asyncio.create_task(feed.run())

    try:
        # Wait for WSS data to arrive
        await asyncio.sleep(5)

        if not feed.is_connected:
            pytest.skip("Could not connect to WSS")

        # Fetch REST prices for comparison
        discovery = NBADiscovery()
        try:
            for tid in token_ids:
                ws_state = feed.get_state(tid)
                rest_price = await discovery.fetch_price(tid)

                if ws_state is None:
                    print(f"  Token {tid[:20]}...: WSS=no data, REST={rest_price:.4f}")
                    continue

                ws_price = ws_state.price
                diff = abs(ws_price - rest_price)

                print(
                    f"  Token {tid[:20]}...: "
                    f"WSS={ws_price:.4f} REST={rest_price:.4f} "
                    f"diff={diff:.4f}"
                )

                # Prices should be within 5% of each other
                # (WS might be slightly ahead of REST due to real-time updates)
                if rest_price > 0 and ws_price > 0:
                    pct_diff = diff / rest_price
                    assert pct_diff < 0.05, (
                        f"WSS price {ws_price:.4f} diverges from REST "
                        f"{rest_price:.4f} by {pct_diff:.1%}"
                    )
        finally:
            await discovery.close()

    finally:
        await feed.close()
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass


# ── Test: Dynamic subscribe/unsubscribe ────────────────────────────────


@pytest.mark.asyncio
async def test_dynamic_subscribe(nba_token_ids):
    """Start with one token, subscribe to another while connected."""
    token_ids, title = nba_token_ids
    if len(token_ids) < 2:
        pytest.skip("Need at least 2 token IDs for this test")

    # Start with just the first token
    feed = WebSocketFeed(token_ids=[token_ids[0]])
    task = asyncio.create_task(feed.run())

    try:
        # Wait for connection
        for _ in range(20):
            await asyncio.sleep(0.5)
            if feed.is_connected:
                break
        assert feed.is_connected

        # Subscribe to second token dynamically
        await feed.subscribe([token_ids[1]])
        assert token_ids[1] in feed.subscribed_tokens

        # Wait for data on the second token
        await asyncio.sleep(5)

        state = feed.get_state(token_ids[1])
        print(f"\nDynamically subscribed token {token_ids[1][:20]}...: ", end="")
        if state:
            print(f"bid={state.best_bid} ask={state.best_ask}")
        else:
            print("no data yet (market may be inactive)")

    finally:
        await feed.close()
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass


# ── Test: Reconnection after close ─────────────────────────────────────


@pytest.mark.asyncio
async def test_reconnection(nba_token_ids):
    """Close the WS connection and verify it reconnects automatically."""
    token_ids, title = nba_token_ids

    feed = WebSocketFeed(token_ids=token_ids)
    task = asyncio.create_task(feed.run())

    try:
        # Wait for initial connection
        for _ in range(20):
            await asyncio.sleep(0.5)
            if feed.is_connected:
                break
        assert feed.is_connected, "Initial connection failed"
        print("\nConnected initially")

        # Clear cached state so we can verify fresh data arrives after reconnect
        for tid in token_ids:
            feed._state.pop(tid, None)

        # Force close the connection
        if feed._ws:
            await feed._ws.close()
        print("Forced close")

        # Wait for reconnection + fresh data (up to 15s)
        # Reconnection may be near-instant, so we check for fresh data
        got_fresh_data = False
        for i in range(30):
            await asyncio.sleep(0.5)
            if feed.is_connected and any(
                feed.get_state(tid) is not None for tid in token_ids
            ):
                got_fresh_data = True
                break

        assert got_fresh_data, "No fresh data after reconnect within 15s"
        assert feed.is_connected, "Not connected after reconnect"
        print(f"Reconnected with fresh data after {(i+1)*0.5:.1f}s")

    finally:
        await feed.close()
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass


# ── Test: Keepalive over 30s+ ──────────────────────────────────────────


@pytest.mark.asyncio
async def test_keepalive_30s(nba_token_ids):
    """Verify connection stays alive for 35+ seconds via PING keepalive."""
    token_ids, title = nba_token_ids

    feed = WebSocketFeed(token_ids=token_ids)
    task = asyncio.create_task(feed.run())

    try:
        # Wait for connection
        for _ in range(20):
            await asyncio.sleep(0.5)
            if feed.is_connected:
                break
        assert feed.is_connected
        print(f"\nConnected, waiting 35s to test keepalive...")

        # Check connection stays alive every 5s for 35 seconds
        for i in range(7):
            await asyncio.sleep(5)
            assert feed.is_connected, f"Connection dropped at {(i+1)*5}s"
            # Check for fresh data
            fresh_count = sum(
                1
                for tid in token_ids
                if feed.get_state(tid) is not None and not feed.get_state(tid).is_stale
            )
            print(f"  {(i+1)*5}s: connected={feed.is_connected}, fresh_tokens={fresh_count}/{len(token_ids)}")

        print("Keepalive test passed — connection stable for 35s")

    finally:
        await feed.close()
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
