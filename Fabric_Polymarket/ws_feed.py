"""
WebSocket feed for real-time Polymarket CLOB market data.

Connects to the MARKET channel at wss://ws-subscriptions-clob.polymarket.com
and maintains a local cache of best bid/ask/last trade per token.

No authentication required for the MARKET channel.

Usage:
    feed = WebSocketFeed(token_ids=["abc123", "def456"])
    asyncio.create_task(feed.run())       # background task
    state = feed.get_state("abc123")      # read cached price
    await feed.close()                    # shutdown
"""

import asyncio
import json
import time
from dataclasses import dataclass, field
from typing import Any

import websockets
from websockets.asyncio.client import ClientConnection

from src.common.logging import get_logger

logger = get_logger(__name__)

WSS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
PING_INTERVAL = 10  # seconds
STALE_THRESHOLD = 30.0  # seconds before data considered stale
RECONNECT_BASE_DELAY = 1.0
RECONNECT_MAX_DELAY = 30.0


@dataclass(frozen=True)
class MarketState:
    """Immutable snapshot of a token's market state from WebSocket events.

    Frozen dataclass ensures atomic reads — the runner always sees
    a consistent snapshot, never a half-updated object.
    """

    token_id: str
    best_bid: float | None = None
    best_ask: float | None = None
    last_trade_price: float | None = None
    last_trade_size: float | None = None
    updated_at: float = field(default_factory=time.time)

    @property
    def mid_price(self) -> float | None:
        """Mid price from best bid/ask."""
        if self.best_bid is not None and self.best_ask is not None:
            return (self.best_bid + self.best_ask) / 2
        return self.last_trade_price

    @property
    def is_stale(self) -> bool:
        """True if data hasn't been updated within STALE_THRESHOLD."""
        return (time.time() - self.updated_at) > STALE_THRESHOLD

    @property
    def price(self) -> float:
        """Best available price (mid > last_trade > 0). Decimal [0-1]."""
        mid = self.mid_price
        if mid is not None:
            return mid
        return 0.0


class WebSocketFeed:
    """
    Async WebSocket client for Polymarket MARKET channel.

    Maintains a dict[token_id, MarketState] updated by incoming events.
    Handles reconnection with exponential backoff and PING keepalive.
    """

    def __init__(
        self,
        token_ids: list[str] | None = None,
        url: str = WSS_URL,
        on_resolved: Any | None = None,
    ) -> None:
        """
        Args:
            token_ids: Initial token IDs to subscribe to.
            url: WebSocket endpoint URL.
            on_resolved: Optional async callback(condition_id) when market resolves.
        """
        self._url = url
        self._token_ids: set[str] = set(token_ids or [])
        self._state: dict[str, MarketState] = {}
        self._ws: ClientConnection | None = None
        self._running = False
        self._connected = False
        self._on_resolved = on_resolved

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def get_state(self, token_id: str) -> MarketState | None:
        """Get cached market state for a token. Returns None if no data yet."""
        return self._state.get(token_id)

    def get_price(self, token_id: str) -> float:
        """Get best available price for a token. Returns 0.0 if unknown/stale."""
        state = self._state.get(token_id)
        if state is None or state.is_stale:
            return 0.0
        return state.price

    def get_best_bid(self, token_id: str) -> float | None:
        """Get best bid price. Returns None if unknown/stale."""
        state = self._state.get(token_id)
        if state is None or state.is_stale:
            return None
        return state.best_bid

    def get_best_ask(self, token_id: str) -> float | None:
        """Get best ask price. Returns None if unknown/stale."""
        state = self._state.get(token_id)
        if state is None or state.is_stale:
            return None
        return state.best_ask

    @property
    def is_connected(self) -> bool:
        return self._connected

    @property
    def subscribed_tokens(self) -> set[str]:
        return set(self._token_ids)

    async def subscribe(self, token_ids: list[str]) -> None:
        """Subscribe to additional token IDs (can be called while running)."""
        new_ids = set(token_ids) - self._token_ids
        if not new_ids:
            return
        self._token_ids.update(new_ids)
        if self._ws and self._connected:
            msg = {"assets_ids": list(new_ids), "operation": "subscribe"}
            await self._ws.send(json.dumps(msg))
            logger.debug("ws_subscribed", new_tokens=len(new_ids))

    async def unsubscribe(self, token_ids: list[str]) -> None:
        """Unsubscribe from token IDs."""
        remove_ids = set(token_ids) & self._token_ids
        if not remove_ids:
            return
        self._token_ids -= remove_ids
        for tid in remove_ids:
            self._state.pop(tid, None)
        if self._ws and self._connected:
            msg = {"assets_ids": list(remove_ids), "operation": "unsubscribe"}
            await self._ws.send(json.dumps(msg))
            logger.debug("ws_unsubscribed", removed_tokens=len(remove_ids))

    async def run(self) -> None:
        """Main loop: connect, listen, reconnect on failure."""
        self._running = True
        reconnect_delay = RECONNECT_BASE_DELAY

        while self._running:
            try:
                await self._connect_and_listen()
                reconnect_delay = RECONNECT_BASE_DELAY  # reset on clean disconnect
            except Exception as e:
                self._connected = False
                if not self._running:
                    break
                logger.warning(
                    "ws_connection_error",
                    error=str(e),
                    reconnect_in=round(reconnect_delay, 1),
                )
                await asyncio.sleep(reconnect_delay)
                reconnect_delay = min(reconnect_delay * 2, RECONNECT_MAX_DELAY)

        self._connected = False
        logger.info("ws_feed_stopped")

    async def close(self) -> None:
        """Gracefully shut down the feed."""
        self._running = False
        if self._ws:
            await self._ws.close()
            self._ws = None
        self._connected = False

    # ------------------------------------------------------------------
    # Connection & message handling
    # ------------------------------------------------------------------

    async def _connect_and_listen(self) -> None:
        """Single connection lifecycle: connect → subscribe → listen."""
        async with websockets.connect(self._url, ping_interval=PING_INTERVAL) as ws:
            self._ws = ws
            self._connected = True

            # Subscribe to all current token IDs
            if self._token_ids:
                sub_msg = {
                    "assets_ids": list(self._token_ids),
                    "type": "market",
                }
                await ws.send(json.dumps(sub_msg))
                logger.info("ws_connected", tokens=len(self._token_ids))

            # Listen for messages
            async for raw in ws:
                if not self._running:
                    break
                try:
                    msg = json.loads(raw) if isinstance(raw, str) else json.loads(raw.decode())
                    self._handle_message(msg)
                except json.JSONDecodeError:
                    logger.debug("ws_invalid_json", data=str(raw)[:100])
                except Exception as e:
                    logger.debug("ws_message_error", error=str(e))

    def _handle_message(self, msg: dict | list) -> None:
        """Route incoming message to appropriate handler."""
        # Some messages come as arrays
        if isinstance(msg, list):
            for item in msg:
                if isinstance(item, dict):
                    self._handle_message(item)
            return

        event_type = msg.get("event_type", "")

        if event_type == "price_change":
            self._handle_price_change(msg)
        elif event_type == "best_bid_ask":
            self._handle_best_bid_ask(msg)
        elif event_type == "book":
            self._handle_book(msg)
        elif event_type == "last_trade_price":
            self._handle_last_trade(msg)
        elif event_type == "market_resolved":
            self._handle_market_resolved(msg)
        elif event_type == "tick_size_change":
            pass  # not needed for price tracking
        elif event_type == "new_market":
            pass  # not needed for existing markets

    def _handle_price_change(self, msg: dict) -> None:
        """Handle price_change event — order placed/cancelled."""
        changes = msg.get("price_changes", [])
        for change in changes:
            token_id = change.get("asset_id", "")
            if not token_id or token_id not in self._token_ids:
                continue

            best_bid = _safe_float(change.get("best_bid"))
            best_ask = _safe_float(change.get("best_ask"))

            old = self._state.get(token_id)
            self._state[token_id] = MarketState(
                token_id=token_id,
                best_bid=best_bid if best_bid is not None else (old.best_bid if old else None),
                best_ask=best_ask if best_ask is not None else (old.best_ask if old else None),
                last_trade_price=old.last_trade_price if old else None,
                last_trade_size=old.last_trade_size if old else None,
            )

    def _handle_best_bid_ask(self, msg: dict) -> None:
        """Handle best_bid_ask event — direct bid/ask update."""
        token_id = msg.get("asset_id", "")
        if not token_id or token_id not in self._token_ids:
            return

        best_bid = _safe_float(msg.get("best_bid"))
        best_ask = _safe_float(msg.get("best_ask"))

        old = self._state.get(token_id)
        self._state[token_id] = MarketState(
            token_id=token_id,
            best_bid=best_bid if best_bid is not None else (old.best_bid if old else None),
            best_ask=best_ask if best_ask is not None else (old.best_ask if old else None),
            last_trade_price=old.last_trade_price if old else None,
            last_trade_size=old.last_trade_size if old else None,
        )

    def _handle_book(self, msg: dict) -> None:
        """Handle book event — full L2 order book snapshot."""
        token_id = msg.get("asset_id", "")
        if not token_id or token_id not in self._token_ids:
            return

        buys = msg.get("buys", [])
        sells = msg.get("sells", [])

        best_bid = None
        if buys:
            prices = [_safe_float(b.get("price")) for b in buys]
            valid = [p for p in prices if p is not None]
            best_bid = max(valid) if valid else None

        best_ask = None
        if sells:
            prices = [_safe_float(s.get("price")) for s in sells]
            valid = [p for p in prices if p is not None]
            best_ask = min(valid) if valid else None

        old = self._state.get(token_id)
        self._state[token_id] = MarketState(
            token_id=token_id,
            best_bid=best_bid,
            best_ask=best_ask,
            last_trade_price=old.last_trade_price if old else None,
            last_trade_size=old.last_trade_size if old else None,
        )

    def _handle_last_trade(self, msg: dict) -> None:
        """Handle last_trade_price event — a trade executed."""
        token_id = msg.get("asset_id", "")
        if not token_id or token_id not in self._token_ids:
            return

        price = _safe_float(msg.get("price"))
        size = _safe_float(msg.get("size"))

        old = self._state.get(token_id)
        self._state[token_id] = MarketState(
            token_id=token_id,
            best_bid=old.best_bid if old else None,
            best_ask=old.best_ask if old else None,
            last_trade_price=price,
            last_trade_size=size,
        )

    def _handle_market_resolved(self, msg: dict) -> None:
        """Handle market_resolved event — market has been resolved."""
        condition_id = msg.get("market", "")
        if condition_id and self._on_resolved:
            try:
                loop = asyncio.get_running_loop()
                loop.call_soon(
                    lambda: loop.create_task(self._on_resolved(condition_id))
                )
            except RuntimeError:
                pass  # no running loop (e.g. in unit tests)
        logger.info(
            "ws_market_resolved",
            condition_id=condition_id,
            winning_outcome=msg.get("winning_outcome"),
        )


def _safe_float(val: Any) -> float | None:
    """Convert a value to float, returning None on failure."""
    if val is None:
        return None
    try:
        return float(val)
    except (ValueError, TypeError):
        return None


# ------------------------------------------------------------------
# Message builders (for testing / external use)
# ------------------------------------------------------------------

def build_subscribe_message(token_ids: list[str]) -> dict:
    """Build initial subscription message."""
    return {"assets_ids": token_ids, "type": "market"}


def build_operation_message(token_ids: list[str], operation: str) -> dict:
    """Build subscribe/unsubscribe operation message."""
    return {"assets_ids": token_ids, "operation": operation}
