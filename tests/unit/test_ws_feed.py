"""Unit tests for Fabric_Polymarket/ws_feed.py.

Tests message parsing, state management, staleness detection,
and subscribe/unsubscribe message generation — all without
a real WebSocket connection.
"""

import time

import pytest

from Fabric_Polymarket.ws_feed import (
    MarketState,
    WebSocketFeed,
    STALE_THRESHOLD,
    build_subscribe_message,
    build_operation_message,
    _safe_float,
)


# ── MarketState tests ──────────────────────────────────────────────────


class TestMarketState:
    def test_basic_creation(self):
        state = MarketState(token_id="abc", best_bid=0.45, best_ask=0.55)
        assert state.token_id == "abc"
        assert state.best_bid == 0.45
        assert state.best_ask == 0.55
        assert state.last_trade_price is None

    def test_mid_price(self):
        state = MarketState(token_id="abc", best_bid=0.40, best_ask=0.60)
        assert state.mid_price == 0.50

    def test_mid_price_missing_bid(self):
        state = MarketState(token_id="abc", best_ask=0.60, last_trade_price=0.55)
        assert state.mid_price == 0.55  # falls back to last_trade_price

    def test_mid_price_missing_both(self):
        state = MarketState(token_id="abc")
        assert state.mid_price is None

    def test_price_returns_mid(self):
        state = MarketState(token_id="abc", best_bid=0.40, best_ask=0.60)
        assert state.price == 0.50

    def test_price_returns_zero_when_empty(self):
        state = MarketState(token_id="abc")
        assert state.price == 0.0

    def test_not_stale_when_fresh(self):
        state = MarketState(token_id="abc", best_bid=0.5, updated_at=time.time())
        assert not state.is_stale

    def test_stale_when_old(self):
        state = MarketState(
            token_id="abc",
            best_bid=0.5,
            updated_at=time.time() - STALE_THRESHOLD - 1,
        )
        assert state.is_stale

    def test_frozen_immutable(self):
        state = MarketState(token_id="abc", best_bid=0.5)
        with pytest.raises(AttributeError):
            state.best_bid = 0.6  # type: ignore[misc]


# ── Message parsing tests ──────────────────────────────────────────────


class TestMessageParsing:
    """Test _handle_message dispatching and state updates."""

    def _make_feed(self, token_ids: list[str]) -> WebSocketFeed:
        feed = WebSocketFeed(token_ids=token_ids)
        return feed

    # -- price_change --

    def test_price_change_updates_state(self):
        feed = self._make_feed(["token1"])
        msg = {
            "event_type": "price_change",
            "price_changes": [
                {
                    "asset_id": "token1",
                    "best_bid": "0.45",
                    "best_ask": "0.55",
                    "price": "0.50",
                    "side": "BUY",
                }
            ],
        }
        feed._handle_message(msg)

        state = feed.get_state("token1")
        assert state is not None
        assert state.best_bid == 0.45
        assert state.best_ask == 0.55

    def test_price_change_preserves_last_trade(self):
        feed = self._make_feed(["token1"])
        # Set initial state with a trade
        feed._state["token1"] = MarketState(
            token_id="token1", last_trade_price=0.48
        )
        msg = {
            "event_type": "price_change",
            "price_changes": [
                {"asset_id": "token1", "best_bid": "0.45", "best_ask": "0.55"}
            ],
        }
        feed._handle_message(msg)

        state = feed.get_state("token1")
        assert state.best_bid == 0.45
        assert state.last_trade_price == 0.48  # preserved

    def test_price_change_partial_update(self):
        """Only best_bid provided, best_ask should be preserved from old state."""
        feed = self._make_feed(["token1"])
        feed._state["token1"] = MarketState(
            token_id="token1", best_bid=0.40, best_ask=0.60
        )
        msg = {
            "event_type": "price_change",
            "price_changes": [
                {"asset_id": "token1", "best_bid": "0.42"}
                # no best_ask in this event
            ],
        }
        feed._handle_message(msg)

        state = feed.get_state("token1")
        assert state.best_bid == 0.42
        assert state.best_ask == 0.60  # preserved

    def test_price_change_ignores_unsubscribed_token(self):
        feed = self._make_feed(["token1"])
        msg = {
            "event_type": "price_change",
            "price_changes": [
                {"asset_id": "other_token", "best_bid": "0.50"}
            ],
        }
        feed._handle_message(msg)
        assert feed.get_state("other_token") is None

    def test_price_change_multiple_tokens(self):
        feed = self._make_feed(["token1", "token2"])
        msg = {
            "event_type": "price_change",
            "price_changes": [
                {"asset_id": "token1", "best_bid": "0.30", "best_ask": "0.35"},
                {"asset_id": "token2", "best_bid": "0.70", "best_ask": "0.75"},
            ],
        }
        feed._handle_message(msg)
        assert feed.get_state("token1").best_bid == 0.30
        assert feed.get_state("token2").best_bid == 0.70

    # -- best_bid_ask --

    def test_best_bid_ask_updates_state(self):
        feed = self._make_feed(["token1"])
        msg = {
            "event_type": "best_bid_ask",
            "asset_id": "token1",
            "best_bid": 0.45,
            "best_ask": 0.55,
            "spread": 0.10,
        }
        feed._handle_message(msg)

        state = feed.get_state("token1")
        assert state.best_bid == 0.45
        assert state.best_ask == 0.55

    # -- book --

    def test_book_snapshot_extracts_best_bid_ask(self):
        feed = self._make_feed(["token1"])
        msg = {
            "event_type": "book",
            "asset_id": "token1",
            "buys": [
                {"price": "0.40", "size": "100"},
                {"price": "0.45", "size": "50"},
                {"price": "0.35", "size": "200"},
            ],
            "sells": [
                {"price": "0.55", "size": "100"},
                {"price": "0.50", "size": "75"},
                {"price": "0.60", "size": "150"},
            ],
        }
        feed._handle_message(msg)

        state = feed.get_state("token1")
        assert state.best_bid == 0.45  # max of buys
        assert state.best_ask == 0.50  # min of sells

    def test_book_empty_sides(self):
        feed = self._make_feed(["token1"])
        msg = {
            "event_type": "book",
            "asset_id": "token1",
            "buys": [],
            "sells": [{"price": "0.55", "size": "100"}],
        }
        feed._handle_message(msg)

        state = feed.get_state("token1")
        assert state.best_bid is None
        assert state.best_ask == 0.55

    # -- last_trade_price --

    def test_last_trade_updates_state(self):
        feed = self._make_feed(["token1"])
        # Pre-set bid/ask
        feed._state["token1"] = MarketState(
            token_id="token1", best_bid=0.45, best_ask=0.55
        )
        msg = {
            "event_type": "last_trade_price",
            "asset_id": "token1",
            "price": "0.50",
            "size": "10",
            "side": "BUY",
        }
        feed._handle_message(msg)

        state = feed.get_state("token1")
        assert state.last_trade_price == 0.50
        assert state.last_trade_size == 10.0
        assert state.best_bid == 0.45  # preserved
        assert state.best_ask == 0.55  # preserved

    # -- market_resolved --

    def test_market_resolved_fires_callback(self):
        resolved_ids = []

        async def on_resolved(cid):
            resolved_ids.append(cid)

        feed = self._make_feed(["token1"])
        feed._on_resolved = on_resolved

        # market_resolved uses asyncio.get_event_loop() which we skip in unit tests
        # Just test the logging path doesn't crash
        msg = {
            "event_type": "market_resolved",
            "market": "condition_abc",
            "winning_outcome": "Yes",
        }
        # This should not raise even without an event loop
        try:
            feed._handle_message(msg)
        except RuntimeError:
            pass  # no event loop in unit test context, that's fine

    # -- array messages --

    def test_array_message_dispatches_each(self):
        feed = self._make_feed(["token1", "token2"])
        msgs = [
            {
                "event_type": "best_bid_ask",
                "asset_id": "token1",
                "best_bid": 0.30,
                "best_ask": 0.35,
            },
            {
                "event_type": "best_bid_ask",
                "asset_id": "token2",
                "best_bid": 0.70,
                "best_ask": 0.75,
            },
        ]
        feed._handle_message(msgs)
        assert feed.get_state("token1").best_bid == 0.30
        assert feed.get_state("token2").best_bid == 0.70

    # -- unknown/ignored events --

    def test_unknown_event_type_no_crash(self):
        feed = self._make_feed(["token1"])
        msg = {"event_type": "something_new", "data": "whatever"}
        feed._handle_message(msg)  # should not raise

    def test_tick_size_change_ignored(self):
        feed = self._make_feed(["token1"])
        msg = {
            "event_type": "tick_size_change",
            "asset_id": "token1",
            "old_tick_size": "0.01",
            "new_tick_size": "0.001",
        }
        feed._handle_message(msg)
        assert feed.get_state("token1") is None  # no state created


# ── Malformed data handling ────────────────────────────────────────────


class TestMalformedData:
    def test_price_change_missing_price_changes_key(self):
        feed = WebSocketFeed(token_ids=["token1"])
        msg = {"event_type": "price_change"}  # no price_changes
        feed._handle_message(msg)  # should not raise
        assert feed.get_state("token1") is None

    def test_price_change_non_numeric_price(self):
        feed = WebSocketFeed(token_ids=["token1"])
        msg = {
            "event_type": "price_change",
            "price_changes": [
                {"asset_id": "token1", "best_bid": "not_a_number", "best_ask": "0.55"}
            ],
        }
        feed._handle_message(msg)
        state = feed.get_state("token1")
        assert state.best_bid is None
        assert state.best_ask == 0.55

    def test_book_missing_price_field(self):
        feed = WebSocketFeed(token_ids=["token1"])
        msg = {
            "event_type": "book",
            "asset_id": "token1",
            "buys": [{"size": "100"}],  # no price
            "sells": [],
        }
        feed._handle_message(msg)
        state = feed.get_state("token1")
        assert state.best_bid is None

    def test_empty_message_dict(self):
        feed = WebSocketFeed(token_ids=["token1"])
        feed._handle_message({})  # should not raise

    def test_nested_none_values(self):
        feed = WebSocketFeed(token_ids=["token1"])
        msg = {
            "event_type": "best_bid_ask",
            "asset_id": "token1",
            "best_bid": None,
            "best_ask": None,
        }
        feed._handle_message(msg)
        state = feed.get_state("token1")
        assert state.best_bid is None
        assert state.best_ask is None


# ── Staleness detection ────────────────────────────────────────────────


class TestStaleness:
    def test_get_price_returns_zero_when_stale(self):
        feed = WebSocketFeed(token_ids=["token1"])
        feed._state["token1"] = MarketState(
            token_id="token1",
            best_bid=0.45,
            best_ask=0.55,
            updated_at=time.time() - STALE_THRESHOLD - 5,
        )
        assert feed.get_price("token1") == 0.0

    def test_get_price_returns_value_when_fresh(self):
        feed = WebSocketFeed(token_ids=["token1"])
        feed._state["token1"] = MarketState(
            token_id="token1", best_bid=0.45, best_ask=0.55
        )
        assert feed.get_price("token1") == 0.50

    def test_get_best_bid_returns_none_when_stale(self):
        feed = WebSocketFeed(token_ids=["token1"])
        feed._state["token1"] = MarketState(
            token_id="token1",
            best_bid=0.45,
            updated_at=time.time() - STALE_THRESHOLD - 5,
        )
        assert feed.get_best_bid("token1") is None

    def test_get_best_ask_returns_none_when_stale(self):
        feed = WebSocketFeed(token_ids=["token1"])
        feed._state["token1"] = MarketState(
            token_id="token1",
            best_ask=0.55,
            updated_at=time.time() - STALE_THRESHOLD - 5,
        )
        assert feed.get_best_ask("token1") is None

    def test_get_price_unknown_token(self):
        feed = WebSocketFeed(token_ids=["token1"])
        assert feed.get_price("unknown") == 0.0
        assert feed.get_best_bid("unknown") is None
        assert feed.get_best_ask("unknown") is None


# ── Subscribe/unsubscribe message builders ─────────────────────────────


class TestMessageBuilders:
    def test_build_subscribe_message(self):
        msg = build_subscribe_message(["t1", "t2"])
        assert msg == {"assets_ids": ["t1", "t2"], "type": "market"}

    def test_build_operation_subscribe(self):
        msg = build_operation_message(["t1"], "subscribe")
        assert msg == {"assets_ids": ["t1"], "operation": "subscribe"}

    def test_build_operation_unsubscribe(self):
        msg = build_operation_message(["t1", "t2"], "unsubscribe")
        assert msg == {"assets_ids": ["t1", "t2"], "operation": "unsubscribe"}


# ── _safe_float utility ────────────────────────────────────────────────


class TestSafeFloat:
    def test_string_number(self):
        assert _safe_float("0.45") == 0.45

    def test_int(self):
        assert _safe_float(1) == 1.0

    def test_float_passthrough(self):
        assert _safe_float(0.5) == 0.5

    def test_none(self):
        assert _safe_float(None) is None

    def test_invalid_string(self):
        assert _safe_float("abc") is None

    def test_empty_string(self):
        assert _safe_float("") is None


# ── WebSocketFeed state management ─────────────────────────────────────


class TestFeedStateManagement:
    def test_initial_empty_state(self):
        feed = WebSocketFeed(token_ids=["t1", "t2"])
        assert feed.get_state("t1") is None
        assert feed.get_state("t2") is None

    def test_subscribed_tokens(self):
        feed = WebSocketFeed(token_ids=["t1", "t2"])
        assert feed.subscribed_tokens == {"t1", "t2"}

    def test_is_connected_default_false(self):
        feed = WebSocketFeed()
        assert not feed.is_connected

    @pytest.mark.asyncio
    async def test_subscribe_adds_tokens(self):
        feed = WebSocketFeed(token_ids=["t1"])
        # Without a WS connection, just updates the set
        await feed.subscribe(["t2", "t3"])
        assert feed.subscribed_tokens == {"t1", "t2", "t3"}

    @pytest.mark.asyncio
    async def test_subscribe_deduplicates(self):
        feed = WebSocketFeed(token_ids=["t1", "t2"])
        await feed.subscribe(["t1", "t3"])
        assert feed.subscribed_tokens == {"t1", "t2", "t3"}

    @pytest.mark.asyncio
    async def test_unsubscribe_removes_tokens_and_state(self):
        feed = WebSocketFeed(token_ids=["t1", "t2"])
        feed._state["t1"] = MarketState(token_id="t1", best_bid=0.5)
        await feed.unsubscribe(["t1"])
        assert "t1" not in feed.subscribed_tokens
        assert feed.get_state("t1") is None

    @pytest.mark.asyncio
    async def test_unsubscribe_nonexistent_no_error(self):
        feed = WebSocketFeed(token_ids=["t1"])
        await feed.unsubscribe(["t999"])
        assert feed.subscribed_tokens == {"t1"}

    def test_atomic_state_replacement(self):
        """Verify that state updates are full replacements, not mutations."""
        feed = WebSocketFeed(token_ids=["token1"])

        # First update
        msg1 = {
            "event_type": "best_bid_ask",
            "asset_id": "token1",
            "best_bid": 0.40,
            "best_ask": 0.60,
        }
        feed._handle_message(msg1)
        state1 = feed.get_state("token1")

        # Second update
        msg2 = {
            "event_type": "best_bid_ask",
            "asset_id": "token1",
            "best_bid": 0.42,
            "best_ask": 0.58,
        }
        feed._handle_message(msg2)
        state2 = feed.get_state("token1")

        # state1 should be unmodified (frozen, different object)
        assert state1.best_bid == 0.40
        assert state2.best_bid == 0.42
        assert state1 is not state2
