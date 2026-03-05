"""
NBAMomentumRunner — main async trading loop.

Wires together:
  - NBADiscovery        → finds today's moneyline markets
  - WebSocketFeed       → real-time prices via WSS (primary)
  - MomentumStrategy    → generates entry/exit signals (pct scale)
  - PolymarketClient    → places real orders (decimal scale)
  - DryRunAdapter       → simulates orders for paper trading

Price scale contract (see plan for full details):
  INBOUND :  CLOB decimal [0-1]  →  * 100  →  strategy pct [0-100]
  OUTBOUND:  strategy pct [0-100] →  / 100  →  CLOB decimal [0-1]
Conversion happens ONLY in this file.
"""

import asyncio
import math
import signal
import yaml
from datetime import datetime
from pathlib import Path
from typing import Any

from src.common.config import load_env_settings
from src.common.logging import setup_logging, get_logger
from src.polymarket_client import PolymarketClient
from src.polymarket_client.types import OrderSide, OrderBook, Order, OrderStatus
from src.main_loop.dry_run import DryRunAdapter

from .nba_discovery import NBADiscovery, NBAMarket
from .nba_game_state import GameState, fetch_game_states, match_polymarket_to_espn
from .ws_feed import WebSocketFeed
from .momentum_strategy import (
    MomentumStrategy,
    Signal,
    PositionState,
)

logger = get_logger(__name__)

# Polymarket order minimums
MIN_ORDER_SHARES = 5.0
MIN_ORDER_VALUE = 1.0  # USD


# ── Config loader ────────────────────────────────────────────────────────

def load_momentum_config(config_path: str | Path = None) -> dict[str, Any]:
    """Load the Fabric_Polymarket/config.yaml."""
    if config_path is None:
        config_path = Path(__file__).parent / "config.yaml"
    path = Path(config_path)
    if not path.exists():
        raise FileNotFoundError(f"Config not found: {path}")
    with open(path) as f:
        return yaml.safe_load(f)


# ── Runner ───────────────────────────────────────────────────────────────

class NBAMomentumRunner:
    """
    Async trading loop for the NBA momentum strategy.

    Lifecycle:
        runner = NBAMomentumRunner(config, dry_run=True)
        await runner.start()   # blocks until stopped
    """

    def __init__(self, config: dict[str, Any], dry_run: bool = True) -> None:
        self.config = config
        self.dry_run = dry_run
        self._running = False
        self._tick_count = 0

        # Components (initialised in start())
        self.client: PolymarketClient | DryRunAdapter | None = None
        self.discovery: NBADiscovery | None = None
        self.strategy: MomentumStrategy | None = None
        self.ws_feed: WebSocketFeed | None = None
        self._ws_task: asyncio.Task | None = None

        # Tracked games
        self.games: list[NBAMarket] = []
        self._last_market_refresh: datetime | None = None
        self._invalid_book_counts: dict[str, int] = {}  # token_id -> count

        # Balance
        self._usdc_balance: float = 0.0
        self._last_balance_refresh: datetime | None = None

        # Exit failure tracking: key -> consecutive failure count
        self._exit_fail_counts: dict[str, int] = {}
        self.MAX_EXIT_RETRIES = 3  # abandon ghost position after this many

        # ESPN game state (for Q3 detection)
        self._game_states: list[GameState] = []
        self._last_game_state_refresh: datetime | None = None

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Initialise everything and enter the main loop."""
        cfg = self.config
        mode = "DRY_RUN" if self.dry_run else "LIVE"
        logger.info("nba_momentum_starting", mode=mode)

        # ── Client ───────────────────────────────────────────────
        if self.dry_run:
            dry_cfg = cfg.get("dry_run", {})
            self.client = DryRunAdapter(
                initial_balance=dry_cfg.get("initial_balance", 1000.0),
                fill_rate=0.85,  # momentum orders hit the ask, high fill rate
            )
            self._usdc_balance = dry_cfg.get("initial_balance", 1000.0)
        else:
            env = load_env_settings()
            net = cfg.get("network", {})
            self.client = PolymarketClient(
                host=net.get("clob_host", "https://clob.polymarket.com"),
                chain_id=net.get("chain_id", 137),
                private_key=env.private_key,
                funder=env.funder_address if env.funder_address else None,
                signature_type=env.signature_type,
            )
            self._usdc_balance = await self.client.get_usdc_balance()
            min_bal = cfg.get("risk", {}).get("min_balance", 5.0)
            if self._usdc_balance < min_bal:
                raise RuntimeError(
                    f"Insufficient USDC balance: ${self._usdc_balance:.2f} "
                    f"(need ${min_bal})"
                )
            logger.info("usdc_balance", balance=round(self._usdc_balance, 2))

            # Sync CLOB allowances
            await self._sync_clob_allowances()

        # ── Discovery ────────────────────────────────────────────
        self.discovery = NBADiscovery()

        # ── Strategy (restore persisted state) ───────────────────
        mom_cfg = cfg.get("momentum", {})
        q3_cfg = cfg.get("q3_leader", {})
        db_path = cfg.get("database", {}).get("path", "nba_momentum.db")

        if q3_cfg.get("enabled", False):
            self.strategy = MomentumStrategy.load_state(
                db_path,
                entry_threshold_pct=q3_cfg.get("entry_threshold", 15.0),
                exit_buffer_pct=q3_cfg.get("exit_buffer", 2.0),
                prob_min_pct=q3_cfg.get("prob_min", 15.0),
                prob_max_pct=q3_cfg.get("prob_max", 90.0),
                position_size_usd=q3_cfg.get("position_size", 100.0),
                lookback_ticks=q3_cfg.get("lookback_ticks", 12),
                q3_leader_mode=True,
                leader_threshold_pct=q3_cfg.get("leader_threshold", 60.0),
                hold_seconds=q3_cfg.get("hold_seconds", 600.0),
            )
        else:
            self.strategy = MomentumStrategy.load_state(
                db_path,
                entry_threshold_pct=mom_cfg.get("entry_threshold", 4.0),
                exit_buffer_pct=mom_cfg.get("exit_buffer", 2.0),
                prob_min_pct=mom_cfg.get("prob_min", 15.0),
                prob_max_pct=mom_cfg.get("prob_max", 100.0),
                position_size_usd=mom_cfg.get("position_size", 10.0),
                lookback_ticks=mom_cfg.get("lookback_ticks", 5),
            )

        # ── Validate restored positions (live mode) ─────────────
        if not self.dry_run and self.strategy.open_position_count() > 0:
            await self._validate_restored_positions()

        # ── Discover markets ─────────────────────────────────────
        await self._refresh_markets()

        # ── WebSocket feed (real-time prices) ──────────────────
        if not self.dry_run:
            all_token_ids = []
            for game in self.games:
                all_token_ids.extend(game.token_ids)
            self.ws_feed = WebSocketFeed(
                token_ids=all_token_ids,
                on_resolved=self._on_market_resolved,
            )
            self._ws_task = asyncio.create_task(self.ws_feed.run())
            # Give WS a moment to connect and receive initial book snapshots
            await asyncio.sleep(2)
            logger.info(
                "ws_feed_started",
                tokens=len(all_token_ids),
                connected=self.ws_feed.is_connected,
            )

        # ── Signal handling ──────────────────────────────────────
        loop = asyncio.get_event_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, lambda: asyncio.create_task(self.stop()))

        self._running = True
        logger.info(
            "BOT_STARTED",
            mode=mode,
            balance=f"${self._usdc_balance:.2f}",
            games=len(self.games),
            restored_positions=self.strategy.open_position_count(),
        )

        await self._run_loop()

    async def _on_market_resolved(self, condition_id: str) -> None:
        """Callback from WSS feed when a market resolves."""
        for game in self.games:
            if game.condition_id == condition_id:
                logger.info("market_resolved_via_ws", game=game.title)
                game.active = False
                self.strategy.mark_resolved(game.game_id)
                return

    async def stop(self) -> None:
        logger.info("nba_momentum_stopping")
        self._running = False

        # Stop WebSocket feed
        if self.ws_feed:
            await self.ws_feed.close()
        if self._ws_task:
            self._ws_task.cancel()

        # Cancel open orders
        if self.client:
            if isinstance(self.client, DryRunAdapter):
                await self.client.cancel_all_orders()
            elif isinstance(self.client, PolymarketClient):
                await self.client.cancel_all_orders()

        # Persist final state
        if self.strategy:
            db_path = self.config.get("database", {}).get("path", "nba_momentum.db")
            self.strategy.save_state(db_path)
            logger.info("state_saved")

        # Close aiohttp session
        if self.discovery:
            await self.discovery.close()

        logger.info(
            "nba_momentum_stopped",
            total_ticks=self._tick_count,
        )

    # ------------------------------------------------------------------
    # Startup validation
    # ------------------------------------------------------------------

    async def _validate_restored_positions(self) -> None:
        """
        Verify restored positions still exist on-chain.

        For each restored position, try a CTF allowance sync. If the CLOB
        returns an error for the token, the position is a ghost (market
        resolved or tokens already sold). Abandon it immediately rather
        than entering the infinite sell-retry loop.
        """
        keys_to_abandon: list[str] = []

        for key, pos in list(self.strategy.positions.items()):
            if pos.state not in (PositionState.OPEN, PositionState.PENDING_EXIT):
                continue

            try:
                # Quick check: try to sync CTF allowance for this token
                await self._sync_ctf_allowance(pos.token_id)

                # Also verify via open orders / market status
                if isinstance(self.client, PolymarketClient):
                    # Try to get the order book — if it fails, market is likely resolved
                    book = await self.client.get_order_book(pos.token_id)
                    if book is None or (book.best_bid_price is None and book.best_ask_price is None):
                        logger.warning(
                            "restored_position_no_book",
                            key=key,
                            token_id=pos.token_id[:20] + "...",
                        )
                        keys_to_abandon.append(key)
                        continue

                logger.info(
                    "restored_position_valid",
                    key=key,
                    team=pos.team,
                    shares=round(pos.shares, 2),
                )
            except Exception as e:
                logger.warning(
                    "restored_position_invalid",
                    key=key,
                    error=str(e),
                )
                keys_to_abandon.append(key)

        for key in keys_to_abandon:
            logger.warning(
                "abandoning_stale_position",
                key=key,
                reason="position not valid on startup",
            )
            self.strategy.force_abandon(key)

        if keys_to_abandon:
            db_path = self.config.get("database", {}).get("path", "nba_momentum.db")
            self.strategy.save_state(db_path)

    # ------------------------------------------------------------------
    # Main loop
    # ------------------------------------------------------------------

    async def _run_loop(self) -> None:
        poll_interval = self.config.get("polling", {}).get("interval_seconds", 5)

        while self._running:
            tick_start = datetime.utcnow()
            try:
                # Refresh markets periodically
                if self._should_refresh_markets():
                    await self._refresh_markets()

                # Refresh ESPN game states periodically (for Q3 detection)
                if self._should_refresh_game_states():
                    await self._refresh_game_states()

                # Refresh balance periodically
                await self._refresh_balance()

                # Core tick: poll prices, generate signals, execute
                await self._tick()

                self._tick_count += 1

                # Persist state every tick (cheap SQLite writes)
                db_path = self.config.get("database", {}).get("path", "nba_momentum.db")
                self.strategy.save_state(db_path)

                # Periodic status log
                if self._tick_count % 12 == 0:  # every ~60s at 5s interval
                    self._log_status()

            except Exception as e:
                logger.error("tick_error", error=str(e))

            elapsed = (datetime.utcnow() - tick_start).total_seconds()
            await asyncio.sleep(max(0, poll_interval - elapsed))

    # ------------------------------------------------------------------
    # Tick
    # ------------------------------------------------------------------

    async def _tick(self) -> None:
        """Single tick: poll prices → signals → execute."""
        if not self.games:
            return

        risk_cfg = self.config.get("risk", {})
        max_positions = risk_cfg.get("max_positions", 5)

        for game in self.games:
            if not game.active:
                continue

            for idx, team in enumerate(game.outcomes):
                token_id = game.token_ids[idx] if idx < len(game.token_ids) else None
                if not token_id:
                    continue

                key = f"{game.game_id}|{team}"

                # ── Fetch price (decimal 0-1) ────────────────────
                # Primary: WebSocket feed (near real-time)
                # Fallback: REST polling via discovery
                #
                # IMPORTANT: When WS is connected but returns 0 for a
                # specific token, that means data is stale (no updates
                # in 30s).  This is strong evidence the market resolved.
                # Do NOT fall back to REST in this case — the REST API
                # returns cached prices for resolved markets indefinitely,
                # which prevents resolution detection and keeps the bot
                # stuck on dead markets.
                ws_stale = False
                if self.ws_feed and self.ws_feed.is_connected:
                    price_decimal = self.ws_feed.get_price(token_id)
                    if price_decimal <= 0:
                        ws_stale = True
                else:
                    price_decimal = 0.0

                # Only fall back to REST when WS is disconnected or has
                # never seen this token (fresh subscription).
                if price_decimal <= 0 and not ws_stale:
                    price_decimal = await self.discovery.fetch_price(token_id)

                if price_decimal <= 0:
                    self._track_empty_book(token_id, game)
                    continue
                self._invalid_book_counts[token_id] = 0

                # ── CONVERT decimal → pct ────────────────────────
                prob_pct = price_decimal * 100.0

                # ── Detect resolved markets by extreme prices ────
                # Resolved markets settle at ~0% or ~100%.  The WS
                # keeps sending data for them, so stale detection
                # doesn't help.  Prices <=1% or >=99% mean the game
                # is decided — no meaningful trading possible.
                if prob_pct <= 1.0 or prob_pct >= 99.0:
                    self._track_empty_book(token_id, game)
                    continue

                # ── Strategy signal ──────────────────────────────
                # Resolve Q3 status for this game via ESPN
                game_state = match_polymarket_to_espn(game.outcomes, self._game_states)
                is_q3 = game_state.is_q3 if game_state is not None else True  # default True = permissive

                sig = self.strategy.update(key, game.game_id, prob_pct, is_q3=is_q3)

                if sig == Signal.ENTER_LONG:
                    # Respect max positions limit
                    if self.strategy.open_position_count() >= max_positions:
                        logger.debug("max_positions_reached", key=key)
                        continue
                    await self._execute_entry(key, game, team, token_id, prob_pct)

                elif sig == Signal.EXIT:
                    await self._execute_exit(key, token_id, prob_pct)

                elif sig == Signal.FORCE_EXIT:
                    await self._execute_exit(key, token_id, prob_pct)

        # ── Check fill confirmations for pending orders ──────────
        await self._check_fills()

    # ------------------------------------------------------------------
    # Execution helpers
    # ------------------------------------------------------------------

    async def _execute_entry(
        self,
        key: str,
        game: NBAMarket,
        team: str,
        token_id: str,
        prob_pct: float,
    ) -> None:
        """Place a BUY order and mark PENDING_ENTRY."""
        # ── Get best ask from order book (decimal) ───────────────
        ask_decimal = await self._get_best_ask(token_id)
        if ask_decimal is None or ask_decimal <= 0:
            logger.warning("no_ask_for_entry", key=key)
            return

        # ── Size: USD / decimal price ────────────────────────────
        position_size_usd = self.strategy.position_size_usd
        shares = position_size_usd / ask_decimal
        shares = math.floor(shares * 100) / 100  # Always round DOWN to stay within budget

        if shares < MIN_ORDER_SHARES or shares * ask_decimal < MIN_ORDER_VALUE:
            logger.debug("order_below_minimum", key=key, shares=shares)
            return

        # ── Exposure check ───────────────────────────────────────
        risk_cfg = self.config.get("risk", {})
        max_exposure_pct = risk_cfg.get("max_exposure_pct", 0.50)
        if self._usdc_balance > 0:
            current_exposure = self._estimate_total_exposure()
            if (current_exposure + position_size_usd) / self._usdc_balance > max_exposure_pct:
                logger.info("exposure_limit_reached", key=key)
                return

        # ── Place order (decimal scale) ──────────────────────────
        try:
            order = await self.client.place_limit_order(
                token_id=token_id,
                side=OrderSide.BUY,
                price=ask_decimal,
                size=shares,
            )
            self.strategy.set_pending_entry(
                key=key,
                game_id=game.game_id,
                team=team,
                token_id=token_id,
                order_id=order.id,
                prob_pct=prob_pct,
            )
            logger.info(
                "BUY_ORDER",
                key=key,
                price=round(ask_decimal, 4),
                shares=shares,
                usd=round(shares * ask_decimal, 2),
                order_id=order.id[:16] + "...",
            )
        except Exception as e:
            logger.error("entry_order_failed", key=key, error=str(e))

    async def _execute_exit(
        self,
        key: str,
        token_id: str,
        prob_pct: float,
    ) -> None:
        """Place a SELL order and mark PENDING_EXIT."""
        pos = self.strategy.get_position(key)
        if pos is None or pos.shares <= 0:
            return

        # ── Get best bid (decimal) ───────────────────────────────
        bid_decimal = await self._get_best_bid(token_id)
        if bid_decimal is None or bid_decimal <= 0:
            logger.warning("no_bid_for_exit", key=key)
            return

        sell_size = math.floor(pos.shares * 100) / 100  # Always round DOWN to avoid exceeding balance
        if sell_size < MIN_ORDER_SHARES or sell_size * bid_decimal < MIN_ORDER_VALUE:
            logger.debug(
                "sell_below_minimum",
                key=key,
                shares=sell_size,
                value=round(sell_size * bid_decimal, 2),
            )
            return

        # ── Sync CTF allowance before SELL ─────────────────────
        # CLOB cache may have expired since the post-fill sync.
        # This is cheap (one REST call) and prevents the
        # "not enough balance / allowance" loop.
        await self._sync_ctf_allowance(token_id)

        # ── Place order (decimal scale) ──────────────────────────
        try:
            order = await self.client.place_limit_order(
                token_id=token_id,
                side=OrderSide.SELL,
                price=bid_decimal,
                size=sell_size,
            )
            self._exit_fail_counts.pop(key, None)  # reset on success
            self.strategy.set_pending_exit(key=key, order_id=order.id)
            logger.info(
                "SELL_ORDER",
                key=key,
                price=round(bid_decimal, 4),
                shares=sell_size,
                usd=round(sell_size * bid_decimal, 2),
                order_id=order.id[:16] + "...",
            )
        except Exception as e:
            logger.error("exit_order_failed", key=key, error=str(e))

            # Track consecutive exit failures — if we keep getting
            # "not enough balance / allowance", the position is a ghost
            # (tokens already sold, resolved, or never actually held).
            fail_count = self._exit_fail_counts.get(key, 0) + 1
            self._exit_fail_counts[key] = fail_count

            if fail_count >= self.MAX_EXIT_RETRIES:
                logger.warning(
                    "ghost_position_abandoned",
                    key=key,
                    consecutive_failures=fail_count,
                    reason="position likely does not exist on-chain",
                )
                self.strategy.force_abandon(key)
                self._exit_fail_counts.pop(key, None)
            else:
                self.strategy.exit_failed(key)

    # ------------------------------------------------------------------
    # Fill confirmation
    # ------------------------------------------------------------------

    async def _check_fills(self) -> None:
        """Check pending orders for fills and transition states."""
        pending = list(self.strategy.pending_positions())
        if not pending:
            return

        for key, pos in pending:
            if pos.order_id is None:
                continue

            filled = await self._is_order_filled(pos.order_id, pos.token_id)

            if filled is None:
                # Could not determine — skip this tick
                continue

            if filled:
                fill_info = await self._get_fill_info(pos.order_id, pos.token_id)

                if pos.state == PositionState.PENDING_ENTRY:
                    fill_price_decimal = fill_info.get("price", 0)
                    fill_shares = fill_info.get("size", 0)
                    # CONVERT decimal → pct
                    fill_price_pct = fill_price_decimal * 100.0
                    self.strategy.confirm_entry_fill(
                        key, fill_price_pct, fill_shares
                    )
                    # Re-sync CTF allowance so CLOB knows we can sell
                    # these newly acquired conditional tokens (ERC-1155, needs token_id)
                    await self._sync_ctf_allowance(pos.token_id)

                elif pos.state == PositionState.PENDING_EXIT:
                    fill_price_decimal = fill_info.get("price", 0)
                    exit_price_pct = fill_price_decimal * 100.0
                    self.strategy.confirm_exit_fill(key, exit_price_pct)

            else:
                # Order still open — check for timeout (30 seconds)
                if pos.entry_time:
                    try:
                        entry_dt = datetime.fromisoformat(pos.entry_time)
                        age = (datetime.utcnow() - entry_dt).total_seconds()
                    except (ValueError, TypeError):
                        age = 0

                    if age > 30:
                        logger.warning("order_timeout", key=key, age=round(age))
                        # Cancel the order and revert state
                        try:
                            if isinstance(self.client, PolymarketClient):
                                await self.client.cancel_order(pos.order_id)
                            elif isinstance(self.client, DryRunAdapter):
                                await self.client.cancel_order(pos.order_id)
                        except Exception:
                            pass

                        if pos.state == PositionState.PENDING_ENTRY:
                            self.strategy.entry_failed(key)
                        elif pos.state == PositionState.PENDING_EXIT:
                            self.strategy.exit_failed(key)

    async def _is_order_filled(self, order_id: str, token_id: str) -> bool | None:
        """
        Check if an order has been completely filled.

        Returns True (filled), False (still open), or None (unknown/error).
        """
        try:
            if isinstance(self.client, DryRunAdapter):
                # DryRunAdapter fills immediately on placement
                order = self.client.state.orders.get(order_id)
                if order is None:
                    return None
                return order.status == OrderStatus.MATCHED or order.size == 0

            elif isinstance(self.client, PolymarketClient):
                open_orders = await self.client.get_open_orders(token_id=token_id)
                # If our order is NOT in the open orders list, it was filled or cancelled
                for o in open_orders:
                    if o.id == order_id:
                        return False  # still open
                return True  # not in open list = filled

        except Exception as e:
            logger.debug("fill_check_error", order_id=order_id[:16], error=str(e))
            return None

    async def _get_fill_info(
        self, order_id: str, token_id: str
    ) -> dict[str, float]:
        """Get fill price and size for a completed order."""
        try:
            if isinstance(self.client, DryRunAdapter):
                # Search fills for this order
                for fill in self.client.state.fills:
                    if fill.order_id == order_id:
                        return {"price": fill.price, "size": fill.size}
                # Fallback: use order price/size
                order = self.client.state.orders.get(order_id)
                if order:
                    return {"price": order.price, "size": order.original_size}

            elif isinstance(self.client, PolymarketClient):
                fills = await self.client.get_fills(token_id=token_id)
                for fill in fills:
                    if fill.order_id == order_id:
                        return {"price": fill.price, "size": fill.size}
                # Fallback: use cached order info
                order = self.client._order_cache.get(order_id)
                if order:
                    return {"price": order.price, "size": order.original_size}

        except Exception as e:
            logger.debug("fill_info_error", order_id=order_id[:16], error=str(e))

        return {"price": 0.0, "size": 0.0}

    # ------------------------------------------------------------------
    # Order book helpers
    # ------------------------------------------------------------------

    async def _get_best_ask(self, token_id: str) -> float | None:
        """Fetch best ask price (decimal). WSS primary, REST fallback."""
        try:
            # Primary: WebSocket feed
            if self.ws_feed and self.ws_feed.is_connected:
                ask = self.ws_feed.get_best_ask(token_id)
                if ask is not None:
                    return ask

            # Fallback: REST order book
            if isinstance(self.client, PolymarketClient):
                book = await self.client.get_order_book(token_id)
                return book.best_ask_price

            elif isinstance(self.client, DryRunAdapter):
                price = await self.discovery.fetch_price(token_id)
                return price + 0.005 if price > 0 else None

        except Exception as e:
            logger.debug("get_best_ask_error", error=str(e))
            return None

    async def _get_best_bid(self, token_id: str) -> float | None:
        """Fetch best bid price (decimal). WSS primary, REST fallback."""
        try:
            # Primary: WebSocket feed
            if self.ws_feed and self.ws_feed.is_connected:
                bid = self.ws_feed.get_best_bid(token_id)
                if bid is not None:
                    return bid

            # Fallback: REST order book
            if isinstance(self.client, PolymarketClient):
                book = await self.client.get_order_book(token_id)
                return book.best_bid_price

            elif isinstance(self.client, DryRunAdapter):
                price = await self.discovery.fetch_price(token_id)
                return price - 0.005 if price > 0 else None

        except Exception as e:
            logger.debug("get_best_bid_error", error=str(e))
            return None

    # ------------------------------------------------------------------
    # Market discovery
    # ------------------------------------------------------------------

    async def _refresh_markets(self) -> None:
        """Discover/refresh today's NBA games."""
        try:
            new_games = await self.discovery.fetch_todays_games()

            if new_games:
                self.games = new_games
                logger.info(
                    "markets_refreshed",
                    games=len(self.games),
                    titles=[g.title for g in self.games],
                )
                # Sync WS subscriptions with new markets
                if self.ws_feed:
                    new_token_ids = []
                    for game in self.games:
                        new_token_ids.extend(game.token_ids)
                    # Unsubscribe stale, subscribe new
                    stale = self.ws_feed.subscribed_tokens - set(new_token_ids)
                    fresh = set(new_token_ids) - self.ws_feed.subscribed_tokens
                    if stale:
                        await self.ws_feed.unsubscribe(list(stale))
                    if fresh:
                        await self.ws_feed.subscribe(list(fresh))
            elif not self.games:
                logger.warning("no_nba_games_today")

            self._last_market_refresh = datetime.utcnow()

        except Exception as e:
            logger.error("market_refresh_failed", error=str(e))

    def _should_refresh_markets(self) -> bool:
        if self._last_market_refresh is None:
            return True
        refresh_minutes = self.config.get("polling", {}).get(
            "market_refresh_minutes", 30
        )
        elapsed = (datetime.utcnow() - self._last_market_refresh).total_seconds()
        return elapsed >= refresh_minutes * 60

    def _should_refresh_game_states(self) -> bool:
        if self._last_game_state_refresh is None:
            return True
        return (datetime.utcnow() - self._last_game_state_refresh).total_seconds() > 30

    async def _refresh_game_states(self) -> None:
        """Fetch current ESPN game states for Q3 detection."""
        try:
            session = await self.discovery._get_session()
            self._game_states = await fetch_game_states(session)
            self._last_game_state_refresh = datetime.utcnow()
            logger.debug("game_states_refreshed", count=len(self._game_states))
        except Exception as e:
            logger.warning("game_state_refresh_failed", error=str(e))
            # Keep stale states; is_q3 defaults True in _tick so we keep trading

    # ------------------------------------------------------------------
    # Resolved market detection
    # ------------------------------------------------------------------

    def _track_empty_book(self, token_id: str, game: NBAMarket) -> None:
        """Track consecutive empty price fetches for a token."""
        count = self._invalid_book_counts.get(token_id, 0) + 1
        self._invalid_book_counts[token_id] = count

        if count >= 3:
            logger.warning(
                "market_may_be_resolved",
                game=game.title,
                token_id=token_id[:20] + "...",
                consecutive_failures=count,
            )
            game.active = False
            self.strategy.mark_resolved(game.game_id)

    # ------------------------------------------------------------------
    # Exposure estimation
    # ------------------------------------------------------------------

    async def _refresh_balance(self) -> None:
        """Refresh USDC balance periodically (every 60s)."""
        now = datetime.utcnow()
        if (
            self._last_balance_refresh is not None
            and (now - self._last_balance_refresh).total_seconds() < 60
        ):
            return
        try:
            if isinstance(self.client, PolymarketClient):
                self._usdc_balance = await self.client.get_usdc_balance()
                self._last_balance_refresh = now
                logger.debug("balance_refreshed", balance=round(self._usdc_balance, 2))
        except Exception as e:
            logger.debug("balance_refresh_failed", error=str(e))

    def _estimate_total_exposure(self) -> float:
        """Estimate total USD deployed in open + pending positions."""
        total = 0.0
        for pos in self.strategy.positions.values():
            if pos.state in (
                PositionState.OPEN,
                PositionState.PENDING_ENTRY,
                PositionState.PENDING_EXIT,
            ):
                total += pos.shares * (pos.entry_price_pct / 100.0)
        return total

    # ------------------------------------------------------------------
    # CLOB allowance sync (live mode only)
    # ------------------------------------------------------------------

    async def _sync_clob_allowances(self) -> None:
        """Sync both USDC and CTF on-chain allowances with the CLOB API cache."""
        try:
            from py_clob_client.clob_types import AssetType, BalanceAllowanceParams

            if not isinstance(self.client, PolymarketClient):
                return

            logger.info("syncing_clob_allowances")

            # USDC (collateral) — required for BUY orders
            try:
                usdc_params = BalanceAllowanceParams(asset_type=AssetType.COLLATERAL)
                await asyncio.to_thread(
                    self.client._client.update_balance_allowance,
                    usdc_params,
                )
                logger.info("usdc_allowance_synced")
            except Exception as e:
                logger.warning("usdc_allowance_sync_failed", error=str(e))

            # CTF (conditional tokens) — synced per-token after each entry fill
            # (ERC-1155 requires a specific token_id, can't do generic sync)

            logger.info("clob_allowances_synced")

        except Exception as e:
            logger.error("allowance_sync_error", error=str(e))

    async def _sync_ctf_allowance(self, token_id: str | None = None) -> None:
        """
        Sync conditional-token (CTF) allowance with the CLOB API cache.

        Conditional tokens are ERC-1155 — each token_id is a unique asset.
        Must be called with the specific token_id after buying shares so
        the CLOB knows we hold sellable tokens.  Without this, SELL orders
        fail with 'not enough balance / allowance'.
        """
        try:
            from py_clob_client.clob_types import AssetType, BalanceAllowanceParams

            if not isinstance(self.client, PolymarketClient):
                return

            params = BalanceAllowanceParams(
                asset_type=AssetType.CONDITIONAL,
                token_id=token_id,
            )
            await asyncio.to_thread(
                self.client._client.update_balance_allowance,
                params,
            )
            logger.info(
                "ctf_allowance_synced",
                token_id=token_id[:20] + "..." if token_id else "generic",
            )
        except Exception as e:
            logger.warning(
                "ctf_allowance_sync_failed",
                token_id=token_id[:20] + "..." if token_id else "generic",
                error=str(e),
            )

    # ------------------------------------------------------------------
    # Status logging
    # ------------------------------------------------------------------

    def _log_status(self) -> None:
        """Log a periodic status summary."""
        open_count = self.strategy.open_position_count()
        exposure = self._estimate_total_exposure()

        positions_info = []
        for key, pos in self.strategy.positions.items():
            if pos.state == PositionState.OPEN:
                positions_info.append(
                    f"{pos.team}: {pos.entry_price_pct:.1f}%→HWM {pos.high_watermark_pct:.1f}%"
                )

        # Build price snapshot for active games
        price_snapshot: list[str] = []
        for game in self.games:
            if not game.active:
                continue
            for idx, team in enumerate(game.outcomes):
                token_id = game.token_ids[idx] if idx < len(game.token_ids) else None
                if not token_id:
                    continue
                key = f"{game.game_id}|{team}"
                prev = self.strategy.prev_probs.get(key)
                if self.ws_feed and self.ws_feed.is_connected:
                    price = self.ws_feed.get_price(token_id)
                    source = "ws"
                else:
                    price = 0.0
                    source = "none"
                pct = round(price * 100, 1) if price > 0 else 0
                prev_str = f"{prev:.1f}" if prev is not None else "?"
                delta = round(pct - prev, 1) if prev is not None and pct > 0 else 0
                price_snapshot.append(f"{team}={pct}%(Δ{delta:+.1f})")

        logger.info(
            "STATUS",
            tick=self._tick_count,
            games=len([g for g in self.games if g.active]),
            open_positions=open_count,
            exposure_usd=round(exposure, 2),
            balance=round(self._usdc_balance, 2),
            positions=positions_info or "none",
            prices=" | ".join(price_snapshot) if price_snapshot else "no_data",
        )

    # ------------------------------------------------------------------
    # Show open positions (for CLI status command)
    # ------------------------------------------------------------------

    def get_status_summary(self) -> dict[str, Any]:
        """Build a status dict for display."""
        positions = []
        for key, pos in self.strategy.positions.items():
            positions.append({
                "key": key,
                "team": pos.team,
                "state": pos.state.value,
                "entry_pct": round(pos.entry_price_pct, 2),
                "hwm_pct": round(pos.high_watermark_pct, 2),
                "shares": round(pos.shares, 2),
            })

        return {
            "mode": "DRY_RUN" if self.dry_run else "LIVE",
            "balance": round(self._usdc_balance, 2),
            "games_tracked": len(self.games),
            "open_positions": positions,
            "total_ticks": self._tick_count,
        }
