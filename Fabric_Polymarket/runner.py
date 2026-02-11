"""
NBAMomentumRunner — main async trading loop.

Wires together:
  - NBADiscovery        → finds today's moneyline markets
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

        # Tracked games
        self.games: list[NBAMarket] = []
        self._last_market_refresh: datetime | None = None
        self._invalid_book_counts: dict[str, int] = {}  # token_id -> count

        # Balance
        self._usdc_balance: float = 0.0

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
        db_path = cfg.get("database", {}).get("path", "nba_momentum.db")
        self.strategy = MomentumStrategy.load_state(
            db_path,
            entry_threshold_pct=mom_cfg.get("entry_threshold", 4.0),
            exit_buffer_pct=mom_cfg.get("exit_buffer", 2.0),
            prob_min_pct=mom_cfg.get("prob_min", 15.0),
            prob_max_pct=mom_cfg.get("prob_max", 100.0),
            position_size_usd=mom_cfg.get("position_size", 10.0),
        )

        # ── Discover markets ─────────────────────────────────────
        await self._refresh_markets()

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

    async def stop(self) -> None:
        logger.info("nba_momentum_stopping")
        self._running = False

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
                price_decimal = await self.discovery.fetch_price(token_id)
                if price_decimal <= 0:
                    self._track_empty_book(token_id, game)
                    continue
                self._invalid_book_counts[token_id] = 0

                # ── CONVERT decimal → pct ────────────────────────
                prob_pct = price_decimal * 100.0

                # ── Strategy signal ──────────────────────────────
                sig = self.strategy.update(key, game.game_id, prob_pct)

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

        # #region agent log  [H1: token mismatch between tick loop and stored position]
        import json as _json; open("/Users/pro/Documents/GitHub/PolyMarket/polymarket_bot_copy/.cursor/debug.log","a").write(_json.dumps({"hypothesisId":"H1","location":"runner.py:_execute_exit","message":"exit_token_comparison","data":{"key":key,"tick_token_id":token_id[:30],"pos_token_id":pos.token_id[:30],"match":token_id==pos.token_id,"pos_shares":pos.shares,"pos_state":pos.state.value},"timestamp":__import__("time").time()})+"\n")
        # #endregion

        # ── Get best bid (decimal) ───────────────────────────────
        bid_decimal = await self._get_best_bid(token_id)
        if bid_decimal is None or bid_decimal <= 0:
            logger.warning("no_bid_for_exit", key=key)
            return

        sell_size = math.floor(pos.shares * 100) / 100  # Always round DOWN to avoid exceeding balance
        if sell_size < MIN_ORDER_SHARES:
            logger.debug("sell_below_minimum", key=key, shares=sell_size)
            return

        # #region agent log  [H3: neg_risk + H4: order book state at sell time]
        try:
            _book = await self.client.get_order_book(token_id) if isinstance(self.client, PolymarketClient) else None
            _nr = await self.client._get_neg_risk(token_id) if isinstance(self.client, PolymarketClient) else None
            open("/Users/pro/Documents/GitHub/PolyMarket/polymarket_bot_copy/.cursor/debug.log","a").write(_json.dumps({"hypothesisId":"H3_H4","location":"runner.py:_execute_exit","message":"sell_context","data":{"key":key,"token_id":token_id[:30],"neg_risk":_nr,"bid_decimal":bid_decimal,"sell_size":sell_size,"book_bids":len(_book.bids) if _book else -1,"book_asks":len(_book.asks) if _book else -1,"best_bid":_book.best_bid_price if _book else None,"best_ask":_book.best_ask_price if _book else None},"timestamp":__import__("time").time()})+"\n")
        except Exception as _e:
            open("/Users/pro/Documents/GitHub/PolyMarket/polymarket_bot_copy/.cursor/debug.log","a").write(_json.dumps({"hypothesisId":"H3_H4","location":"runner.py:_execute_exit","message":"sell_context_error","data":{"error":str(_e)},"timestamp":__import__("time").time()})+"\n")
        # #endregion

        # ── Place order (decimal scale) ──────────────────────────
        try:
            order = await self.client.place_limit_order(
                token_id=token_id,
                side=OrderSide.SELL,
                price=bid_decimal,
                size=sell_size,
            )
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
                # #region agent log  [H2: false fill detection - order gone from open list]
                import json as _json; open("/Users/pro/Documents/GitHub/PolyMarket/polymarket_bot_copy/.cursor/debug.log","a").write(_json.dumps({"hypothesisId":"H2","location":"runner.py:_is_order_filled","message":"order_not_in_open_list","data":{"order_id":order_id[:20],"token_id":token_id[:20],"open_order_count":len(open_orders),"open_order_ids":[o.id[:16] for o in open_orders[:5]]},"timestamp":__import__("time").time()})+"\n")
                # #endregion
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
                        # #region agent log  [H2: real fill found]
                        import json as _json; open("/Users/pro/Documents/GitHub/PolyMarket/polymarket_bot_copy/.cursor/debug.log","a").write(_json.dumps({"hypothesisId":"H2","location":"runner.py:_get_fill_info","message":"real_fill_found","data":{"order_id":order_id[:20],"fill_price":fill.price,"fill_size":fill.size,"fill_side":fill.side.value},"timestamp":__import__("time").time()})+"\n")
                        # #endregion
                        return {"price": fill.price, "size": fill.size}
                # Fallback: use cached order info
                order = self.client._order_cache.get(order_id)
                # #region agent log  [H2: no real fill, using cache fallback]
                import json as _json; open("/Users/pro/Documents/GitHub/PolyMarket/polymarket_bot_copy/.cursor/debug.log","a").write(_json.dumps({"hypothesisId":"H2","location":"runner.py:_get_fill_info","message":"FALLBACK_to_order_cache","data":{"order_id":order_id[:20],"total_fills_returned":len(fills),"fill_order_ids":[f.order_id[:16] for f in fills[:5]],"cache_hit":order is not None,"cache_price":order.price if order else None,"cache_size":order.original_size if order else None},"timestamp":__import__("time").time()})+"\n")
                # #endregion
                if order:
                    return {"price": order.price, "size": order.original_size}

        except Exception as e:
            logger.debug("fill_info_error", order_id=order_id[:16], error=str(e))

        return {"price": 0.0, "size": 0.0}

    # ------------------------------------------------------------------
    # Order book helpers
    # ------------------------------------------------------------------

    async def _get_best_ask(self, token_id: str) -> float | None:
        """Fetch best ask price (decimal) from order book."""
        try:
            if isinstance(self.client, PolymarketClient):
                book = await self.client.get_order_book(token_id)
                return book.best_ask_price

            elif isinstance(self.client, DryRunAdapter):
                # In dry run, use the CLOB price from discovery as the "ask"
                price = await self.discovery.fetch_price(token_id)
                # Simulate a small spread: ask = price + 0.005
                return price + 0.005 if price > 0 else None

        except Exception as e:
            logger.debug("get_best_ask_error", error=str(e))
            return None

    async def _get_best_bid(self, token_id: str) -> float | None:
        """Fetch best bid price (decimal) from order book."""
        try:
            if isinstance(self.client, PolymarketClient):
                book = await self.client.get_order_book(token_id)
                return book.best_bid_price

            elif isinstance(self.client, DryRunAdapter):
                price = await self.discovery.fetch_price(token_id)
                # Simulate a small spread: bid = price - 0.005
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

        logger.info(
            "STATUS",
            tick=self._tick_count,
            games=len([g for g in self.games if g.active]),
            open_positions=open_count,
            exposure_usd=round(exposure, 2),
            balance=round(self._usdc_balance, 2),
            positions=positions_info or "none",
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
