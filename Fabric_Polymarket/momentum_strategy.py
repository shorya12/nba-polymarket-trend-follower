"""
Live NBA Momentum Strategy — state machine.

ALL prices and thresholds inside this module use **pct scale [0-100]**.
The runner is responsible for converting CLOB decimal [0-1] <-> pct.

State machine per market key (game_id|team):
    WATCHING  →  PENDING_ENTRY  →  OPEN  →  PENDING_EXIT  →  (closed)
                   ↓ fail                     ↓ fail
                 WATCHING                    OPEN (retry)

Constraints:
  - One position per *game* (prevents holding both sides of a complement).
  - Trailing stop only fires on OPEN positions (not PENDING_ENTRY).
  - State is persisted to SQLite every tick so we survive restarts.
"""

import json
import sqlite3
from collections import deque
from dataclasses import dataclass, field, asdict
from datetime import datetime
from enum import Enum
from pathlib import Path
from typing import Iterator

from src.common.logging import get_logger

logger = get_logger(__name__)


# ── Enums ────────────────────────────────────────────────────────────────

class Signal(Enum):
    """Trading signal emitted by the strategy."""
    HOLD = "hold"
    ENTER_LONG = "enter_long"
    EXIT = "exit"
    FORCE_EXIT = "force_exit"  # market resolved while holding


class PositionState(Enum):
    """State of a tracked position slot."""
    WATCHING = "watching"
    PENDING_ENTRY = "pending_entry"
    OPEN = "open"
    PENDING_EXIT = "pending_exit"


# ── Data classes ─────────────────────────────────────────────────────────

@dataclass
class OpenPosition:
    """Tracks an in-flight or confirmed position.  All prices pct [0-100]."""
    game_id: str
    team: str
    token_id: str
    entry_price_pct: float = 0.0
    high_watermark_pct: float = 0.0
    shares: float = 0.0
    entry_time: str = ""            # ISO string for serialisation
    order_id: str | None = None     # pending order ID
    state: PositionState = PositionState.WATCHING


@dataclass
class ClosedTrade:
    """A completed round-trip trade, for logging/persistence."""
    game_id: str
    team: str
    token_id: str
    entry_price_pct: float
    exit_price_pct: float
    high_watermark_pct: float
    shares: float
    entry_time: str
    exit_time: str
    pnl_dollars: float
    exit_reason: str  # "trailing_stop" | "force_exit"


# ── Strategy ─────────────────────────────────────────────────────────────

class MomentumStrategy:
    """
    Live momentum strategy.

    Entry:  Buy YES when probability rises >= entry_threshold_pct over
            the last ``lookback_ticks`` ticks (rolling window), and
            probability is in [prob_min, prob_max].
    Exit:   Trailing stop — sell when price drops >= exit_buffer_pct below
            the high water mark recorded since entry.

    All internal state is in pct scale [0-100].
    """

    def __init__(
        self,
        entry_threshold_pct: float = 4.0,
        exit_buffer_pct: float = 2.0,
        prob_min_pct: float = 15.0,
        prob_max_pct: float = 100.0,
        position_size_usd: float = 10.0,
        lookback_ticks: int = 5,
        # --- Q3 leader mode ---
        q3_leader_mode: bool = False,
        leader_threshold_pct: float = 60.0,
        hold_seconds: float = 0.0,         # 0 = disabled (no time-based exit)
    ) -> None:
        self.entry_threshold_pct = entry_threshold_pct
        self.exit_buffer_pct = exit_buffer_pct
        self.prob_min_pct = prob_min_pct
        self.prob_max_pct = prob_max_pct
        self.position_size_usd = position_size_usd
        self.lookback_ticks = lookback_ticks
        self.q3_leader_mode = q3_leader_mode
        self.leader_threshold_pct = leader_threshold_pct
        self.hold_seconds = hold_seconds

        # Per-key state  (key = "game_id|team")
        self.prev_probs: dict[str, float] = {}          # previous pct (for STATUS delta)
        self.price_history: dict[str, deque[float]] = {} # rolling window for entry
        self.positions: dict[str, OpenPosition] = {}     # active slots
        self.closed_trades: list[ClosedTrade] = []

    # ------------------------------------------------------------------
    # Core tick
    # ------------------------------------------------------------------

    def update(self, key: str, game_id: str, prob_pct: float, *, is_q3: bool = True) -> Signal:
        """
        Feed a new probability snapshot and return a trading signal.

        Args:
            key:      Unique key  "game_id|team"
            game_id:  Game identifier (used for one-per-game check)
            prob_pct: Current implied probability in pct [0-100]
            is_q3:    Whether the game is currently in Q3 (default True = permissive)

        Returns:
            Signal indicating what the runner should do.
        """
        pos = self.positions.get(key)

        # ── Open position: check exits ────────────────────────────────
        if pos is not None and pos.state == PositionState.OPEN:
            # Q3 leader mode: force exit when Q4 begins
            if self.q3_leader_mode and not is_q3:
                return Signal.EXIT

            # Time-based hold exit
            if self.hold_seconds > 0 and pos.entry_time:
                elapsed = (datetime.utcnow() - datetime.fromisoformat(pos.entry_time)).total_seconds()
                if elapsed >= self.hold_seconds:
                    return Signal.EXIT

            if prob_pct > pos.high_watermark_pct:
                pos.high_watermark_pct = prob_pct

            if pos.high_watermark_pct - prob_pct >= self.exit_buffer_pct:
                return Signal.EXIT

            # Update prev for next tick even while holding
            self.prev_probs[key] = prob_pct
            return Signal.HOLD

        # ── Pending states: just wait ────────────────────────────────
        if pos is not None and pos.state in (
            PositionState.PENDING_ENTRY,
            PositionState.PENDING_EXIT,
        ):
            self.prev_probs[key] = prob_pct
            return Signal.HOLD

        # ── Watching: check entry (rolling window) ────────────────────
        self.prev_probs[key] = prob_pct

        # Q3 leader mode gates
        if self.q3_leader_mode:
            if not is_q3:
                return Signal.HOLD
            if prob_pct < self.leader_threshold_pct:
                return Signal.HOLD

        # Build rolling price window per key
        if key not in self.price_history:
            self.price_history[key] = deque(maxlen=self.lookback_ticks)
        history = self.price_history[key]
        history.append(prob_pct)

        # Need a full window before we can compare
        if len(history) < self.lookback_ticks:
            return Signal.HOLD

        # One position per game guard
        if self._game_has_position(game_id):
            return Signal.HOLD

        # Compare current price to the price N ticks ago
        baseline = history[0]
        if prob_pct >= baseline + self.entry_threshold_pct:
            if self.prob_min_pct <= prob_pct <= self.prob_max_pct:
                return Signal.ENTER_LONG

        return Signal.HOLD

    # ------------------------------------------------------------------
    # State transitions called by the runner
    # ------------------------------------------------------------------

    def set_pending_entry(
        self,
        key: str,
        game_id: str,
        team: str,
        token_id: str,
        order_id: str,
        prob_pct: float,
    ) -> None:
        """Record that a buy order has been placed (WATCHING -> PENDING_ENTRY)."""
        self.positions[key] = OpenPosition(
            game_id=game_id,
            team=team,
            token_id=token_id,
            entry_price_pct=prob_pct,
            high_watermark_pct=prob_pct,
            order_id=order_id,
            state=PositionState.PENDING_ENTRY,
            entry_time=datetime.utcnow().isoformat(),
        )
        logger.info(
            "pending_entry",
            key=key,
            prob_pct=round(prob_pct, 2),
            order_id=order_id[:16] + "..." if order_id else "N/A",
        )

    def confirm_entry_fill(
        self, key: str, fill_price_pct: float, shares: float
    ) -> None:
        """Transition PENDING_ENTRY -> OPEN after fill confirmation."""
        pos = self.positions.get(key)
        if pos is None or pos.state != PositionState.PENDING_ENTRY:
            return
        pos.state = PositionState.OPEN
        pos.entry_price_pct = fill_price_pct
        pos.high_watermark_pct = max(pos.high_watermark_pct, fill_price_pct)
        pos.shares = shares
        pos.order_id = None
        logger.info(
            "entry_filled",
            key=key,
            price_pct=round(fill_price_pct, 2),
            shares=round(shares, 2),
        )

    def entry_failed(self, key: str) -> None:
        """Revert PENDING_ENTRY -> WATCHING on order failure/timeout."""
        pos = self.positions.get(key)
        if pos is None or pos.state != PositionState.PENDING_ENTRY:
            return
        logger.warning("entry_failed", key=key, order_id=pos.order_id)
        del self.positions[key]

    def set_pending_exit(self, key: str, order_id: str) -> None:
        """Record that a sell order has been placed (OPEN -> PENDING_EXIT)."""
        pos = self.positions.get(key)
        if pos is None or pos.state != PositionState.OPEN:
            return
        pos.state = PositionState.PENDING_EXIT
        pos.order_id = order_id
        logger.info(
            "pending_exit",
            key=key,
            order_id=order_id[:16] + "..." if order_id else "N/A",
        )

    def confirm_exit_fill(self, key: str, exit_price_pct: float) -> None:
        """Transition PENDING_EXIT -> closed after fill confirmation."""
        pos = self.positions.get(key)
        if pos is None or pos.state != PositionState.PENDING_EXIT:
            return

        trade = self._close_position(pos, exit_price_pct, reason="trailing_stop")
        self.closed_trades.append(trade)
        del self.positions[key]
        logger.info(
            "exit_filled",
            key=key,
            entry_pct=round(trade.entry_price_pct, 2),
            exit_pct=round(trade.exit_price_pct, 2),
            hwm_pct=round(trade.high_watermark_pct, 2),
            pnl=round(trade.pnl_dollars, 2),
        )

    def exit_failed(self, key: str) -> None:
        """Revert PENDING_EXIT -> OPEN on order failure (will retry next tick)."""
        pos = self.positions.get(key)
        if pos is None or pos.state != PositionState.PENDING_EXIT:
            return
        pos.state = PositionState.OPEN
        pos.order_id = None
        logger.warning("exit_failed_reverting", key=key)

    def force_abandon(self, key: str) -> None:
        """
        Abandon a ghost position that can't be sold (tokens don't exist on-chain).

        This happens when:
          - A market resolved while we held tokens (auto-redeemed)
          - Fill detection was wrong (order wasn't actually filled)
          - Tokens were sold outside the bot

        We record it as a closed trade with the last known price so PnL
        tracking stays consistent, then remove from active positions.
        """
        pos = self.positions.get(key)
        if pos is None:
            return

        trade = self._close_position(
            pos, pos.high_watermark_pct, reason="ghost_abandoned"
        )
        self.closed_trades.append(trade)
        del self.positions[key]
        logger.warning(
            "position_abandoned",
            key=key,
            game_id=pos.game_id,
            team=pos.team,
            entry_pct=round(pos.entry_price_pct, 2),
            shares=round(pos.shares, 2),
        )

    def mark_resolved(self, game_id: str) -> None:
        """Force-close all positions in a resolved game."""
        keys_to_remove: list[str] = []
        for key, pos in self.positions.items():
            if pos.game_id == game_id:
                # Use last known price (high_watermark as estimate)
                trade = self._close_position(
                    pos, pos.high_watermark_pct, reason="force_exit"
                )
                self.closed_trades.append(trade)
                keys_to_remove.append(key)
                logger.warning(
                    "position_force_closed",
                    key=key,
                    game_id=game_id,
                    reason="market_resolved",
                )

        for key in keys_to_remove:
            del self.positions[key]

    # ------------------------------------------------------------------
    # Queries
    # ------------------------------------------------------------------

    def get_position(self, key: str) -> OpenPosition | None:
        return self.positions.get(key)

    def pending_positions(self) -> Iterator[tuple[str, OpenPosition]]:
        """Yield (key, pos) for all positions with a pending order."""
        for key, pos in self.positions.items():
            if pos.state in (PositionState.PENDING_ENTRY, PositionState.PENDING_EXIT):
                yield key, pos

    def open_position_count(self) -> int:
        """Number of positions that are OPEN or PENDING_*."""
        return sum(
            1 for p in self.positions.values()
            if p.state != PositionState.WATCHING
        )

    def game_ids_with_positions(self) -> set[str]:
        return {p.game_id for p in self.positions.values()}

    # ------------------------------------------------------------------
    # Persistence
    # ------------------------------------------------------------------

    def save_state(self, db_path: str) -> None:
        """Persist strategy state to SQLite."""
        conn = sqlite3.connect(db_path)
        cur = conn.cursor()

        # Ensure tables exist
        cur.execute("""
            CREATE TABLE IF NOT EXISTS strategy_positions (
                key TEXT PRIMARY KEY,
                game_id TEXT,
                team TEXT,
                token_id TEXT,
                entry_price_pct REAL,
                high_watermark_pct REAL,
                shares REAL,
                entry_time TEXT,
                order_id TEXT,
                state TEXT
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS strategy_prev_probs (
                key TEXT PRIMARY KEY,
                prob_pct REAL
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS closed_trades (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                game_id TEXT,
                team TEXT,
                token_id TEXT,
                entry_price_pct REAL,
                exit_price_pct REAL,
                high_watermark_pct REAL,
                shares REAL,
                entry_time TEXT,
                exit_time TEXT,
                pnl_dollars REAL,
                exit_reason TEXT
            )
        """)

        # ── positions ────────────────────────────────────────────────
        cur.execute("DELETE FROM strategy_positions")
        for key, pos in self.positions.items():
            cur.execute(
                """INSERT INTO strategy_positions
                   (key, game_id, team, token_id, entry_price_pct,
                    high_watermark_pct, shares, entry_time, order_id, state)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    key,
                    pos.game_id,
                    pos.team,
                    pos.token_id,
                    pos.entry_price_pct,
                    pos.high_watermark_pct,
                    pos.shares,
                    pos.entry_time,
                    pos.order_id,
                    pos.state.value,
                ),
            )

        # ── prev_probs ───────────────────────────────────────────────
        cur.execute("DELETE FROM strategy_prev_probs")
        for key, prob in self.prev_probs.items():
            cur.execute(
                "INSERT INTO strategy_prev_probs (key, prob_pct) VALUES (?, ?)",
                (key, prob),
            )

        # ── new closed trades (append-only) ──────────────────────────
        for trade in self.closed_trades:
            cur.execute(
                """INSERT INTO closed_trades
                   (game_id, team, token_id, entry_price_pct, exit_price_pct,
                    high_watermark_pct, shares, entry_time, exit_time,
                    pnl_dollars, exit_reason)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    trade.game_id,
                    trade.team,
                    trade.token_id,
                    trade.entry_price_pct,
                    trade.exit_price_pct,
                    trade.high_watermark_pct,
                    trade.shares,
                    trade.entry_time,
                    trade.exit_time,
                    trade.pnl_dollars,
                    trade.exit_reason,
                ),
            )
        # Clear the buffer once written
        self.closed_trades.clear()

        conn.commit()
        conn.close()

    @classmethod
    def load_state(
        cls,
        db_path: str,
        *,
        entry_threshold_pct: float = 4.0,
        exit_buffer_pct: float = 2.0,
        prob_min_pct: float = 15.0,
        prob_max_pct: float = 100.0,
        position_size_usd: float = 10.0,
        lookback_ticks: int = 5,
        q3_leader_mode: bool = False,
        leader_threshold_pct: float = 60.0,
        hold_seconds: float = 0.0,
    ) -> "MomentumStrategy":
        """
        Restore strategy state from SQLite.

        If the database doesn't exist or has no tables, returns a fresh strategy.
        """
        strat = cls(
            entry_threshold_pct=entry_threshold_pct,
            exit_buffer_pct=exit_buffer_pct,
            prob_min_pct=prob_min_pct,
            prob_max_pct=prob_max_pct,
            position_size_usd=position_size_usd,
            lookback_ticks=lookback_ticks,
            q3_leader_mode=q3_leader_mode,
            leader_threshold_pct=leader_threshold_pct,
            hold_seconds=hold_seconds,
        )

        path = Path(db_path)
        if not path.exists():
            logger.info("no_saved_state", db_path=db_path)
            return strat

        try:
            conn = sqlite3.connect(db_path)
            conn.row_factory = sqlite3.Row
            cur = conn.cursor()

            # Check if tables exist
            cur.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='strategy_positions'"
            )
            if cur.fetchone() is None:
                conn.close()
                return strat

            # ── positions ────────────────────────────────────────────
            for row in cur.execute("SELECT * FROM strategy_positions"):
                key = row["key"]
                strat.positions[key] = OpenPosition(
                    game_id=row["game_id"],
                    team=row["team"],
                    token_id=row["token_id"],
                    entry_price_pct=row["entry_price_pct"],
                    high_watermark_pct=row["high_watermark_pct"],
                    shares=row["shares"],
                    entry_time=row["entry_time"],
                    order_id=row["order_id"],
                    state=PositionState(row["state"]),
                )

            # ── prev_probs ───────────────────────────────────────────
            cur.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='strategy_prev_probs'"
            )
            if cur.fetchone() is not None:
                for row in cur.execute("SELECT * FROM strategy_prev_probs"):
                    strat.prev_probs[row["key"]] = row["prob_pct"]

            conn.close()

            loaded_positions = len(strat.positions)
            loaded_probs = len(strat.prev_probs)
            if loaded_positions > 0 or loaded_probs > 0:
                logger.info(
                    "state_restored",
                    positions=loaded_positions,
                    prev_probs=loaded_probs,
                )

        except Exception as e:
            logger.error("state_load_failed", error=str(e))

        return strat

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    def _game_has_position(self, game_id: str) -> bool:
        """Check if *any* team in this game already has a non-WATCHING position."""
        for pos in self.positions.values():
            if pos.game_id == game_id:
                return True
        return False

    @staticmethod
    def _close_position(pos: OpenPosition, exit_price_pct: float, reason: str) -> ClosedTrade:
        """Build a ClosedTrade from an OpenPosition."""
        # PnL: shares * (exit - entry) / 100
        if pos.entry_price_pct > 0:
            pnl = pos.shares * (exit_price_pct - pos.entry_price_pct) / 100
        else:
            pnl = 0.0

        return ClosedTrade(
            game_id=pos.game_id,
            team=pos.team,
            token_id=pos.token_id,
            entry_price_pct=pos.entry_price_pct,
            exit_price_pct=exit_price_pct,
            high_watermark_pct=pos.high_watermark_pct,
            shares=pos.shares,
            entry_time=pos.entry_time,
            exit_time=datetime.utcnow().isoformat(),
            pnl_dollars=pnl,
            exit_reason=reason,
        )
