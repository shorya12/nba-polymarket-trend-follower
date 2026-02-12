"""
Async NBA market discovery for Polymarket.

Finds today's NBA moneyline markets via Gamma API,
returns structured NBAMarket objects with CLOB token IDs
for order execution.

Adapted from polymarket_nba_tracker.py.
"""

import json
import asyncio
from dataclasses import dataclass, field
from datetime import datetime, date, timedelta
from typing import Any

import aiohttp

from src.common.logging import get_logger

logger = get_logger(__name__)

NBA_SERIES_ID = "10345"
GAMMA_API = "https://gamma-api.polymarket.com"
CLOB_API = "https://clob.polymarket.com"


@dataclass
class NBAMarket:
    """A single NBA moneyline market discovered from Polymarket."""

    game_id: str
    title: str  # e.g. "Lakers vs Celtics"
    market_id: str
    condition_id: str
    outcomes: list[str]  # ["Lakers", "Celtics"]
    token_ids: list[str]  # CLOB token IDs, same order as outcomes
    liquidity: float
    volume: float
    end_date: datetime | None = None
    active: bool = True


class NBADiscovery:
    """
    Discovers today's NBA moneyline markets from Polymarket.

    Uses Gamma API for market discovery and CLOB API for real-time prices.
    All prices returned in decimal scale [0-1].
    """

    def __init__(self) -> None:
        self._session: aiohttp.ClientSession | None = None

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=10)
            )
        return self._session

    async def close(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    async def fetch_todays_games(self) -> list[NBAMarket]:
        """
        Discover today's active NBA moneyline markets.

        Returns:
            List of NBAMarket objects, one per game.
        """
        events = await self._fetch_nba_events()
        today_events = [e for e in events if self._is_game_today(e)]

        markets: list[NBAMarket] = []
        for event in today_events:
            market = self._extract_best_moneyline(event)
            if market is not None:
                markets.append(market)

        logger.info(
            "nba_discovery_complete",
            total_events=len(events),
            today_events=len(today_events),
            moneyline_markets=len(markets),
        )
        return markets

    async def fetch_price(self, token_id: str) -> float:
        """
        Fetch real-time BUY price from CLOB API.

        Args:
            token_id: CLOB token ID.

        Returns:
            Price in decimal scale [0-1]. Returns 0.0 on failure.
        """
        try:
            session = await self._get_session()
            async with session.get(
                f"{CLOB_API}/price",
                params={"token_id": token_id, "side": "BUY"},
            ) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return float(data.get("price", 0))
                return 0.0
        except Exception as e:
            logger.debug("clob_price_fetch_failed", token_id=token_id[:20], error=str(e))
            return 0.0

    async def check_market_active(self, market_id: str) -> bool:
        """
        Check whether a market is still active (not resolved).

        Args:
            market_id: Gamma API market ID.

        Returns:
            True if market is active, False if resolved/closed.
        """
        try:
            session = await self._get_session()
            async with session.get(
                f"{GAMMA_API}/markets/{market_id}",
            ) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    closed = data.get("closed", False)
                    resolved = data.get("resolved", False)
                    return not closed and not resolved
                return False
        except Exception as e:
            logger.debug("market_active_check_failed", market_id=market_id, error=str(e))
            return False

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    async def _fetch_nba_events(self) -> list[dict]:
        """Fetch active NBA events from Gamma API."""
        try:
            session = await self._get_session()
            async with session.get(
                f"{GAMMA_API}/events",
                params={
                    "series_id": NBA_SERIES_ID,
                    "active": "true",
                    "closed": "false",
                    "limit": "100",
                },
            ) as resp:
                if resp.status == 200:
                    return await resp.json()
                logger.warning("gamma_api_error", status=resp.status)
                return []
        except Exception as e:
            logger.error("gamma_api_fetch_failed", error=str(e))
            return []

    @staticmethod
    def _is_game_today(event: dict) -> bool:
        """
        Check if an event is scheduled for today (or still in progress).

        NBA games can span midnight UTC (evening US games), so we include
        events from today AND yesterday.  The Gamma API already filters
        active=true & closed=false, so yesterday's finished games won't
        appear here.

        NOTE: We intentionally do NOT filter on market ``endDate``.
        The Gamma API endDate is the game START time, not when it ends.
        Using it would block entry on live in-progress games.
        """
        today = date.today()
        yesterday = today - timedelta(days=1)
        event_date_str = event.get("eventDate")
        if event_date_str:
            try:
                event_dt = datetime.fromisoformat(
                    event_date_str.replace("Z", "+00:00")
                )
                return event_dt.date() in (today, yesterday)
            except (ValueError, TypeError):
                pass
        return False

    @staticmethod
    def _is_moneyline_market(question: str, outcomes: list[str]) -> bool:
        """
        Check if a market is a moneyline (winner) market
        rather than spread, total, or prop.
        """
        q_lower = question.lower()
        # Exclude non-moneyline patterns
        if any(
            kw in q_lower
            for kw in ["spread", "o/u", "total", " over", " under", "points", "1h "]
        ):
            return False
        if len(outcomes) != 2:
            return False
        if "Yes" in outcomes or "No" in outcomes:
            return False
        if "Over" in outcomes or "Under" in outcomes:
            return False
        return True

    def _extract_best_moneyline(self, event: dict) -> NBAMarket | None:
        """
        From an NBA event, find the most liquid moneyline market and
        return an NBAMarket object.
        """
        title = event.get("title", "Unknown")
        event_id = event.get("id", "unknown")

        best_market: dict[str, Any] | None = None
        best_liquidity = 0.0

        for market in event.get("markets", []):
            question = market.get("question", "")
            outcomes_str = market.get("outcomes")
            prices_str = market.get("outcomePrices")

            if not outcomes_str or not prices_str:
                continue

            try:
                outcomes = (
                    json.loads(outcomes_str)
                    if isinstance(outcomes_str, str)
                    else outcomes_str
                )
                # We don't use prices_str directly — CLOB price is fetched live.

                if not self._is_moneyline_market(question, outcomes):
                    continue

                liquidity = float(
                    market.get("liquidityNum") or market.get("liquidity") or 0
                )

                if liquidity > best_liquidity:
                    best_liquidity = liquidity

                    clob_token_ids = market.get("clobTokenIds")
                    if clob_token_ids and isinstance(clob_token_ids, str):
                        clob_token_ids = json.loads(clob_token_ids)

                    condition_id = market.get("conditionId", "")

                    # Parse endDate (ISO 8601 from Gamma API)
                    end_date_val = market.get("endDate")
                    parsed_end_date: datetime | None = None
                    if end_date_val:
                        try:
                            parsed_end_date = datetime.fromisoformat(
                                end_date_val.replace("Z", "+00:00")
                            ).replace(tzinfo=None)
                        except (ValueError, TypeError):
                            pass

                    best_market = {
                        "market_id": market.get("id", ""),
                        "condition_id": condition_id,
                        "outcomes": outcomes,
                        "token_ids": clob_token_ids or [],
                        "liquidity": liquidity,
                        "volume": float(
                            market.get("volumeNum") or market.get("volume") or 0
                        ),
                        "end_date": parsed_end_date,
                    }
            except Exception as e:
                logger.debug("market_parse_error", question=question, error=str(e))

        if best_market is None:
            return None

        return NBAMarket(
            game_id=event_id,
            title=title,
            market_id=best_market["market_id"],
            condition_id=best_market["condition_id"],
            outcomes=best_market["outcomes"],
            token_ids=best_market["token_ids"],
            liquidity=best_market["liquidity"],
            volume=best_market["volume"],
            end_date=best_market.get("end_date"),
            active=True,
        )
