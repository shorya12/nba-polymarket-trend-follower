"""
NBA game state via ESPN free scoreboard API.

Provides Q3 detection so the bot can gate trades to the 3rd quarter only.
No auth required — ESPN public endpoint.

Failure contract:
  - Network/parse errors → return empty list
  - Caller defaults is_q3=True when no match found (permissive: keeps trading)
"""

from __future__ import annotations

import aiohttp
from dataclasses import dataclass

from src.common.logging import get_logger

logger = get_logger(__name__)

ESPN_SCOREBOARD_URL = (
    "https://site.api.espn.com/apis/site/v2/sports/basketball/nba/scoreboard"
)


@dataclass
class GameState:
    espn_game_id: str
    home_team: str       # short name e.g. "Lakers"
    away_team: str       # short name e.g. "Celtics"
    period: int          # 1-4; 0 if not started
    is_in_progress: bool
    is_q3: bool          # period == 3 and is_in_progress


async def fetch_game_states(session: aiohttp.ClientSession) -> list[GameState]:
    """
    Fetch current NBA game states from ESPN scoreboard.

    Returns empty list on any network or parse error so callers can
    fall back to permissive default (is_q3=True).
    """
    try:
        async with session.get(ESPN_SCOREBOARD_URL, timeout=aiohttp.ClientTimeout(total=5)) as resp:
            if resp.status != 200:
                logger.warning("espn_non_200", status=resp.status)
                return []
            data = await resp.json()
    except Exception as e:
        logger.warning("espn_fetch_failed", error=str(e))
        return []

    states: list[GameState] = []
    try:
        events = data.get("events", [])
        for event in events:
            espn_game_id = event.get("id", "")
            competitions = event.get("competitions", [])
            if not competitions:
                continue

            comp = competitions[0]
            status = comp.get("status", {})
            period = status.get("period", 0)
            type_name = status.get("type", {}).get("name", "")
            is_in_progress = type_name == "STATUS_IN_PROGRESS"

            home_team = ""
            away_team = ""
            for competitor in comp.get("competitors", []):
                short_name = competitor.get("team", {}).get("shortDisplayName", "")
                home_away = competitor.get("homeAway", "")
                if home_away == "home":
                    home_team = short_name
                elif home_away == "away":
                    away_team = short_name

            states.append(GameState(
                espn_game_id=espn_game_id,
                home_team=home_team,
                away_team=away_team,
                period=period,
                is_in_progress=is_in_progress,
                is_q3=(period == 3 and is_in_progress),
            ))
    except Exception as e:
        logger.warning("espn_parse_failed", error=str(e))
        return []

    return states


def match_polymarket_to_espn(
    outcomes: list[str],
    states: list[GameState],
) -> GameState | None:
    """
    Find the ESPN GameState matching a Polymarket game's outcomes.

    Matching logic: both Polymarket outcome names must appear as a substring
    (case-insensitive) in the ESPN home/away team names or vice-versa.

    Returns the first matching state, or None if no match found.
    """
    if not outcomes or not states:
        return None

    for state in states:
        team_names = {state.home_team.lower(), state.away_team.lower()}
        matched = 0
        for outcome in outcomes:
            outcome_lower = outcome.lower()
            for espn_name in team_names:
                # Accept substring match in either direction
                if outcome_lower in espn_name or espn_name in outcome_lower:
                    matched += 1
                    break

        if matched >= min(2, len(outcomes)):
            return state

    return None
