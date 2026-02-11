# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Dual-mode cryptocurrency trading bot for Polymarket prediction markets:

1. **Polybot** — Avellaneda-Stoikov market-making bot for BTC prediction markets (`src/`)
2. **NBA Momentum** — Momentum trading bot for NBA moneyline markets (`Fabric_Polymarket/`)

Both share execution infrastructure in `src/` (CLOB client, risk, persistence, wallet).

## Commands

```bash
# Install
pip install -e .              # production
pip install -e ".[dev]"       # with dev tools

# Run Polybot (market maker)
polybot run --dry-run         # paper trading
polybot run                   # live trading
polybot approve               # on-chain token approvals
polybot status                # positions/PnL
polybot events                # event log

# Run NBA Momentum
python -m Fabric_Polymarket.main run --dry-run
python -m Fabric_Polymarket.main run --live
python -m Fabric_Polymarket.main status

# Utility scripts
python scripts/close_all_positions.py --dry-run
python scripts/approve_allowances.py

# Testing
pytest                        # all tests
pytest tests/unit             # unit tests only
pytest tests/unit/test_risk.py              # single file
pytest tests/unit/test_risk.py::test_name   # single test

# Linting & type checking
ruff check .
mypy src/
```

## Architecture

```
src/
├── main_loop/           # TradingLoop (runner.py, 62KB), CLI, DryRunAdapter
├── polymarket_client/   # CLOB API client, orders, fills, positions, market discovery
├── quoting/             # Avellaneda-Stoikov algorithm, QuoteCalculator
├── belief_state/        # Logit transforms, BeliefManager (rolling window estimation)
├── lag_signal/          # BTC/ETH/XRP price feeds (ccxt), LagModel, SkewComputer
├── risk/                # VetoChecker, StopChecker, InventoryManager, PositionTracker
├── persistence/         # SQLite: orders, fills, positions, pnl_snapshots, events
├── wallet_approval/     # Polygon USDC/CTF on-chain approvals
└── common/              # Pydantic config, structlog logging, custom errors

Fabric_Polymarket/
├── runner.py            # NBAMomentumRunner (main async loop, 33KB)
├── momentum_strategy.py # State machine: WATCHING → PENDING_ENTRY → OPEN → PENDING_EXIT
├── nba_discovery.py     # NBA market discovery via Gamma API
├── main.py              # Typer CLI entry point
└── config.yaml          # Strategy parameters
```

## Key Conventions

- **Python 3.11+** type hints (`list[str]`, `X | None`), strict mypy
- **Async/await** for all I/O; asyncio event loop
- **Pydantic BaseModel** for config, **dataclasses** for data structures
- **structlog** with context binding for logging
- **Ruff** linting: line-length 100, rules E/F/I/N/W/UP
- **pytest-asyncio** with `asyncio_mode = "auto"`

## Scale Conventions (Critical)

- **Polybot**: Prices in probability space [0,1], math in logit space (-∞, +∞). Conversion happens in belief/quoting layers.
- **NBA Momentum**: All strategy logic in percentage scale [0-100]. CLOB API uses decimal [0-1]. Conversion at exactly two boundary points in `Fabric_Polymarket/runner.py`.
- Position sign: positive = long, negative = short.

## Config

Two independent YAML configs:
- `config.yaml` (root) — Polybot: network, markets, A-S params, belief, execution, risk, lag signal, dry run, database
- `Fabric_Polymarket/config.yaml` — NBA: network, momentum thresholds, polling, risk, dry run, database

Environment variables in `.env` (see `.env.example`):
`POLYBOT_PRIVATE_KEY`, `POLYBOT_SIGNATURE_TYPE`, `POLYBOT_FUNDER_ADDRESS`, `POLYBOT_API_KEY`, `POLYBOT_API_SECRET`, `POLYBOT_API_PASSPHRASE`

## Key Algorithms

**Avellaneda-Stoikov** (`src/quoting/`): Reservation price `r = mid_logit - γ·σ²·T·q`, spread `δ = γ·σ²·T + base_spread`. Gamma scales up in danger zones (prob near 0 or 1).

**Momentum Strategy** (`Fabric_Polymarket/momentum_strategy.py`): State machine — entry on probability jump ≥ threshold within bounds, exit via trailing stop when price drops below high-water mark by exit buffer.

**Belief State** (`src/belief_state/`): Rolling window in logit space with robust estimation (median/mean/ewma/huber). Jump and momentum detection via z-scores.

## Risk Management Layers

- **Vetoes** (temporary pause): jump detection, momentum detection, wide spreads, extreme prices
- **Stops** (close position): probability bounds, market expiry (≤300s)
- **Exposure limits**: max net fraction of balance, per-market open order cap, per-market position cap, min balance guard

## Known Issues

- PnL tracking may be inaccurate — PositionTracker doesn't persist between sessions
- Winning resolved positions must be redeemed on Polymarket website (not via API)
- PnL snapshots not yet triggered in main loop
- WebSocket support not yet implemented (currently polls)
