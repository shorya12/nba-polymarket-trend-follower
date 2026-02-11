# Polymarket NBA Momentum Bot

Automated momentum trading bot for NBA moneyline markets on [Polymarket](https://polymarket.com). Discovers today's NBA games, polls live prices from the CLOB, and executes directional trades based on probability momentum with a trailing stop exit.

## How It Works

1. **Discovery** — Scans the Gamma API every 30 minutes for today's NBA moneyline markets
2. **Price Polling** — Fetches implied probabilities from the CLOB every 5 seconds
3. **Entry Signal** — Buys YES shares when probability jumps >= 4 pp from the previous snapshot (within a configurable range)
4. **Trailing Stop Exit** — Sells when probability drops >= 2 pp below the high water mark since entry
5. **One Position Per Game** — Prevents holding both sides of a complementary market (e.g. Lakers AND Celtics)

All strategy logic runs in percentage scale [0-100]. All CLOB API calls use decimal scale [0-1]. Conversion happens at exactly two boundary points in `runner.py`.

## Architecture

```
Fabric_Polymarket/          # NBA momentum strategy (the trading bot)
├── main.py                 # CLI entry point (Typer/Rich)
├── runner.py               # Main async loop — wires discovery + strategy + execution
├── nba_discovery.py        # Async NBA market discovery via Gamma API
├── momentum_strategy.py    # State machine: WATCHING → PENDING_ENTRY → OPEN → PENDING_EXIT
├── config.yaml             # Strategy parameters, risk limits, polling cadence
└── __main__.py             # python -m Fabric_Polymarket support

src/                        # Execution infrastructure (shared)
├── polymarket_client/      # CLOB API integration (orders, fills, order books)
├── main_loop/dry_run.py    # Paper trading adapter with simulated fills
├── risk/                   # Position tracking, exposure limits
├── common/                 # Config loading, structured logging, error types
└── ...                     # Belief state, quoting, lag signal (market-making modules)
```

## Installation

```bash
git clone https://github.com/shorya12/polymarket-nba-markets.git
cd polymarket-nba-markets

pip install -e .
# or with dev dependencies
pip install -e ".[dev]"
```

## Configuration

1. Edit strategy parameters in `Fabric_Polymarket/config.yaml`:

```yaml
momentum:
  entry_threshold: 4.0    # pp rise to trigger entry
  exit_buffer: 2.0        # pp below HWM to trigger exit
  prob_min: 15.0           # min probability to enter (%)
  prob_max: 100.0          # max probability to enter (%)
  position_size: 10.0     # USD per trade

risk:
  max_positions: 5         # max concurrent open positions
  max_exposure_pct: 0.50   # max % of balance in positions
  min_balance: 5.0         # stop if balance drops below this
```

2. For live trading, set credentials in `.env`:

```
POLYBOT_PRIVATE_KEY=your_private_key
POLYBOT_API_KEY=your_api_key
POLYBOT_API_SECRET=your_api_secret
POLYBOT_API_PASSPHRASE=your_passphrase
```

## Usage

### Paper Trading (Dry Run)
```bash
python -m Fabric_Polymarket.main run --dry-run
```

### Live Trading
```bash
python -m Fabric_Polymarket.main run --live
```

### Check Positions & Trade History
```bash
python -m Fabric_Polymarket.main status
```

### Approve On-Chain Allowances (required before first live trade)
```bash
polybot approve --config config.yaml
```

## Risk Management

- **Exposure limit**: Configurable max % of balance deployed at any time
- **Position cap**: Max number of concurrent open positions across all games
- **Min balance guard**: Stops trading if USDC balance falls below threshold
- **Fill confirmation**: Orders use a state machine (PENDING_ENTRY / PENDING_EXIT) — positions only open/close after confirmed fills
- **Order timeout**: Unfilled orders are cancelled and state reverts after 30 seconds
- **Resolved market handling**: Detects resolved games (empty order books) and force-closes positions

## State Persistence

Strategy state (open positions, previous probabilities, high water marks) is written to SQLite (`nba_momentum.db`) every tick. On restart, the bot reloads state and resumes where it left off.

## License

MIT
