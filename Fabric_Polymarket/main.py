"""
NBA Momentum Strategy — CLI entry point.

Usage:
    python -m Fabric_Polymarket.main run --dry-run
    python -m Fabric_Polymarket.main run           # live
    python -m Fabric_Polymarket.main status         # show saved positions
"""

import asyncio
import sys
from pathlib import Path

import typer
from rich.console import Console
from rich.table import Table

from src.common.logging import setup_logging

from .runner import NBAMomentumRunner, load_momentum_config
from .momentum_strategy import MomentumStrategy

app = typer.Typer(
    name="nba-momentum",
    help="NBA Momentum Trading Bot for Polymarket",
    add_completion=False,
)
console = Console()


@app.command()
def run(
    dry_run: bool = typer.Option(True, "--dry-run/--live", help="Paper trading mode"),
    config: str = typer.Option(None, "--config", "-c", help="Config YAML path"),
    log_level: str = typer.Option("INFO", "--log-level", "-l", help="Log level"),
) -> None:
    """Start the NBA momentum trading bot."""
    setup_logging(level=log_level)

    cfg = load_momentum_config(config)

    # CLI flag overrides config
    if not dry_run:
        cfg.setdefault("dry_run", {})["enabled"] = False

    runner = NBAMomentumRunner(config=cfg, dry_run=dry_run)

    q3_cfg = cfg.get("q3_leader", {})
    mom_cfg = cfg.get("momentum", {})
    if q3_cfg.get("enabled", False):
        active_cfg = q3_cfg
        mode_label = "Q3 LEADER"
    else:
        active_cfg = mom_cfg
        mode_label = "CLASSIC MOMENTUM"

    console.print(f"\n[bold]NBA Momentum Bot[/bold]  —  {'DRY RUN' if dry_run else 'LIVE'}  [{mode_label}]")
    console.print(f"  Entry threshold : {active_cfg.get('entry_threshold', 4.0)} pp")
    console.print(f"  Exit buffer     : {active_cfg.get('exit_buffer', 2.0)} pp")
    console.print(f"  Position size   : ${active_cfg.get('position_size', 10.0)}")
    console.print(f"  Poll interval   : {cfg.get('polling', {}).get('interval_seconds', 5)}s")
    if q3_cfg.get("enabled", False):
        console.print(f"  Leader threshold: {active_cfg.get('leader_threshold', 60.0)} %")
        console.print(f"  Hold seconds    : {active_cfg.get('hold_seconds', 600.0)} s")
        console.print(f"  Lookback ticks  : {active_cfg.get('lookback_ticks', 12)}")
    console.print()

    try:
        asyncio.run(runner.start())
    except KeyboardInterrupt:
        console.print("\n[yellow]Shutting down...[/yellow]")
    except Exception as e:
        console.print(f"\n[red]Fatal error:[/red] {e}")
        raise typer.Exit(1)


@app.command()
def status(
    config: str = typer.Option(None, "--config", "-c", help="Config YAML path"),
) -> None:
    """Show saved positions and trade history."""
    cfg = load_momentum_config(config)
    mom_cfg = cfg.get("momentum", {})
    db_path = cfg.get("database", {}).get("path", "nba_momentum.db")

    db_file = Path(db_path)
    if not db_file.exists():
        console.print(f"[yellow]No database found at {db_path}[/yellow]")
        raise typer.Exit(0)

    strategy = MomentumStrategy.load_state(
        db_path,
        entry_threshold_pct=mom_cfg.get("entry_threshold", 4.0),
        exit_buffer_pct=mom_cfg.get("exit_buffer", 2.0),
        prob_min_pct=mom_cfg.get("prob_min", 15.0),
        prob_max_pct=mom_cfg.get("prob_max", 100.0),
        position_size_usd=mom_cfg.get("position_size", 10.0),
    )

    # ── Open Positions ───────────────────────────────────────────
    console.print("\n[bold]Open Positions[/bold]")
    if strategy.positions:
        table = Table()
        table.add_column("Key")
        table.add_column("Team")
        table.add_column("State")
        table.add_column("Entry %", justify="right")
        table.add_column("HWM %", justify="right")
        table.add_column("Shares", justify="right")

        for key, pos in strategy.positions.items():
            table.add_row(
                key[:30],
                pos.team,
                pos.state.value,
                f"{pos.entry_price_pct:.1f}",
                f"{pos.high_watermark_pct:.1f}",
                f"{pos.shares:.1f}",
            )
        console.print(table)
    else:
        console.print("  [dim]No open positions.[/dim]")

    # ── Closed Trades (from DB) ──────────────────────────────────
    console.print("\n[bold]Recent Closed Trades[/bold]")
    try:
        import sqlite3
        conn = sqlite3.connect(db_path)
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        cur.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='closed_trades'"
        )
        if cur.fetchone():
            rows = cur.execute(
                "SELECT * FROM closed_trades ORDER BY exit_time DESC LIMIT 20"
            ).fetchall()
            if rows:
                table = Table()
                table.add_column("Team")
                table.add_column("Entry %", justify="right")
                table.add_column("Exit %", justify="right")
                table.add_column("HWM %", justify="right")
                table.add_column("P&L $", justify="right")
                table.add_column("Reason")
                table.add_column("Exit Time")

                total_pnl = 0.0
                for r in rows:
                    pnl = r["pnl_dollars"]
                    total_pnl += pnl
                    pnl_str = f"[green]${pnl:+.2f}[/green]" if pnl >= 0 else f"[red]${pnl:+.2f}[/red]"
                    table.add_row(
                        r["team"],
                        f"{r['entry_price_pct']:.1f}",
                        f"{r['exit_price_pct']:.1f}",
                        f"{r['high_watermark_pct']:.1f}",
                        pnl_str,
                        r["exit_reason"],
                        r["exit_time"][:19],
                    )
                console.print(table)
                pnl_color = "green" if total_pnl >= 0 else "red"
                console.print(f"\n  Total P&L (last 20): [{pnl_color}]${total_pnl:+.2f}[/{pnl_color}]")
            else:
                console.print("  [dim]No closed trades yet.[/dim]")
        else:
            console.print("  [dim]No trade history table found.[/dim]")
        conn.close()
    except Exception as e:
        console.print(f"  [red]Error reading trades: {e}[/red]")

    console.print()


def main() -> None:
    """Entry point for `python -m Fabric_Polymarket.main`."""
    app()


if __name__ == "__main__":
    main()
