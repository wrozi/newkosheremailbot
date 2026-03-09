import time
from collections import deque
from datetime import datetime
from typing import Optional

from rich.console import Console
from rich.layout import Layout
from rich.live import Live
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

from core.inventory import Inventory
from core.portfolio import Portfolio
from data.binance_ws import BinanceWS
from data.polymarket_api import MarketInfo


class TerminalUI:
    """Rich-based terminal dashboard for the bot."""

    def __init__(self, portfolio: Portfolio, binance: BinanceWS, test_mode: bool = True):
        self.console = Console()
        self.portfolio = portfolio
        self.binance = binance
        self.test_mode = test_mode
        self._log: deque[str] = deque(maxlen=50)
        self._alerts: deque[str] = deque(maxlen=10)
        self._live: Optional[Live] = None
        self._current_market: Optional[MarketInfo] = None
        self._current_inventory: Optional[Inventory] = None
        self._current_skew: float = 0
        self._current_signal: float = 0
        self._current_aggressiveness: float = 0
        self._active_orders_count: int = 0
        self._phase: str = "idle"
        self._binance_price: float = 0
        self._matic_balance: float = 0
        self._start_time = time.time()

    def start(self):
        self._live = Live(
            self._build_layout(), console=self.console,
            refresh_per_second=2, screen=True,
        )
        self._live.start()

    def stop(self):
        if self._live:
            self._live.stop()

    def refresh(self):
        if self._live:
            self._live.update(self._build_layout())

    def log(self, message: str):
        ts = datetime.now().strftime("%H:%M:%S")
        self._log.appendleft(f"[dim]{ts}[/dim] {message}")

    def alert(self, message: str):
        ts = datetime.now().strftime("%H:%M:%S")
        self._alerts.appendleft(f"[dim]{ts}[/dim] [bold yellow]{message}[/bold yellow]")

    def update_market(self, market: Optional[MarketInfo]):
        self._current_market = market

    def update_inventory(self, inventory: Optional[Inventory]):
        self._current_inventory = inventory

    def update_signal(self, price: float, skew: float, signal: float,
                      aggressiveness: float):
        self._binance_price = price
        self._current_skew = skew
        self._current_signal = signal
        self._current_aggressiveness = aggressiveness

    def update_phase(self, phase: str):
        self._phase = phase

    def update_orders(self, count: int):
        self._active_orders_count = count

    def set_matic_balance(self, bal: float):
        self._matic_balance = bal

    def handle_event(self, event_type: str, **kwargs):
        if event_type == "new_window":
            self.log(f"[cyan]NEW WINDOW[/cyan] | {kwargs.get('market', '')} | "
                     f"Strike: ${kwargs.get('strike', 0):,.2f}")
        elif event_type == "signal":
            self.update_signal(
                kwargs.get("price", 0), kwargs.get("skew", 0),
                kwargs.get("signal", 0), kwargs.get("aggressiveness", 0))
        elif event_type == "fill_buy":
            size, price = kwargs.get("size", 0), kwargs.get("price", 0)
            self.log(f"[bold blue]FILLED[/bold blue]  | Bought {size:.0f} {kwargs.get('side', '')} @ "
                     f"{price * 100:.0f}c (${size * price:.2f}) | "
                     f"Up: {kwargs.get('up', 0):.0f} Down: {kwargs.get('down', 0):.0f}")
        elif event_type == "buy":
            size, price = kwargs.get("size", 0), kwargs.get("price", 0)
            self.log(f"[blue]BUY[/blue]     | {size:.0f} {kwargs.get('side', '')} @ "
                     f"{price * 100:.0f}c (${size * price:.2f})")
        elif event_type == "skip_window":
            self.log(f"[dim]SKIP[/dim]    | {kwargs.get('reason', '')}")
        elif event_type == "strike_set":
            self.log(f"[cyan]STRIKE[/cyan]  | Strike set from Binance: "
                     f"${kwargs.get('strike', 0):,.2f}")
        elif event_type == "resolved":
            outcome = kwargs.get("outcome", "")
            color = "green" if outcome == "Up" else "red"
            self.log(f"[{color}]RESOLVED[/{color}] | {outcome} wins!")
        elif event_type == "redeem":
            self.log(f"[green]REDEEM[/green]  | {kwargs.get('shares', 0):.1f} shares -> "
                     f"${kwargs.get('value', 0):.2f}")
        elif event_type == "redeem_deferred":
            self.log(f"[dim]REDEEM[/dim]  | {kwargs.get('shares', 0):.0f} shares (deferred)")
        elif event_type == "window_complete":
            pnl = kwargs.get("pnl", 0)
            color = "green" if pnl >= 0 else "red"
            self.log(f"[{color}]P&L[/{color}]     | Window: [{color}]${pnl:+.2f}[/{color}] | "
                     f"Daily: ${kwargs.get('daily_pnl', 0):+.2f} | "
                     f"Windows: {kwargs.get('windows', 0)} | WR: {kwargs.get('win_rate', 0):.1%}")
        elif event_type == "risk_halt":
            self.alert(f"RISK HALT: {kwargs.get('reason', '')}")
        elif event_type == "reversal":
            self.alert(f"REVERSAL: {kwargs.get('old_side', '')} -> {kwargs.get('new_side', '')}")
        elif event_type == "error":
            self.alert(f"ERROR: {kwargs.get('error', '')}")
        elif event_type == "waiting":
            self.log(f"[dim]WAIT[/dim]    | Next window in {kwargs.get('seconds', 0):.0f}s")

    # ── Layout builders ──────────────────────────────────────

    def _build_layout(self) -> Layout:
        layout = Layout()
        layout.split_column(
            Layout(name="header", size=3),
            Layout(name="body"),
            Layout(name="alerts", size=8),
        )
        layout["body"].split_row(
            Layout(name="left", ratio=1),
            Layout(name="right", ratio=2),
        )
        layout["left"].split_column(
            Layout(name="portfolio", size=12),
            Layout(name="window"),
        )
        layout["header"].update(self._build_header())
        layout["portfolio"].update(self._build_portfolio())
        layout["window"].update(self._build_window())
        layout["right"].update(self._build_feed())
        layout["alerts"].update(self._build_alerts())
        return layout

    def _build_header(self) -> Panel:
        mode = "[bold yellow]TEST[/bold yellow]" if self.test_mode else "[bold green]LIVE[/bold green]"
        uptime = time.time() - self._start_time
        hours, mins = int(uptime // 3600), int((uptime % 3600) // 60)
        now = datetime.now().strftime("%H:%M:%S")
        matic_str = f"  |  MATIC: {self._matic_balance:.2f}" if self._matic_balance > 0 else ""
        text = Text.from_markup(
            f"  Buy-Winners Bot v3.0  |  Mode: {mode}  |  "
            f"Time: {now}  |  Uptime: {hours}h {mins}m  |  "
            f"Phase: [bold]{self._phase}[/bold]{matic_str}"
        )
        return Panel(text, style="bold magenta")

    def _build_portfolio(self) -> Panel:
        table = Table(show_header=False, expand=True, box=None, padding=(0, 1))
        table.add_column("Key", style="dim", width=18)
        table.add_column("Value", style="bold")

        p = self.portfolio
        c = "green" if p.current_bankroll >= p.starting_bankroll else "red"
        table.add_row("Starting Bankroll", f"${p.starting_bankroll:,.2f}")
        table.add_row("Current Bankroll", f"[{c}]${p.current_bankroll:,.2f}[/{c}]")
        pc = "green" if p.daily_pnl >= 0 else "red"
        table.add_row("Daily P&L",
                       f"[{pc}]${p.daily_pnl:+,.2f} ({p.daily_pnl_pct:+.1f}%)[/{pc}]")
        table.add_row("Windows Traded", str(p.windows_traded))
        table.add_row("Win Rate",
                       f"{p.win_rate:.1%}" if p.windows_traded > 0 else "N/A")
        table.add_row("Avg P&L/Window",
                       f"${p.avg_pnl_per_window:+.2f}" if p.windows_traded > 0 else "N/A")

        return Panel(table, title="Portfolio", border_style="blue")

    def _build_window(self) -> Panel:
        table = Table(show_header=False, expand=True, box=None, padding=(0, 1))
        table.add_column("Key", style="dim", width=18)
        table.add_column("Value")

        m = self._current_market
        inv = self._current_inventory

        if m:
            remaining = m.time_remaining
            ts = "bold red" if remaining < 30 else (
                "bold yellow" if remaining < 120 else "bold white")
            table.add_row("Market",
                          m.question[:45] if m.question else "N/A")
            table.add_row("Strike", f"${m.strike_price:,.2f}")
            table.add_row("Time Left", f"[{ts}]{remaining:.0f}s[/{ts}]")
            table.add_row("Binance Price",
                          f"[cyan]${self._binance_price:,.2f}[/cyan]")

            if self._current_skew > 0:
                skew_text = f"[green]UP {self._current_skew:.2f}[/green]"
            elif self._current_skew < 0:
                skew_text = f"[red]DOWN {abs(self._current_skew):.2f}[/red]"
            else:
                skew_text = "[dim]NEUTRAL[/dim]"
            table.add_row("Skew", skew_text)
            table.add_row("Aggressiveness",
                          f"{self._current_aggressiveness:.1%}")

            if inv:
                table.add_row("Up Shares", f"{inv.up_shares:.0f}")
                table.add_row("Down Shares", f"{inv.down_shares:.0f}")
                table.add_row("Buys Cost",
                              f"[blue]${inv.usdc_spent:.2f}[/blue]")

            table.add_row("Active Orders", str(self._active_orders_count))
        else:
            table.add_row("Status",
                          "[dim]Waiting for next window...[/dim]")

        return Panel(table, title="Current Window", border_style="cyan")

    def _build_feed(self) -> Panel:
        lines = list(self._log)[:50]
        text = "\n".join(lines) if lines else "[dim]Waiting for events...[/dim]"
        try:
            content = Text.from_markup(text)
        except Exception:
            content = Text(text)
        return Panel(content, title="Trade Feed", border_style="green")

    def _build_alerts(self) -> Panel:
        lines = list(self._alerts)[:6]
        text = "\n".join(lines) if lines else "[dim]No alerts[/dim]"
        try:
            content = Text.from_markup(text)
        except Exception:
            content = Text(text)
        return Panel(content, title="Alerts", border_style="yellow")
