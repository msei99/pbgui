<p align="center">
  <a href="https://youtu.be/9VCqC_e9tpA"><img src="site/assets/take-control.jpg" width="760" alt="PBGui · Take control of Passivbot · Watch the 45-second trailer"></a>
</p>

# PBGui

**A self-hosted web interface for [Passivbot](https://github.com/enarjord/passivbot) 7, 8 and 9.** Backtest a strategy, compare configurations and manage bots across your servers from one browser.

⚠️ **Use at your own risk.**

[Homepage](https://msei99.github.io/pbgui/) · [Install PBGui](#installation) · [Watch the trailer](https://youtu.be/9VCqC_e9tpA) · [Guides](docs/help/00_overview.md) · [Deutsch](docs/help_de/00_overview.md) · [Release notes](releases/CHANGELOG.md)

## Installation

Run the master installer on a trusted Linux computer. Choose a local installation or a fresh remote VPS, then select the Passivbot versions you need.

```bash
bash <(curl -fsSL https://raw.githubusercontent.com/msei99/pbgui/refs/heads/stable/setup/master_installer.sh)
```

From an existing checkout, run `./install.sh` to open the same installer.

Open the local URL printed by the installer, usually `http://127.0.0.1:8088/`. Save the generated login password. For a terminal-only setup, append `--cli` to the command.

[Requirements and setup](docs/installation.md) · [First login](docs/help/19_welcome.md) · [Updating an existing installation](docs/installation.md#updates)

## Explore PBGui

| Start with a question | Open the guide |
| --- | --- |
| How did two strategies handle the same market drop? | [Compare PB9 backtests](docs/help/54_pbv9_backtest.md) |
| Which configurations recovered faster after a drawdown? | [Explore optimizer results](docs/help/37_pareto_explorer.md) |
| Where are my bots running and how are they performing? | [Manage servers](docs/help/32_vps_manager.md) · [Build a dashboard](docs/help/33_dashboard.md) |

## Watch and learn

All four videos have English and German audio.

- [Discover PBGui](https://youtu.be/nW2o_8MCxKo) · Follow a position from the live chart through backtesting, optimization and monitoring.
- [EMA Anchor Explained](https://youtu.be/Fq2DcU9o_dA) · See how the anchor, offset and current position determine buy and sell prices.
- [Trailing Martingale Explained](https://youtu.be/PXrb7LltY04) · See why the bot waits for a price rebound and how it sizes the next order.
- [Inside Passivbot 9](https://youtu.be/2sTH_vQIc_g) · Compare EMA Anchor and Trailing Martingale on the same HYPE price history.

[YouTube](https://www.youtube.com/channel/UCSvehQO7VD5HaiUzx2sSZxg) · [Telegram](https://t.me/+kwyeyrmjQ-lkYTJk) · [Report an issue](https://github.com/msei99/pbgui/issues) · [Support PBGui](https://ko-fi.com/Y8Y216Q3QS) · [Developer notes](docs/repository-layout.md)
