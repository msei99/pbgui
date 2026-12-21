# Hyperliquid Limits

Select a column heading to sort, then select it again to reverse the order. Missing values stay at the bottom. The order survives updates and reloads. **Remaining** is green above zero, red at zero and muted when unknown.

**Δ 5 min**, **Δ 1 h** and **Δ 24 h** compare the displayed remaining requests with the nearest recorded value for the same wallet at each interval before **Last sample**. The maximum time difference from each target is 2½ minutes. Green ↑ means more requests available, red ↓ means fewer, → 0 means unchanged and — means no matching sample. Hover over a value for the actual timestamps. The chart range is independent. One-time checks use existing history without adding samples. If an active bot temporarily stops reporting, **Stale VPS sample** marks the cached values.

Open **Information → Hyperliquid Limits** for a wallet-level view of saved Hyperliquid accounts across PB7 and PB8 bots and VPS hosts. Multiple bots using the same wallet share one row and one address limit. The table shows Used, Cap, remaining requests, usage, source status, and the time of the latest sample. Filtering by account, bot, or VPS is preserved when the browser reloads.

Only a VPS running a bot for the wallet polls Hyperliquid `userRateLimit` automatically, once per wallet every five minutes on that VPS. Masters read the VPS agent's cached measurement and do not make periodic Hyperliquid requests. If several bots on the same VPS use a wallet, the VPS reads it once. If the same wallet is used by bots on different VPS hosts, each host currently samples independently. The displayed counter is the newest valid VPS sample. Stale or missing samples are marked explicitly.

Select an active account and choose **Range** to view **Used** and **Cap** over 24 hours (default), 3, 7, 14 or 30 days. The range survives a browser reload. The chart scales to the available observations, so the vertical axis can start above zero. Point at the graph to inspect the nearest sample. The timestamps above it show the actual coverage.

The Master carries over the previous 24-hour history. Longer ranges fill as new measurements arrive. Previously discarded samples cannot be recovered. History is collected on the Master only while a bot is running for the account. An account without a running bot is listed as **Not sampled**. To check such an account once, open its saved entry under **System → API-Keys**; PBGui reads the limit once from Hyperliquid and displays Used, Cap, and remaining requests in a card beside Futures Balance. Request counters here and in VPS Manager use apostrophes for thousands (for example, `2'209'548`). That one-time read does not create ongoing history. Opening the API key again performs another single read.

These counters describe Hyperliquid's address-based action quota, not the separate IP REST weight limit. The page updates automatically and has no manual refresh control.

Accounts without a sample show a neutral dash for Remaining. A single history sample appears as a point with one time label.

The page uses the shared resizable sidebar. Search wallets by account, bot, or VPS in the sidebar; wallet totals and the automatic-update status are shown below the search. The table fills the remaining page width and scrolls with a sticky column header. Selecting an account opens its history above the table. Sidebar width, search, and the selected account are restored after a browser reload. On narrow screens, the sidebar stacks above the content.
