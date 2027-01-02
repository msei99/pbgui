# Dashboards

Open **Information → Dashboards**, then **System → PBGUI Services** to switch to Services. Main navigation retains the application mount prefix (for example `/mounted`), including when Dashboard supplies an API base ending in `/api`. Implicit prefixes are derived only from same-origin API bases; an explicitly configured API origin remains supported.

**Guide** opens over the current Dashboard without changing its address or sidebar filter. Its local scripts and help requests retain the same application mount prefix.

Browser reload keeps the selected dashboard, view/edit mode and sidebar filter, while loading current dashboard content. The sidebar list updates automatically; there is no manual list-refresh button. If the selected dashboard no longer exists, the page explains this and offers the dashboard list.

Deleting the active dashboard clears its content frame before showing the empty state.

Cancel discards the editor’s pending layout after outstanding autosaves finish. If discarding fails, the editor stays open so you can retry.

The API keeps up to 128 pending layouts in memory, with a limit of 1 MiB per draft and 16 MiB in total, including names. If an autosave exceeds a limit, the previous draft remains intact. Keep the editor open and reduce the layout size or discard unused drafts before retrying.

Creating dashboards with selected users assigns each dashboard’s widget user filters to its target user. With several users and a custom name, names use `name_username`; with one user, the custom name is kept. Without selected users, template filters are retained.

After an approved PBGui AI dashboard creation or layout change, the open Dashboard page refreshes its list and reloads the affected dashboard immediately. The reload is generation-safe: a manual dashboard switch made while the refresh is in flight is never overwritten by the delayed AI completion.

The **Dashboards** page provides a fully customisable portfolio overview for your live Passivbot instances.
You can build multi-widget layouts, combine data from multiple users, and rearrange everything freely.

Dashboard APIs, renderer scripts and WebSockets stay on PBGui's own origin, preserving a server-configured mount prefix. An `api_base` query parameter cannot select another server. Editor/template messages are accepted only from their expected same-origin parent or iframe, and external sites cannot frame the pages.

Balance TWE sums the absolute notional of long and short positions. Positions with an older missing side use the signed size to identify long or short, and Pos Value shows positive notional.

Balance shows the sum of exchange-reported position uPnL for its selected accounts; Positions and Orders show the selected position's exchange-reported uPnL. Candle prices are last-trade prices and do not recalculate account uPnL, which normally uses the exchange mark price. The widgets receive account snapshots independently, so values can briefly differ while updates arrive. Balance also updates automatically on position-change events.

The ADG chart fills dates across the selected period before the first trade. In PNL, Daily mode shows each day's income and Cumulative mode shows its running total. P+L keeps date and value labels visible and handles periods with no trades.

---

## Viewing a dashboard

- If only one dashboard exists it opens automatically.
- If multiple dashboards exist, a **selectbox** appears — pick the dashboard you want.
- All dashboards are listed as quick-access buttons in the sidebar.
- Widgets refresh automatically in the background. Hit ↻ to force-reload immediately.
- Changing a widget's Users, Period, or other card control in the live view reveals 💾 in the sidebar. Use it to save those view-layout settings.
- In Edit Mode, live refreshes defer rebuilding a widget while one of its selects, date fields, number fields, or buttons is active. Open Period/User controls therefore stay open, and the latest pending data is applied once the control loses focus.
- Bitunix and WEEX require PB8 v8.2.1. The Dashboard uses its read-only clients for wallet balance, positions, orders, prices/OHLCV, and fill-derived realised trade PnL. The clients run in isolated short-lived processes and are closed after every request; a bounded snapshot avoids duplicate account calls.
- Bitunix funding income is not available from PB8 v8.2.1's connector, so its performance widgets currently cover fill-derived realised PnL and fees rather than claiming complete funding parity. Production acceptance still requires live read-only credentials for exchange response and pagination verification.
- Direct **Market close** remains visible but disabled for Bitunix and WEEX until each exchange's hedge/one-way and close-order contract has been separately live-tested. Panic, Graceful Stop, and Take Profit Only remain available because they update Passivbot configuration rather than guessing exchange order parameters.

---

## Bitget Classic and UTA

PBGui supports native Bitget UTA USDT perpetual wallet balance and full REST snapshots of positions and orders. The balance is the USDT wallet balance, not multi-asset account equity. Private Bitget WebSockets are deliberately disabled for both Classic and UTA in this initial release: Dashboard chart positions/orders refresh through full REST snapshots every 5 seconds; other account views depend on PBData polling, not a global five-second latency guarantee. Public candle WebSockets are unaffected.

Direct **Market close** is disabled for UTA with an explanatory reason because UTA close-order submission is outside this initial rollout. It remains available for verified Classic mode; an unknown account mode blocks the action. See the PBData guide for UTA income and execution-history limits.

## Sidebar actions

| Button | Action |
|--------|--------|
| ↻ | Reload the current dashboard |
| ➕ | Create a new empty dashboard |
| ✎ | Edit the currently displayed dashboard |
| 🗑 | Delete the current dashboard |
| 📋 | Open the Templates panel |
| 💾 | Save live-view layout or card-control changes (shown only when needed) |

When **editing**, the sidebar switches to:

| Button | Action |
|--------|--------|
| 💾 | Save changes to disk |
| ✕ | Discard all changes and restore the previous state |
| 🗑 | Delete the current dashboard permanently |

---

## The editor

Click ✎ to open the dashboard editor in a dedicated full-screen tab.

### Layout — rows and columns

The toolbar at the top controls the grid structure:

- **Name** — the dashboard name shown in the sidebar.
- **1 COL / 2 COL** — toggle between a 1-column and 2-column grid.
  - **1 COL**: one wide cell per row — ideal for full-width charts.
  - **2 COL**: two cells side by side — e.g. Positions on the left, Orders on the right.
- **Rows** — add or remove rows with the `+` / `−` buttons. Each row holds 1 or 2 cells depending on the column setting.

### Assigning widgets to cells

Each cell shows a header bar with a **type badge** (e.g. `NONE`, `📊 PNL`, `📋 POSITIONS`, …).
Click the badge or select a type from the dropdown to assign a widget.
You can also **drag** a widget type from the **palette** on the right of the toolbar and drop it onto a cell.

### Drag & Drop — rearranging widgets

- **In the editor**: grab a cell by its dark header bar (the one containing the type badge and 🗑 icon) and drag it onto another cell — the two cells swap positions.
- **In the live view**: grab a widget by its coloured title bar (e.g. "Positions", "Orders") and drop it onto another widget to swap them. Swaps are saved to disk automatically.

### Resizing cells

Each cell has a **resize handle** at the bottom-right corner. Drag it to make the cell taller or shorter. The height is stored per cell in the dashboard.

Releasing outside the editor or leaving the browser window ends the resize and restores scrolling.

### Cell configuration panel

Each cell shows a compact configuration area directly below the header:

- **Users** — which account(s) to load data from. `ALL` means all accounts, or pick specific users.
- **Period / From / To / To now** — time range controls (available per widget type).
- **Link to Positions** (ORDERS only) — a chip picker to connect the Orders chart to a specific Positions widget in the same dashboard.
- **Mode** (PNL / ADG) — switch between chart styles (bar, line, …).

---

## Widget types

### ⚖️ BALANCE

Shows the **current USDT / USDC balance, open PnL, and total equity** for one or all accounts.
The user selector is embedded directly in the widget header — no separate config row.
Best placed as a compact summary cell at the very top of the dashboard.

### 📊 PNL — Daily PnL

A **bar chart** of realised PnL per calendar day.
Green bars = profitable day, red bars = loss day.
Cumulative mode instead shows a line for the running sum of available valid daily values.
Missing or invalid values appear as gaps without value labels, rather than as zero. The sum resumes with later valid days; it does not imply complete history. If the cumulative sum overflows, its remaining values stay unavailable while valid daily values remain visible.
True zero daily values display `0.00` at the baseline; they remain distinct from gaps.

Configuration:
- **Mode** — `bar` (daily values, default) or `line` (cumulative sum)
- **Period** — preset ranges (`ALL_TIME`, `1_MONTH`, `3_MONTHS`, …) or a custom From / To date
- **Users** — filter by account

#### Safe manual verification (#427)

1. Use an isolated test installation or fixture server with no production/provider forwarding. Have the fixture operator prepare at least four synthetic dashboards (**Alpha**, **PNL gaps**, **Beta**, **Gamma**) so the sidebar search is available. **PNL gaps** needs one PNL widget, test user `alice`, and period `CUSTOM:2026-09-01:2026-09-04`. Its synthetic `/api/dashboard/pnl_data` response must supply daily values `[5, null, "3", 0]` and cumulative values `[5, null, "8", 8]` on those four dates. Do not alter account history to create these cases.
2. Open **Information → Dashboards → PNL gaps**. In **Daily PNL**, select **Mode → bar**. Expect visible `5.00` and `3.00` labels on September 1 and 3, no value label on September 2, and a visible `0.00` at September 4's baseline. The chart must remain usable without an error.
3. Select **Mode → line**. Expect two separate line segments/paths with a gap on September 2; the later values on September 3 and 4 are both `8`. Return to **bar**: the zero label must reappear and the gap must stay unlabelled.
4. Click the pencil button titled **Edit current dashboard**. Repeat steps 2–3 in the editor preview. Expect the same labels and gaps. Click **Cancel edit** to leave without saving; do not use **Save dashboard**.
5. If the isolated fixture can emit events, zoom the chart around these dates, keep **bar** selected and enter `PNL` in the dashboard sidebar search. Have the fixture operator change only the first daily/cumulative value to `6` (later cumulative values to `9`) and emit a synthetic `income_updated` event for `alice`. Expect the first label to update to `6.00` automatically, the September 4 label to remain `0.00`, and the gap, zoom, mode, selected dashboard and search to remain intact. This step needs fixture support; do not generate a real trade.
6. Reload the browser while **PNL gaps** is selected. Expect the same dashboard and sidebar search with the current fixture values, including the zero label and the gap. No in-app refresh action is needed.

These are pending user acceptance steps, not a claim of a live GUI check. Non-finite JavaScript values, malformed aggregates and cumulative overflow are covered by isolated automated tests; never corrupt a real database to reproduce them.

### 📈 ADG — Average Daily Gain

A **line chart** of cumulative USDT balance over time, showing the overall growth curve.
The ADG percentage (average daily gain) is displayed in the widget header.

Same period and users controls as PNL.

### 📉 P+L — Profits and Losses

Plots **separate profit and loss bars** for the selected users and date range.

- **Period** selects the date range.
- **Sum Period** selects the aggregation: `DAY`, `WEEK`, `MONTH`, `YEAR`, or `ALL_TIME`.
- `YEAR` groups income by UTC calendar year within the selected date range.
- `ALL_TIME` shows one aggregate for the selected date range and users; it does not override **Period**. With no matching income, profits and losses are both zero.

Save the dashboard or view layout to retain the selected aggregation after reloading.
Changing **Sum Period** rescales the chart to keep the new totals visible. Automatic data updates preserve the current zoom.

### 💰 INCOME — Income by symbol

A **line chart** of cumulative income over time, with one line per symbol.
Useful for identifying the best and worst performing coins over the selected period.

In Table mode, income rows initially appear newest first. Clicking **Date** reverses the sort direction.

#### Restoring an income backup

The restore picker restores the complete local `pbgui.db` snapshot, not only the visible income rows. The separate trades database is unchanged.

- Backups include committed WAL data. Restore validates a private snapshot, SQLite integrity, and the PBGui schema before changing live data; linked files and incomplete WAL-dependent backups are rejected.
- Snapshot schema is checked before integrity expressions run. Triggers, views, virtual tables and unsupported expressions are rejected; SQLite parsing and allocation limits also reject oversized content. Restore is for compatible PBGui snapshots, not arbitrary SQLite files.
- Restore uses one SQLite transaction without replacing the live database file or deleting its WAL/SHM files. Existing readers can finish their current snapshot; subsequent reads see the restored data.
- PBData is not stopped by restore. Its incremental history scans, local DB Sync cycles and user imports cannot overlap restore admission. A busy database, active scan, local install or master operation can return HTTP 409; wait for the operation to finish before retrying.
- API restart is blocked while restore is active. Failed or timed-out unfinished restores roll back; temporary files and leases are released.
- Live collection resumes after restore and can immediately update current balances, prices, positions, and history. After installing this fix, reload both the API and PBData before using restore so all processes use the new coordination; older detached DB Sync workers must finish first.
- Income deletion is refused if its automatic safety backup cannot be created.

Extra controls:
- **Last N** — `0` shows the cumulative per-symbol chart; values above `0` show the latest N income rows as a table
- **Filter** — hide symbols below a minimum absolute income threshold

### 🏆 TOP — Top symbols

Ranks all symbols by total income and displays the top N as a horizontal bar chart.
Negative earners appear in red. Good for a quick performance ranking at a glance.

Configuration:
- **Top N** — how many symbols to include (up to 1,000)
- **Period / From / To** — time range

### 📋 POSITIONS

A **live table** of all currently open positions across the selected accounts.

Columns: User · Symbol · Side · Size · uPnL · Entry · Price · DCA · Next DCA · Next TP · Pos Value

- Rows update automatically as new data arrives from the exchange.
- **Click a row** to select that position — the linked **📝 ORDERS** widget immediately loads the price chart for that symbol with order markers.
- The Users dropdown in the widget header filters by account.

#### Manage positions

The **Manage** button next to the Positions title opens a draggable, resizable dialog for the currently visible positions.

Press **Escape**, click **✕**, or use **Close** to close it and return keyboard focus to **Manage**. **Tab** and **Shift+Tab** move within the active dialog, including controls updated automatically with positions. A config preview closes first with **Escape** and returns focus to its preview button; an open Guide or confirmation takes priority over the Manage dialog, including in the surrounding Dashboard page. Escape from the embedded dialog closes only that higher window; Tab moves focus to its close control. Clicking the dark backdrop deliberately does not close dialogs, following PBGui's explicit-close policy.

Per-row actions:
- **Market close amount** sends a direct reduce-only market order for the selected row amount.
- **Panic symbol** saves a runtime-aware per-symbol forced-mode override and syncs the config.
- **Graceful stop symbol** saves a runtime-aware per-symbol `graceful_stop` forced-mode override and syncs the config.
- **Take profit only symbol** saves a runtime-aware per-symbol `tp_only` forced-mode override and syncs the config.

All-position actions at the bottom of the dialog:
- **Preview Panic**, **Preview Graceful stop**, **Preview TP only** show the config that would be saved without writing or syncing anything.
- **Panic**, **Graceful stop**, **Take Profit Only** save the corresponding global PB7 or PB8 forced mode for long and short positions. PB7 is pushed and materialized immediately on its assigned Cluster bot host. PB8 uses its validated bundle save and publishes an exact Cluster operation for normal PB8 reconciliation. PB8 symbol actions update the referenced sparse override JSON instead of incorrectly embedding V7-style override fields in the main config.

The Exchange user must resolve to exactly one local PB7 or PB8 instance. If the same user is assigned to multiple instances or runtimes, PBGui refuses the config action rather than guessing which bot owns the position.

Panic, Graceful Stop and Take Profit Only are Passivbot config/sync actions. They do not submit direct exchange orders. Use **Market close amount** when you explicitly want PBGui to send a direct reduce-only market order.

### Strategy Chart

Choose the bot in edit mode and save the dashboard. The chart detects the strategy. In the live view, select a coin and timeframe. The side selector appears when both long and short are enabled.

A local candle archive is optional. Without one, or where a small one ends, the chart loads earlier candles in the selected timeframe directly from the exchange, also when you scroll back. Dashed EMA bands marked “Approximation” use these candle closes, with EMA smoothing adjusted to the selected interval. For grid/trailing strategies whose initial entry uses the EMA, a dashed green curve shows an approximate initial-entry reference. This reference does not reconstruct historical position, grid, trailing or close levels and cannot establish whether an order would have filled. The oldest loaded close seeds the estimate; loading more history can change it, and estimates restart after gaps. Solid curves use the minute calculation; the line below the chart states when that calculation begins. Approximate and minute curves are not connected across this boundary.

Bitget one-minute history is loaded continuously across pages. If the exchange history contains a real gap, the chart shows “Update failed” with the reason instead of drawing across missing candles.

For EMA Anchor, if the minute archive cannot warm up the hourly volatility EMA, the chart loads additional closed 1h candles from the exchange. It requests five EMA spans of hourly history before the minute calculation, caches those candles locally, and consumes overlapping hours only once, after they close. A full local minute archive continues to use the minute calculation. “Hourly warm-up” reports the number of seed candles used. If available history is still too short or fetching fails, “Insufficient warm-up history · Approximate levels” marks the levels as estimates; touching these lines does not prove that a live order should have filled.

If stored wallet snapshots are unavailable, the chart uses the current wallet balance and known realized trade cash flows to estimate historical balances. Position and execution history remain available; missing wallet snapshots alone do not cause Entry/Close to show Unknown.

PBData records hourly wallet observations on the exchange-polling host. After updating, database startup initializes this history automatically; a database sync is not required to enable it.

Green B and red S markers show executions. The visible counts follow the chart window. Position steps and projected order sizes refer to the current position. Values marked ≈ are estimates. Historical levels use the current configuration and available history, so they can differ from past orders.

### 📝 ORDERS

A **candlestick chart** with overlaid order markers (entries, take-profits, DCA orders) for the position selected in the linked Positions widget.

Setup:
1. Add both a 📋 POSITIONS cell and a 📝 ORDERS cell (2-column layout works best).
2. In the ORDERS cell config, click the **Link to Positions** chip matching the Positions cell (e.g. "Row 3 · Col 1").
3. In the live view, click any position row — the chart loads automatically.

Controls:
- **Timeframe buttons** (1m 5m 15m 30m 1h 2h 4h 6h 12h 1d 1w) — change candle resolution.
- **Scroll left** on the chart to load older historical candles.
- Candle history is automatically reconciled with the exchange every 30 seconds and when returning to the page. Missed final candle updates are corrected without resetting zoom or loaded history. Snapshots retain the initial fitted range, including its exact fractional right offset.
- The default view reserves space for the actual Entry and Price badge widths, with at least six pixels between the latest candle edge and the badges. It targets at least eight empty candle slots where the chart width and zoom allow it. Narrow charts may initially show less history to keep the latest candle readable. Live updates and snapshots follow the newest candle while retaining your zoom span, subject to the chart library's minimum candle spacing when resizing. Manual pan/zoom is preserved across updates, history loading and fullscreen changes, even if you deliberately move candles underneath the labels. Following resumes only when the right edge returns within six pixels of the current latest-view position. Resizing adjusts the margin only while following. Changing **Timeframe** starts a new fitted view.

---

## Templates

Templates are **pre-built dashboard layouts** you can use as a starting point.
Instead of building a grid from scratch, apply a template to instantly fill the cells with a sensible widget arrangement.

After creating dashboards from a template, the panel closes and the last successfully created dashboard opens. Failed or skipped creations are not selected.

### Applying a template

1. In the sidebar, click 📋 **Templates**.
2. A panel opens showing all available templates with small previews.
3. Click a template to apply it — the current grid is replaced with the template layout.
4. Adjust the users, periods, and configuration in each cell to match your setup.
5. Click 💾 to save the result.

> **Note:** Applying a template overwrites the current grid. Save any changes you want to keep before applying.

### Available templates

| Template | Layout | Contents |
|----------|--------|----------|
| **Overview 2×3** | 2 cols, 3 rows | ⚖️ Balance, 💰 Income, 📊 PNL, 📈 ADG, 📋 Positions, 📝 Orders |
| **Single user** | 1 col, 4 rows | ⚖️ Balance, 📈 ADG, 📊 PNL, 📋 Positions stacked vertically |
| **Positions & Orders** | 2 cols, 1 row | 📋 Positions left, 📝 Orders right — auto-linked |

---

## Creating a dashboard

1. Click ➕ in the sidebar.
2. Enter a **name** in the dialog and click **Create & Edit**.
3. Choose **1 or 2 columns** and the number of **rows**.
4. Assign a widget type to each cell (drag from palette or click the type badge).
5. Configure each widget (users, time period, links between cells).
6. Click 💾 — the dashboard is saved and immediately shown in the live view.

Cancelling an unsaved new dashboard returns to an idle content area without a loading spinner.

---

## Deleting a dashboard

1. Open the dashboard in the editor (✎).
2. Click 🗑 in the sidebar.
3. Confirm the deletion. The dashboard is permanently removed.

---

## Tips

- Use a **2-column layout** and place ⚖️ **BALANCE** spanning both cells of the top row for an instant equity snapshot.
- In a 2-column layout, put 📋 **POSITIONS** and 📝 **ORDERS** side by side so clicking a position opens its chart directly in the adjacent widget.
- Use 📈 **ADG** and 📊 **PNL** together to compare long-term growth with day-to-day fluctuations.
- In the live view, rearrange widgets by dragging their title bars — no need to open the editor.
- Dashboards with many cells using `ALL` users may load slower — assign specific users for better performance.


Dashboard sidebar actions use a compact icon toolbar. Buttons are 32 × 32 px and wrap onto another row when the sidebar is narrow. Hover over an icon to see its action; keyboard focus uses the same visible outline as other sidebar controls.
