# API Keys

If an account has both running and disabled PB7/PB8 configurations, the status column shows only the running hosts.

The Status column shows the reported running host(s) for PB7/PB8 bots. Hover for the runtime version. Without a running bot it shows Disabled, Stopped, Blocked, Collecting or Unknown; Unused means no local bot configuration references the account. Status updates automatically while the list is visible. Disabled bots still protect their credentials from deletion.

Manage exchange API credentials and TradFi provider profiles. Exchange users remain in `api-keys.json`; TradFi secrets are stored separately in PBGui's owner-only credential vault.

---

## Page layout

The page runs as a standalone FastAPI page with a full topnav for navigating to all PBGui sections. It consists of a **sidebar** (left) and a **main panel** (right).

### Sidebar buttons

| Button | Action |
|---|---|
| **+ Add User** | Opens the create form for a new exchange user |
| **HL Expiry Check** | Bulk-checks Hyperliquid key expiry for all HL users |
| **Bybit Expiry Check** | Bulk-checks Bybit API key expiry + IP whitelist for all Bybit users |
| **Comments** | Opens the comment management panel |
| **HL Warning Config** | Configures the Hyperliquid expiry Telegram warning threshold |
| **TradFi** | Opens the TradFi Data Provider panel |
| **🗄 Backups** | Opens the backup browser and diff viewer |
| **📋 Logs** | Opens the live log viewer on `PBGui.log`, which contains API-key activity and other UI logs |
| **🟠 Restart** | Visible when the API or another managed PBGui service runs outdated code; click to review and restart affected services |

---

## User list

Displays all entries from `api-keys.json`.

- **Filter box** — type to search by name or exchange; state is preserved in the URL (`?filter=`)
- **Column headers** — click to sort; sort direction persists in the URL (`?sort=`, `?dir=`)
- **Keyboard navigation** — ArrowDown from the filter box selects the first row; ArrowUp/ArrowDown move between rows; Enter opens the selected user
- **In Use badge** — shown when the user is referenced by a live bot

Usernames are rendered strictly as text and row actions use delegated browser events. Names imported from backups or Cluster Sync therefore cannot be interpreted as page markup or JavaScript; row clicks, keyboard navigation, Edit, and Delete behave as before.

### Expiry columns

- **HL Expiry** — shows days remaining / expiry date for Hyperliquid users (read from local cache, no API call); sortable ascending (soonest expiry first)
- **Bybit Expiry** — shows days remaining for Bybit users (read from local cache)

---

## Create / Edit a user

Click a user row to open, or use **+ Add User**. The URL hash updates to `#edit/username` so a browser refresh reopens the same user.

Press **Escape** to close without saving (confirms if there are unsaved changes).


### Change a shared Hyperliquid private key

When editing an existing Hyperliquid account, enter its new **Private Key**. If other Hyperliquid entries use the same stored key, **Update all accounts using this private key (N)** appears below the field. This option is off by default; leaving it off updates only the selected account.

Enable it to see the complete account list, including each name, wallet/vault address and whether it is a main account or vault. Main accounts sharing the key are included too; empty keys and accounts on other exchanges are excluded. Equivalent hexadecimal keys with or without `0x` are treated as the same key.

Click **Save**, review the list in the confirmation dialog, then choose **Update all N accounts**. The new private key is applied to the entire group in one atomic save. Other accounts retain their addresses and individual settings; ordinary edits to the selected account are saved with the same transaction. No old private keys are exposed by the preview.

The preview updates automatically while the editor is visible, preserving unsaved edits. If group membership or displayed account details change, the option is unchecked for a fresh review. The server also checks the confirmed records when saving: a changed or expired preview is rejected without saving any of the requested changes. Review the updated list and confirm again. Cancel leaves your edits available.

Saved key-expiry information is cleared for every affected account. The existing Cluster Sync delivery and PBRun credential-adoption flow then handles each affected running bot. Delivery and restarts happen per VPS after verified key arrival, not simultaneously across hosts; stopped bots stay stopped. A distribution failure can leave the complete group saved locally with publication pending, which PBCluster retries. Check Cluster Sync before assuming every VPS has adopted the key.

### Edit form fields

| Field | Description |
|---|---|
| **Username** | Key in `api-keys.json`; can be renamed — type a new name and save |
| **Exchange** | Exchange name (for example `bybit`, `hyperliquid`, `bitunix`, or `weex`) |
| **API Key** | Exchange API key |
| **Secret** | API secret |
| **Passphrase** | Required by some exchanges, including OKX and WEEX |
| **Wallet Address** | Hyperliquid only |
| **Private Key** | Hyperliquid only |
| **Is Vault** | Hyperliquid vault mode |
| **Quote** | Optional CCXT passthrough (e.g. `USDT`) |
| **Options** | Optional JSON object (e.g. `{"defaultType": "swap"}`) |
| **Extra** | Optional JSON passthrough for exchange-specific fields |

### Bitget Classic and UTA

Use exchange `bitget` with **API Key**, **Secret**, and **Passphrase** for either mode. PBGui verifies the account mode rather than assuming Classic when detection fails; an unknown mode blocks mode-dependent operations. UTA support covers PBGui's native USDT perpetual account reads and history, not multi-asset equity. It does not change bot code, certify PB7 live trading on UTA, or guarantee a safe Classic-to-UTA migration. Full live acceptance remains pending; a successful connection test is not bot or migration certification.

UTA reads require both **Unified account management, read-only** (settings, assets and financial records) and **Unified account trade, read-only** (positions, orders and fills). If trade reads work but settings/balance/history return permission error `40014`, check management-read access on the selected Bitget API key. Write, withdrawal and copy-trading permissions are not required for these reads; bot setup and trading have separate requirements.

### Stored credentials

Credential details return only fixed masks and presence information. Secret, Passphrase, and Private Key are replacement-only: leave them empty to keep the stored value, or enter a new value and save. They are never revealed by PBGui.

The API Key eye button is the only stored exchange credential reveal. It performs an authenticated same-origin POST for the selected user, uses `Cache-Control: no-store`, and clears the value when hidden, when another user is selected, on authentication loss, and when the page is left.

TradFi vault secrets are different: stored values are never returned to the browser. Their eye buttons can only show text entered during the current edit. Leave a field empty to keep the stored value, or enter a replacement and save.

### Validation

- Standard exchanges require **API Key + Secret**
- Passphrase exchanges additionally require **Passphrase**
- Bitunix requires **API Key + Secret**; WEEX additionally requires **Passphrase**
- Hyperliquid requires **Wallet Address**; Private Key required only on creation (leave blank on edit to keep existing)
- Username must be unique; rename is rejected if the new name is already in use or the user is in use by a bot

### Check Expiry / Test Connection

Both buttons use the **currently typed credentials** from the form — not just the saved ones. This lets you verify a new key before committing to Save.

- **Check Expiry** (HL / Bybit) — result is preview-only; not persisted until you click Save
- **Test Connection** — tests the connection live; also uses unsaved credentials

Opening a saved Hyperliquid user also reads its **Account Request Limit** once. The limit appears in a card beside Futures Balance, with Used, Cap, remaining requests, and sample time. Request counters use apostrophes for thousands (for example, `2'209'548`). When a saved main account has exhausted its request cap, a credit amount and its Perps USDC cost appear in the limit card, followed by a one-time purchase confirmation. Vault entries show the main-account restriction instead of a purchase button. This read uses the saved public wallet address even if form fields contain unsaved edits. It needs no running bot and does not start periodic history; the cross-VPS overview is under **Information → Hyperliquid Limits**.

Unsaved Hyperliquid private keys used by **Check Expiry** are sent only in an authenticated POST request body. They are never added to the request URL; checks without an unsaved override continue to use the stored key.

Editing the account while a connection or inline expiry check is running discards the stale result but always restores the action button. A completed older request cannot unlock a newer check using the same button.

---

## Backups

A backup is created automatically before every save. Backups are stored in `data/api-keys/` as timestamped JSON files.

Open via **🗄 Backups** in the sidebar (URL hash: `#backups`).

| Entry | Description |
|---|---|
| **Current (live)** | The active PB7 `api-keys.json`, when available; selectable for diff comparison (PB7 only) |
| Timestamped entries | Previous saves; **Restore** overwrites the current file (pre-restore snapshot created first) |

### Diff viewer

Compare any two entries side-by-side or unified:
- Green = added, red = removed, grey = unchanged context
- "✓ Files are identical" shown when both versions match

---

## Cluster Sync

Exchange users are projected into the local `api-keys.json`. Remote exchange API-key writes are owned by **Cluster Sync**.

When you save exchange credentials, PBGui records the updated API-key metadata and restricted secret blob in cluster state. Use **System -> Cluster Sync** to preview and explicitly materialize `api-keys.json` on a reachable node.

Cluster materialization creates replacement backups only on master nodes when the target file differs. These backups are stored with the normal API-key backups in `data/api-keys/`. VPS runner nodes skip local backups and write the verified secret blob atomically. After verification, local PBRun gracefully restarts only running PB7/PB8 instances using accounts whose credentials changed. Unchanged accounts and disabled bots are unaffected; no other files are deployed.

TradFi profiles use credential protocol v2 sealed envelopes instead. They are addressed only to active masters; VPS nodes may relay the ciphertext but cannot decrypt or project TradFi credentials.

---

## HL Warning Config

Open via **HL Warning Config** in the sidebar.

- If `hl_expiry.telegram_warning_days` is already present in `pbgui.ini`, the panel shows it as **configured**.
- If the INI entry is still missing, the panel now shows **Not configured** and makes it explicit that PBAPIServer currently falls back to the default **7-day** warning window.
- Clicking **Save** writes the chosen threshold to `pbgui.ini` and switches the panel state to configured.

---

## Live Log Viewer

Open via **📋 Logs** in the sidebar.

Streams log files in real time via WebSocket.

Very long lines show a 4,000-character preview to keep searching, expanding blocks, and scrolling responsive. The viewer labels shortened lines; searches still use the complete loaded text, and **Download** includes it without this display limit.

Logs are ordered oldest to newest within the loaded tail. The viewer opens with `[ApiKeys]` entered and **Filter** enabled so only API-key editor activity is shown; `api` also matches unrelated UI services and message text. Filter results are grouped with context and collapsed by default: a block shows its first match, not its newest entry. Expand the last block or use **Expand all** to see recent edits inside it; searching a specific username narrows the results further.

For local logs, active filters search the selected source tail on the server and send only matching records plus their requested context to the browser. The previous results remain visible while a debounced search is pending, and outdated responses cannot replace a newer search. Collapsed results keep only one header per block in the DOM; expanding one block or all blocks creates ordered context and match rows incrementally. **Download** still retrieves the complete selected source tail, and clearing the filter restores the normal unfiltered view. Legacy and remote streams retain the bounded browser-side model; live updates no longer rescan that complete model for every new line.

This page's local-only log connection does not subscribe to VPS monitoring state. Host, service, instance, and task snapshots therefore cannot interrupt the Lines selector or log controls; the explicit local file list and filtered log stream continue independently.

Returning with **Back** closes the local log connection and releases the loaded log model and rendered rows. Opening **Logs** again reconnects with the selected Lines setting and a fresh snapshot.

### Controls

| Control | Description |
|---|---|
| **Files** button / sidebar | Toggle the collapsible left sidebar listing all available log files; click a file to switch |
| **DBG / INF / WRN / ERR / CRT** | Toggle visibility by log level |
| **Lines** | Number of initial lines to load (200 to 50,000) |
| **⏸ Pause / ▶ Stream** | Pause or resume live streaming |
| **🗑 Clear** | Clears the terminal view |
| **↓ Download** | Downloads the complete selected source tail as a text file, including lines omitted from an active filtered view |
| **# Lines** | Toggles line-number display |
| **— Preset —** | Preset search patterns (Errors, Warnings, Connection, Traceback, …) |
| **Search box** | Live search / filter; **Filter** checkbox hides non-matching lines; ▲▼ navigate matches |

Key log files:
- `PBGui.log` — API-key editor entries tagged `[ApiKeys]` together with general UI activity
- `VPSMonitor.log` — VPS monitoring

---

## Comments

Open via **Comments** in the sidebar (URL hash: `#comments`).

Manages `_comment_*` top-level entries in `api-keys.json` — free-text notes not associated with any exchange user. **Save** and **Delete** apply to that row even when the field name contains quotation marks.

---

## TradFi Data Provider (Stock Perps Backtesting)

Open via **TradFi** in the sidebar (URL hash: `#tradfi`).

Stock-perp backtests for Hyperliquid XYZ symbols require 1-minute OHLCV data for traditional assets (stocks, FX).

> 💡 **Recommended for full stock-perp history:** Add a **Tiingo** profile here, then use PBGui's **Market Data** module to build a comprehensive local 1-minute OHLCV archive with **Build best 1m OHLCV**.

### yfinance (automatic default)

- No configuration needed; automatic fallback for the most recent ~7 days
- Free, no API key required
- **Install** / **Uninstall** buttons manage the Python package

### Extended provider (optional, for older history)

| Provider | Key needed | Free-tier 1m depth | Notes |
|---|---|---|---|
| **alpaca** | key + secret | 5+ years | Free (IEX feed, 15-min delay — fine for backtesting). **Recommended.** |
| **polygon** | key only | 2 years | Paid plans offer longer history |
| **finnhub** | key only | Not usable | Free tier has no 1-minute intraday |
| **alphavantage** | key only | Very limited | 25 API calls/day on free tier |

A registration link is shown when a provider is selected.

Saved profiles show only metadata such as provider, active state, and generation. **Test Connection** uses the saved profile server-side when the fields are empty, or one-time credentials from the authenticated request body before saving. Click the eye next to **API key** to reveal only the selected profile's stored third-party key; hiding it, selecting another profile, losing authentication, or leaving the page clears it again. A Tiingo token can also be revealed, created, or replaced directly under **Market Data -> Settings -> TradFi / Tiingo** through the same credential vault.

PBGui automatically projects the active master-side TradFi profiles into its reserved PB7 `api-keys.json` subtree with atomic merge and retry handling. Do not edit PB7 TradFi entries manually. Replacing a provider key creates a new vault generation; provider rotation is optional and is not required for credential migration.

---

## `api-keys.json` field reference

```json
{
  "myuser": {
    "exchange": "bybit",
    "key": "...",
    "secret": "...",
    "passphrase": "...",
    "quote": "USDT",
    "options": {"defaultType": "swap"},
    "extra": {}
  },
  "myhl": {
    "exchange": "hyperliquid",
    "wallet_address": "0x...",
    "private_key": "0x...",
    "is_vault": false
  }
}
```

---

## Upstream reference

- https://github.com/enarjord/passivbot


### Hyperliquid account mode

PBGui detects Standard / Manual, Unified Account, and Portfolio Margin. Unified and Portfolio Margin share collateral: separate Spot/Perps transfers and Profit Sweep are not supported. To use Profit Sweep, change Account Type to **Manual (Standard)** in Hyperliquid, then refresh PBGui. The account mode must be changed directly in Hyperliquid. Vault transfers are checked separately; a Unified leader does not automatically block them.

Use **Test Connection** to refresh the detected account mode. Unified accounts show their shared USDC balance instead of a misleading zero Futures balance.

#### Switch to Standard / Manual in Hyperliquid

Use **Open Hyperliquid** in the account-mode notice. On [Hyperliquid](https://app.hyperliquid.xyz/portfolio), select the relevant account, open **Account Type**, and choose **Manual (Standard)**. Return to PBGui and click **Test Connection** to refresh the detected mode and balances.

PBGui does not connect to browser wallets, request signatures, or submit account-mode changes from API Keys. Profit Sweep must be configured separately after the mode change.

Standard / Manual Hyperliquid accounts display both Futures and Spot USDC balances. After **Test Connection**, expand **Transfer Spot ↔ Perps** to choose a direction and amount. **Max** uses the available transferable balance. Review and confirm each transfer. Save credential changes first. Confirmed transfers refresh the balances; uncertain results must be resolved through **Transfer history**, without submitting another transfer. Manual transfers do not change Profit Sweep accounting.

The account list automatically refreshes usage when you return to its browser tab, updating **In Use** and the Delete button after a Run configuration is deleted. PB7 and PB8 instance folders both protect credentials from deletion.

Transfer balances update automatically even while exchange confirmation is pending. PBGui periodically checks the history of already submitted manual transfers; it never resubmits them. The inline controls unlock once the existing operation is confirmed or failed.

## Credential adoption after key changes

Key changes saved during an active sync automatically schedule a follow-up pass as soon as that pass finishes, without waiting for the periodic sync interval. Delivery still depends on host reachability and the time needed for synchronization.

PBCluster delivers keys automatically. A verified file arrival and a running bot using the new revision are separate states. In **System → Cluster Sync**, open the node's **Preview** to see **Credential adoption** update automatically: keys arrived, restart pending/restarting, waiting for a bot start, adopted, error, or stale PBRun observation. Older nodes report status unavailable until their PBGui code and PBRun have been updated.

PBRun tracks each instance and exact process separately, including multiple instances sharing one account. Repeated syncs and metadata-only edits do not restart unchanged bots. A manual restart after verified key arrival is recognized. Pending changes survive PBRun restarts and interrupted key writes. Failed stops never launch a duplicate process; failed starts remain pending with a retry delay. Stops first send SIGINT, then escalate to TERM and KILL only after bounded waits. Adoption confirms that the replacement process is running; it is not an exchange-side credential validation. No secret values or credential fingerprints appear in this status.
