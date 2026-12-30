# Welcome & Login

After signing in with a password, select the **Logout** door next to **About** at the top right of Welcome. This ends the current browser session and returns you to the login page. The button is hidden for guests and in No-Login mode.

The **Welcome** page is the standalone entry point for PBGui. It gives you the first login, basic setup, and the minimum runtime checks before you move into the rest of the application.

## What the page is for

Use the Welcome page to:

- log in with the current PBGui password
- change the password
- configure the local PBv7, PBv8 and optional PBv9 paths and interpreters
- choose whether this machine acts as **Master** or **Slave**
- confirm that the API server can read the current runtime setup

## Overview section

The default **Overview** section summarizes the current local state:

- **Session**: whether you are authenticated or still a guest
- **PB7**: whether the configured PBv7 runtime looks usable
- **PB8**: whether source, V8 config schema, Python, CLI, and the compiled Rust extension are ready
- **PB9**: independent, automatically updated detection of the optional V9 source, schema, Python, CLI, Rust artifact and source commit. **Detected** describes static evidence; native compatibility is checked again before execution. **Incomplete** means an installer/update has not completed successfully.
- **Identity**: the current host role and configured bot name
- **Runtime Status**: detailed readiness checks from the backend
- **Login security**: active login blocks and retained brute-force lockout history
- **CPU, Memory, Disk, Uptime** (after login): live system values, updated every 10 seconds. Memory also shows how much RAM PBGui's own processes use. Click a tile to open **System -> Storage**.
- **Storage line**: free disk space and how much can be cleaned safely, from the latest background scan. It opens the Storage overview.

When the disk is at least 85% full (critical from 95%), available memory falls below 10% or more than half of the swap is used, the issue list shows a warning with a link to Storage.

This section is intended as a quick sanity check after first startup, password changes, or path updates.

Browser authentication uses a protected HttpOnly session cookie, not a token in page scripts or URLs. Navigation follows the authenticated session status reported by the API. In No-Login mode, separate browsers receive independent sessions even when they share a proxy or public IP address; logging out of one does not sign out the others.

The first No-Login page load does not issue a session. Welcome completes a same-origin POST to establish its cookie, including on HTTP LAN addresses. Browser writes and WebSockets require the exact PBGui origin; a sibling subdomain is not equivalent. Pages can be embedded only by the same origin. If a reverse proxy causes HTTP 403, check the visible Host and trusted proxy scheme rather than disabling the checks.

The issue list also shows a persistent security warning when PBGui listens on all interfaces while still using the known legacy default password. PBGui cannot inspect external NAT or firewall rules, so either verify that the API port is limited to VPN or trusted networks, or set an individual password. New installer runs generate an individual password automatically, and remote installs expose the PBGui port only to the configured OpenVPN network by default.

When repeated failed logins trigger a temporary block, the issue list shows a warning with the last direct client address and event time. **Acknowledge** hides that warning globally while keeping the Login security status and retained history visible. A newer lockout automatically raises the warning again.

When authentication is intentionally disabled, every standalone page shows a persistent red **NO LOGIN** indicator. PBGui cannot inspect external firewall rules: anyone who can reach the configured API address has full administrative access.

## Setup section

The **Setup** section edits the values that PBGui reads from `pbgui.ini`.

Important fields:

- **Passivbot V7 path**: root directory of the local PBv7 checkout
- **Passivbot V7 python interpreter**: full path to the Python binary inside the PBv7 virtual environment
- **Passivbot V8 path**: root directory of the local PBv8 checkout
- **Passivbot V8 python interpreter**: full path to the Python binary inside `venv_pb8`
- **Bot name**: local bot identity used by PBGui
- **Role**: choose **Master** when this host manages remote VPS systems, otherwise **Slave**

Use the **Browse** buttons to pick directories and the Python interpreter from the server filesystem.

The separate **Passivbot V9 Setup** panel uses the existing PB9 runtime settings
writer. **Save PB9 Paths** validates both paths and separation from PB7/PB8/PBGui
before saving them atomically. Empty both paths to remove the optional slot.
Changes apply to the next PB9 operation without restarting PBRun. Status updates
preserve unsaved entries in both setup panels. Reload restores the selected
Overview, Setup or Password section, but does not persist unsaved field values.
Welcome always describes the host serving this page, not the selected VPS host.

If PB9 paths have already been configured separately, changed PB7/PB8
source paths must not overlap the reserved PB9 source tree, and their interpreters
must not reuse its environment. A conflict rejects the entire save; the existing
settings and your form entries remain available for correction. Unchanged paths
and unrelated name/role changes do not require a working PB9 installation.

The role is picked up by fresh operation cycles after saving. Changes to the
PB7 path, PB7 interpreter, or bot name require the PBRun service to restart;
the save confirmation reports the required apply timing.
PB8 path changes apply to the next PB8 operation and do not require an API or
PBRun restart. Welcome checks the files on disk. The installer also runs the
PB8 CLI and validates the Rust import when installing PB8.

On a Master configured for PB9, Welcome marks unused PB7 and PB8 runtimes as
**optional**. If you set even one path for either version, Welcome checks it
and reports missing components. A failed PB8 update remains visible. Masters
without PB9 still expect PB7 and PB8. PB8 remains optional on Slaves.

## Password section

The **Password** action in the left sidebar opens the password form.

Use it to:

- replace the current login password
- deliberately enter No-Login mode with **Disable Authentication** and its security confirmation
- enable password authentication again by entering a new password

An empty password by itself is rejected. Every password or authentication-mode change revokes existing sessions and issues a new session to the current browser. You must be authenticated before changing this setting.

## Forgot your password?

Select **Forgot password?** on the login page for instructions. Sign in to the master locally or via SSH as the installation owner. In the PBGui directory, run `./setup/pbgui.sh reset-password` and enter a new password twice. Both entries stay hidden. You can also use this command if the login file is missing or damaged.

The reset enables password authentication, revokes all browser and API sessions and closes connected WebSockets at the next session check. Sign in again with the new password. No restart is needed.

PBGui stores an Argon2id hash. The first read after upgrading converts existing plaintext passwords without changing them. No-Login mode is preserved until you set a password.

## Typical first-time workflow

1. Open the Welcome page.
2. Log in with the current PBGui password.
3. Check that **Role** matches this host. Choose **Master** for the main installation.
4. For a new Master, we recommend installing PB9 alone. Check **Runtime Status** for **PB9 detected**. Leave the PB7 and PB8 fields empty.
5. If PB9 is missing, check the source and Python interpreter under **Passivbot V9 Setup**. Save any corrections with **Save PB9 Paths**.
6. If you also use PB7 or PB8, enter the source path and interpreter for each installed version. Use **Save Setup** for these settings and role changes.

## Troubleshooting

- **PB7 blocked**: the configured PBv7 path or interpreter is missing or invalid
- **PB8 blocked/partial**: PBv8 source, schema, interpreter, CLI, or Rust extension is missing or invalid
- **Save Setup stays disabled**: log in first
- **Browse does not work**: check authentication and server path permissions
- **You only want to change the password**: use the **Password** sidebar action instead of editing setup fields

Login and Save Setup accept one request at a time. Failed requests restore the controls so you can correct the input and retry.

The sidebar highlights the active Password section. If browsing a server directory fails, the file browser shows the error inside the dialog so you can choose another path or close it.
