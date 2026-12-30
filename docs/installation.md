# Install and maintain PBGui

## Requirements

Run the installer on a trusted Linux computer with Bash, curl, tar and Python 3 with virtual environment support. PBGui uses Python 3.12. A local installation may ask for sudo to install missing packages. The installer sets up systemd user services.

For a master that runs backtests and optimizations, plan for 8 CPU cores and 32 GB RAM. A small bot runner can start with 1 CPU core, 1 GB RAM and 10 GB disk. Size it for your strategies, market data and number of instances.

## Start the installer

[Inspect the installer script](../setup/master_installer.sh) or start it from the terminal.

```bash
bash <(curl -fsSL https://raw.githubusercontent.com/msei99/pbgui/refs/heads/stable/setup/master_installer.sh)
```

Use the exact local URL printed in the terminal. The browser wizard usually opens at `http://127.0.0.1:8088/`. Keep the terminal open and use the same browser session to see progress and retrieve the login details. Other local users can start their own installer sessions, so only run the wizard on a trusted machine.

For terminal prompts, run the same installer with `--cli`.

```bash
bash <(curl -fsSL https://raw.githubusercontent.com/msei99/pbgui/refs/heads/stable/setup/master_installer.sh) --cli
```

From a local checkout, run `./install.sh` to open the same web installer. For a direct download, use the URL above.

For a fresh local or remote master, the web installer and CLI default to **PB9 only**. Choose a different **Bot runtimes** profile if you also need PB7 or PB8. The web installer remembers an explicit selection when you reload the same tab. Updating an existing master keeps its configured runtimes.

### Local master

Choose **Fresh/Reinstall Local Master** and select a parent directory such as `~/software`. Check the installation preview before starting. PBGui and each selected runtime have separate checkouts and virtual environments.

Save the generated password. After installation, open PBGui at `http://127.0.0.1:8000/` unless you changed the address. See [first login](help/19_welcome.md) and [API keys](help/20_api_keys.md).

### Remote master

Use a fresh VPS. Confirm the SSH host-key fingerprint against your provider's console before connecting. Complete the OpenVPN and TOTP setup, save the generated password and download the VPN profile. Connect to the VPN before opening the PBGui address shown by the wizard, usually `http://10.8.0.1:8000/`.

### Other options

- [Community Docker integration](https://github.com/dreamelite96/pbgui-docker) is maintained separately. Check its supported Passivbot versions before use.
- For development on another branch, fetch the same branch you name in `PBGUI_INSTALLER_BRANCH`. For example, if your branch is called `test-installer`, run the following command.

```bash
PBGUI_INSTALLER_BRANCH=test-installer bash <(curl -fsSL https://raw.githubusercontent.com/msei99/pbgui/refs/heads/test-installer/setup/master_installer.sh)
```

## Updates

On v2.18.3, keep the existing `main` selection. In **VPS Manager → Master**, choose **Update PBGui** to leave bots unchanged or a combined update to also update the selected bot. The web installer's **Update PBGui and installed bots** action also uses the existing branch. The old **PBGui Versions** screen can install the latest `main` directly. Selecting `stable` directly from v2.18.3 skips the files that its updater needs.

The first update installs v2.19.1 on `main`. That branch stays at v2.19.1 for compatibility. Run a regular PBGui update from the new controller to switch to `stable`. Check the branch and version. If you still see v2.19.1 on `stable`, run **Update PBGui** again to get the latest release. Check the version and services after the restart. Update managed VPS hosts from the updated master. Local code changes or conflicting branches stop the migration for review.

Run the same installer to manage an existing local master. Check the selected maintenance action and installation directory before proceeding. **Local Master Uninstall** removes checkouts, environments and services under the selected parent.

When the web installer detects an existing master, it preselects **Update PBGui and installed bots**. Review the local versions and paths before starting. A commit count shows how far a checkout is past its last version tag. If no local version tag is available, the installer shows the commit ID. Select **Update PB8** or **Update PB9** to update just that bot. Reloading the tab preserves your selection.

- Updating PBGui alone does not install PB9. Install it on each relevant host in [VPS Manager → PB9 Versions](help/32_vps_manager.md#pb9-versions).
- Before publishing a PB9 configuration, update all active [Cluster Sync replicas](help/39_cluster_sync.md) to a version that supports PB9.
- For older PBRemote, API Sync or V7 SSH Sync installations, follow the [cluster migration guide](help/40_cluster_migration.md). For existing VPS services, review the systemd migration preview in VPS Manager first.

## Services

Use [System → Services](help/23_services_overview.md) for routine operations. Check the API status and recent logs with the following commands.

```bash
systemctl --user status pbgui-api.service
journalctl --user -u pbgui-api.service -n 100 --no-pager
```

To restart the API, run `systemctl --user restart pbgui-api.service`. For a manual development session, run `python backend/services/PBApiServer.py` from the checkout with the PBGui virtual environment activated.

| Service | Purpose |
| --- | --- |
| [PBRun](help/21_pbrun_service.md) | Run and supervise bot instances |
| [PBData](help/25_pbdata.md) | Collect history for dashboards |
| [PBCluster](help/39_cluster_sync.md) | Synchronize configuration and credentials between nodes |
| [PBCoinData](help/22_pbcoindata_service.md) | Filter symbols with CoinMarketCap data. Manage keys in **System → Services → PBCoinData → Pool** |

## Reset a forgotten password

Sign in locally or over SSH as the Linux user who owns the installation. In an interactive terminal, run this command from the PBGui checkout and enter the new password twice.

```bash
./setup/pbgui.sh reset-password
```

## Hosting and support

The [Support PBGui page](https://msei99.github.io/pbgui/support.html) brings together optional Ko-fi support, server and service referral links, the free config archive, and a neutral list of public trading accounts. Trading figures are checked daily and include their verification timestamps. Donations and referral use are entirely optional; configurations remain free to download.
