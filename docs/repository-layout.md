# PBGui repository layout

Start PBGui from the checkout root as described in the [README](../README.md). The locations of local settings, databases, logs and bot installations are unchanged.

| Directory | Contents |
| --- | --- |
| [api/](../api/) | FastAPI routes and browser sessions |
| [backend/](../backend/) | Python modules grouped by domain, including market data, dashboards, backtests, optimization, loops, Vast and AI |
| [frontend/](../frontend/) | Browser pages, shared JavaScript, styles and local assets |
| [master/](../master/) | Background services for remote monitoring and synchronization |
| [playbooks/](../playbooks/) | Master and VPS Ansible playbooks, with shared steps in `tasks/` |
| [setup/](../setup/) | Installation, system services and deployment helpers |
| [ai/](../ai/) | Agent instructions, the isolated Claude SDK worker and the [offline vocabulary](../ai/tokenizer/README.md) used to estimate token counts |
| [resources/support/](../resources/support/) | Public recipient key for encrypted support reports |
| [tools/](../tools/) | Development checks and diagnostic scripts |
| [tests/](../tests/README.md) | Offline tests and instructions for optional integration tests |
| [docs/](./) | Architecture, guides, investigations and historical patches |
| [site/](../site/) | Static homepage for [GitHub Pages](github-pages.md) |
| [releases/](../releases/) | Three months of release notes and changes queued for the next release |

## Working with the new paths

- Put shared Python code in the appropriate `backend` package. If a local script imports a moved module, use its full package path. For example, change `import market_data` to `from backend.market import market_data`. The HTTP API remains in `api.market_data`.
- Run Ansible playbooks by their new paths, for example `playbooks/master-update-pb8.yml`. Two root playbooks and two files under the old `tasks/` directory forward calls made by updaters that started before the checkout changed. Edit the implementations in `playbooks/`.
- Keep paths used by service managers, standalone workers, installers and release checks stable. Root entry points are also used by controllers running older versions. See the compatibility notes below.
- Keep runtime data outside the packages. Resolve paths from the checkout root even when the calling module is nested.


## Python packages and upgrades

New application modules go in a domain package under `backend/`. Use absolute imports
such as `from backend.core.logging_helpers import human_log`. The checkout root still owns
`pbgui.ini`, `data/`, the Passivbot release pins and the version declaration in
`pbgui_purefunc.py`. Never place runtime data inside a package.

| Package | Responsibilities |
| --- | --- |
| `core`, `database` | File locking, secure storage helpers, settings, logging and SQLite operations |
| `credentials`, `cluster` | Account and key state, credential migration and cluster synchronization |
| `services`, `vps` | Process ownership, market data workers, VPS inventory and deployment |
| `pb7`, `pb8`, `pb9` | Version-specific configuration, helpers and runners |
| `market`, `backtest`, `optimize`, `loops` | Market data, results and research workflows |
| `dashboard`, `ai`, `support`, `vast` | Dashboards, AI tools, diagnostic reports and cloud jobs |

### Why some files stay at the root

- An update starts on the old checkout. Its playbooks still use `requirements.txt`,
  `requirements_vps.txt`, the PB release pins, wheel tools and SSH setup commands after the switch.
- Systemd units, SSH forced commands and process ownership checks rely on exact paths.
  Detached backtests, optimizers and Vast supervisors must survive both upgrades and rollbacks.
- Older masters send short Python programs to remote hosts. The top-level compatibility
  modules for credential, Coin Data, PB9 and database queries expose the names these programs need.
- The PB9 upgrade validator and cloud workers receive a flat set of standalone files.
  Update their staging lists and test the isolated copy whenever a dependency changes.

Run `./install.sh` from a checkout or use the public installer URL in the README.
The test requirements are in `tests/requirements.txt`.
