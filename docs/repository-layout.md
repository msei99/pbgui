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
- Start the web installer with `./install.sh`. Dependencies, bot release pins and the settings template live under `setup/`. Tests use `tests/requirements.txt` and `tests/pytest.ini`.
- Run playbooks from `playbooks/`. Service scripts live under `backend/services/`. Keep their working directory at the checkout root.
- Preserve existing runtime paths. In particular, `pbgui.ini` and `data/` belong to the local installation. Never add them to Git.
- The running PBGui version comes from `backend/core/pbgui_purefunc.py`. See the [release procedure](RELEASING.md) and [release notes](../releases/CHANGELOG.md).

| Package | Responsibilities |
| --- | --- |
| `core`, `database` | File locking, secure storage helpers, settings, logging and SQLite operations |
| `credentials`, `cluster` | Account and key state, credential migration and cluster synchronization |
| `services`, `vps` | Process ownership, market data workers, VPS inventory and deployment |
| `pb7`, `pb8`, `pb9` | Version-specific configuration, helpers and runners |
| `market`, `backtest`, `optimize`, `loops` | Market data, results and research workflows |
| `dashboard`, `ai`, `support`, `vast` | Dashboards, AI tools, diagnostic reports and cloud jobs |

### Updates from v2.18.3

Old combined playbooks still read root paths after systemd setup, including
in a second play. The compatibility commit on `main` keeps those paths for
the whole run. It contains v2.19.1 plus the old entry points. New releases
are published only on `stable`.
Only the packaged updater asks systemd setup to switch to the verified first
parent on `stable`. This can happen on the first VPS update from a new master
or on the next regular update of a master upgraded from v2.18.3.
See [installation](installation.md#updates) for the available update paths.

### How normal PBGui updates survive layout changes

The installed controller fetches the selected branch and runs the target commit's
`setup/update.py apply` from a temporary directory. Only the updater is extracted.
It checks the target files before a fast-forward. The same entry point in the new
checkout selects role-specific requirements, migrations and service launchers.
Keep its commands stable when moving those files.

`refs/pbgui/previous` retains the previous code revision. It cannot restore data
or Python packages. `refs/pbgui/pending` lets a retry repeat the service handoff
after an interruption. The controller clears it after the restart handlers
complete or schedule a deferred restart.

`data/upgrade/migrations.json` records completed steps in order under a lock.
A retry resumes with the first unfinished step. If history is damaged or newer
than the selected code, check the installed version and restore the matching
history from backup before retrying. Do not delete it to force an update.
See the [release checklist](RELEASING.md#upgrade-compatibility).
