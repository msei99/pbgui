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
- Keep paths used by service managers, standalone workers, installers and release checks stable. Some Python modules still live at the root alongside these entry points. Check subprocess commands and files copied individually to workers before moving them.
- Keep runtime data outside the packages. Resolve paths from the checkout root even when the calling module is nested.
