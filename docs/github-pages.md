# PBGui homepage

The public homepage lives in [site/](../site/) and is independent of the PBGui server. The project URL is [msei99.github.io/pbgui/](https://msei99.github.io/pbgui/). Only the static files in that directory are deployed. Keep credentials, logs and private assets out of it.

## Preview

From the repository root, run the following command and open [the local preview](http://127.0.0.1:8090/).

```bash
python3 -m http.server 8090 --bind 127.0.0.1 --directory site
```

Check the trailer, both installer modes and the copy button on narrow and wide screens. The videos open on YouTube. No player or third-party script loads on the homepage.

## Publish

1. After the workflow is on `main`, choose **Settings → Pages → Build and deployment → Source → GitHub Actions** in the repository.
2. Open **Actions → Publish PBGui homepage → Run workflow**. Choose `main`. Repeat this step after changing the website.
3. Check the deployment URL shown by the **deploy** job. Confirm the stylesheet, logo, trailer poster and installer commands load under `/pbgui/`.

The [workflow](../.github/workflows/pages.yml) runs only when started manually. If the logo changes, copy `frontend/pbgui.svg` to `site/assets/pbgui.svg` and update the asset version in `site/index.html`. The workflow checks that the two copies match.

[GitHub Pages workflow documentation](https://docs.github.com/en/pages/getting-started-with-github-pages/using-custom-workflows-with-github-pages)

## Public trading performance feasibility probe

`tools/probe_public_performance.py` checks one regular Bybit account, the Binance
account and the Bybit Pro offer using Python 3.12's standard library. It makes
three bounded, unauthenticated JSON API requests. It does not access PBGui
runtime data, API keys, cookies or the user's browser. Run it explicitly with:

```bash
python tools/probe_public_performance.py --output /tmp/public-performance-probe.json
```

After committing/pushing the workflow with owner approval, run **Actions → Probe
public trading performance sources → Run workflow** and download the diagnostic
artifact. This checks access from a GitHub-hosted runner; a local result cannot
establish access from GitHub. The workflow does not deploy Pages, commit files,
or run on a schedule. It needs no account secrets or additional dependencies.

The initial HTML-only probe on 2026-12-29 received HTTP 200 for both Bybit pages, but neither
contained the expected account name or performance labels in server-delivered
page text. Binance returned HTTP 202 with an empty body. Reading these accounts
in the owner's Brave browser worked previously, but does not establish unattended
access from a GitHub runner. No private/internal exchange API has been assumed.

The current probe uses the direct JSON sources below. It requires HTTP 200,
provider-level success, complete finite 90-day metrics and valid units. Binance
must echo `timeRange=90D`; Bybit's explicitly named 90-day fields select the
period. Missing or invalid metrics and provider sentinel values are rejected.
The process exits unsuccessfully if any source fails, but the workflow still
uploads its diagnostic artifact. Only normalized allowlisted metrics and status
facts are exported; raw response bodies and headers are not stored.
`api_probe_succeeded` confirms these three requests, while
`automatic_ranking_ready` remains false: collection of all accounts, snapshot
persistence, short-history grouping and homepage publication are separate work.

Before enabling daily updates, verify a permitted, reliable source with explicit
periods and units for each provider. Missing values must not become zero. Preserve
the last verified snapshot and its original timestamp on failures; separate
short histories and Pro products from comparable 90-day accounts. Do not publish
a fresh-looking ranking from an incomplete or unverified response.

### Direct JSON sources verified locally on 2026-12-29

The HTML-only probe above is insufficient to assess API availability. Direct
unauthenticated GET requests subsequently succeeded without cookies or API keys:

- Binance website endpoint: `https://www.binance.com/bapi/futures/v1/public/future/copy-trade/lead-portfolio/performance`
  with `portfolioId=5294814363880493825&timeRange=90D`. It returned HTTP 200,
  `success=true`, ROI 55.2988873 percent and MDD 12.059617 percent.
- Bybit website endpoint: `https://api2.bybit.com/fapi/beehive/public/v1/common/leader-income`
  with a URL-encoded `leaderMark`. All 16 supplied Classic accounts returned
  HTTP 200 and `retCode=0`. The response includes 7/30/90-day ROI, drawdown,
  PnL and Sharpe. For ROI/drawdown, divide the raw `*E4` value by 100 to show
  percentage points; for Sharpe divide by 10000; monetary `*E8` values by
  100000000. HYPErQuantum returned 90-day ROI 362 (3.62 percent), drawdown
  1336 (13.36 percent), and Sharpe 1780 (0.1780), matching the page's display
  precision. Retain raw precision when sorting.
- Bybit Pro identity: `https://api2.bybit.com/fapi/copypro/public/v1/fund/info`
  with `fundId=f_bafee847-7949-4bce-a54b-f1ccb2f17a70` returned
  `fundName=manicptpro` and a 30-day ROI of -4.51 percent.
- Bybit Pro performance: `https://api2.bybit.com/fapi/copypro/public/v1/fund/daily-yield-trend`
  requires `fund_id=f_bafee847-7949-4bce-a54b-f1ccb2f17a70`,
  `day_cycle_type=DAY_CYCLE_TYPE_NINETY_DAY`, and `period=PERIOD_DAY`.
  It returned `retCode=0`, 90-day ROI -4.03 percent, drawdown 10.61 percent
  and Sharpe -0.2903. Incorrect parameter names returned HTTP 200 with
  `retCode=10001` and placeholder zero values: never accept HTTP status alone.

The Bybit paths and scaling were read from the public website JavaScript and
cross-checked with its visible statistics. They are website interfaces, not a
guaranteed stable developer API. The official Bybit recommendation endpoint
`/v5/copy-trade/recommend-leader-list` also worked, but returned other traders
and did not filter by the supplied `leaderMark`; it cannot rank these accounts.
GitHub-hosted access, scheduled collection and deployment remain unverified.
