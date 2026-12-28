# PBGui homepage

The public homepage lives in [site/](../site/) and is independent of the PBGui server. The project URL is [msei99.github.io/pbgui/](https://msei99.github.io/pbgui/). Only the static files in that directory are deployed. Keep credentials, logs and private assets out of it.

## Preview

From the repository root, run the following command and open [the local preview](http://127.0.0.1:8090/).

```bash
python3 -m http.server 8090 --bind 127.0.0.1 --directory site
```

Check the trailer, both installer modes and the copy button on narrow and wide screens. The videos open on YouTube. No player or third-party script loads on the homepage.

## Publish

1. After the workflow is on `stable`, choose **Settings → Pages → Build and deployment → Source → GitHub Actions** in the repository.
2. Open **Actions → Publish PBGui homepage → Run workflow**. Choose `stable`. Repeat this step after changing the website.
3. Check the deployment URL shown by the **deploy** job. Confirm the stylesheet, logo, trailer poster and installer commands load under `/pbgui/`.

The [workflow](../.github/workflows/pages.yml) runs only when started manually. If the logo changes, copy `frontend/pbgui.svg` to `site/assets/pbgui.svg` and update the asset version in `site/index.html`. The workflow checks that the two copies match.

[GitHub Pages workflow documentation](https://docs.github.com/en/pages/getting-started-with-github-pages/using-custom-workflows-with-github-pages)
