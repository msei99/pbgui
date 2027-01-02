from pathlib import Path
from urllib.parse import parse_qs, urlparse

from browser_driver import sync_browser
from starlette.requests import Request

from api import dashboard


def test_coarse_approximation_and_replay_boundary():
    """Check real browser math, page merging and dashed/solid canvas separation."""
    source = (Path(__file__).resolve().parents[2] / "frontend/dashboard_ema_anchor.js").read_text()
    with sync_browser() as driver:
        browser = driver.chromium.launch()
        try:
            page = browser.new_page()
            page.add_script_tag(content=source)
            result = page.evaluate("""() => {
              const bar = (time, close) => ({time, open:close, high:close+1, low:close-1, close});
              const exact = {...bar(28800, 130), lower:125, upper:128, entry_order:122,
                path:[[0,125,128],[239,125,128]]};
              const data = {strategy:'trailing_grid_v7', interval_minutes:240, step:.01,
                approximation:{spans:[479,479],side:'long',initial_distance:.02},
                points:[bar(0,100),bar(14400,120),exact]};
              const raw = JSON.stringify(data);
              const bars = approximateAnchorBars(data);
              const expected = 100 + (1-Math.pow(239/240,240))*20;
              const short = approximateAnchorBars({...data,
                approximation:{...data.approximation,side:'short'}});
              const gap = approximateAnchorBars({...data,points:[bar(0,100),bar(28800,120)]});
              const older = {...data,points:[bar(-28800,80),bar(-14400,90)]};
              const merged = approximateAnchorBars(mergeAnchorPages(older,data,true));
              let primitive;
              const chart = {timeScale:()=>({getVisibleLogicalRange:()=>({from:0,to:2}),
                logicalToCoordinate:i=>i*100,timeToCoordinate:i=>i/144}),};
              const candles = {attachPrimitive:p=>{primitive=p;p.attached({requestUpdate:()=>{}})},
                priceToCoordinate:p=>300-p};
              const overlay = anchorOverlay(chart,candles,{lower:'#b19aff'});
              overlay.update({...data,points:bars},'Fit price');
              const strokes = []; let dash=[];
              const ctx = new Proxy({setLineDash:d=>dash=d,stroke:()=>strokes.push([...dash])},
                {get:(obj,key)=>obj[key] || (()=>{})});
              primitive.paneViews()[0].renderer().draw({useMediaCoordinateSpace:fn=>
                fn({context:ctx,mediaSize:{width:400,height:400}})});
              return {ema:bars[1].lower,expected,long:bars[1].approx_entry,
                short:short[1].approx_entry,exact:bars[2]===exact,unchanged:raw===JSON.stringify(data),
                noState:bars[0].size==null && bars[0].entry_order==null,
                gap:gap[1].lower,seed:merged[0].lower,reseeded:merged[2].lower!==bars[0].lower,
                dashed:strokes.slice(0,2),solid:strokes.slice(2,4),
                noBridge:overlay.bandAt({x:150.2,y:174})===null};
            }""")
            assert abs(result["ema"] - result["expected"]) < 1e-10
            assert result["long"] < result["ema"] < result["short"]
            assert result["exact"] and result["unchanged"] and result["noState"]
            assert result["gap"] == 120 and result["seed"] == 80 and result["reseeded"]
            assert result["dashed"] == [[5, 4], [5, 4]]
            assert result["solid"] == [[], []] and result["noBridge"]
        finally:
            browser.close()


def test_anchor_saved_widget():
    root = Path(__file__).resolve().parents[2] / "frontend"
    config = dict(name="old-template", rows=1, cols=1, dashboard_type_1_1="EMA_ANCHOR",
                  dashboard_anchor_users_1_1=["example"], dashboard_anchor_version_1_1=9, dashboard_anchor_symbol_1_1="BTC")
    points = [dict(time=1700000040 + i*60, open=100, high=102, low=98, close=101,
                   lower=99, upper=101, buy=97, sell=103, offset=.019, inventory_buy=96, inventory_sell=102, size=1, shift=.01) for i in range(120)]

    def respond(route):
        path = urlparse(route.request.url).path
        query = parse_qs(urlparse(route.request.url).query)
        if path.startswith("/app/"):
            asset = root / path.removeprefix("/app/")
            route.fulfill(body=asset.read_bytes() if asset.is_file() else b"", content_type="text/javascript")
        elif path == "/api/dashboard/editor_page":
            page = dashboard.get_editor_page(Request({"type":"http", "root_path":""}), name="test",
                                             view_only="edit" not in query, standalone=False, session=object())
            route.fulfill(body=page.body, content_type="text/html")
        elif path.endswith("/ema_anchor_instances"):
            route.fulfill(json=[dict(user="example", version=9, sides=["long","short"]),
                                dict(user="second", version=8, sides=["long"], strategy="trailing_martingale"),
                                dict(user="grid", version=7, sides=["long"], strategy="trailing_grid_v7")])
        elif path.endswith("/ema_anchor_coins"):
            if query["user"][0] in ("second", "grid"):
                route.fulfill(json=[dict(coin="ADA", symbol="ADA", source="Order")])
            elif query["side"] == ["short"]:
                route.fulfill(json=[])
            else:
                route.fulfill(json=[dict(coin="HYPE", symbol="HYPEUSDC", source="Position"),
                                    dict(coin="SOL", symbol="SOL", source="Approved")])
        elif path.endswith("/ema_anchor"):
            if "local_only" in query:
                route.fulfill(json=dict(local_only=True, symbol="HYPEUSDC", step=.01, base=.008,
                                        minutes=120, points=points, fills=[], has_more=False))
                return
            if query["user"][0] in ("second", "grid"):
                trail = [dict(time=p["time"], open=100, high=102, low=98, close=101, lower=99, upper=101,
                              size=2., average=100., entry_threshold=99., entry_trigger=98.5, entry_extreme=98.,
                              close_threshold=103., entry_status="Active", close_status="Waiting") for p in points]
                route.fulfill(json=dict(symbol="ADA", strategy="trailing_grid_v7" if query["user"] == ["grid"] else "trailing_martingale", step=.01,
                                        minutes=120, points=trail, fills=[], has_more=False,
                                        preview=dict(entries=1, size=2, unit="ADA", remaining=3, twe=1.5, limit=3,
                                                     upcoming=[dict(qty=4, price=98.5, twe=2.4)])))
                return
            if "before" in query:
                assert int(query["before"][0]) == points[0]["time"]
                earlier = [dict(time=p["time"]-7200, open=100, high=102, low=98, close=101) for p in points]
                route.fulfill(json=dict(points=earlier, fills=[], has_more=False))
                return
            route.fulfill(json=dict(symbol=query["symbol"][0], step=.01, base=.008, minutes=120, points=points,
                                    warming=True, hourly_warmup=200,
                                    preview=dict(entries=2, size=1, unit="HYPE", remaining=3, twe=.25, limit=1,
                                                 opened=points[50]["time"]*1000, position_we=.15, position_limit=.5,
                                                 close=1, exit_price=103, price=96, upcoming=[dict(qty=2, twe=.5)]),
                                    has_more=True, inventory_since=1700000040000,
                                    fills=[dict(time=p["time"], timestamp=p["time"]*1000, price=100, qty=1, side="buy",
                                                group=i, inventory_target=99.5, neutral_target=99)
                                           for i,p in enumerate(points) for _ in range(2)] +
                                          [dict(time=points[60]["time"], timestamp=points[60]["time"]*1000+36000,
                                                price=102, qty=3, side="sell")]))
        elif path.endswith("/test"):
            if route.request.method == "POST":
                config.clear()
                config.update(route.request.post_data_json)
            route.fulfill(json={"config":config})
        else:
            route.fulfill(json={"users":["example"]})

    with sync_browser() as driver:
        browser = driver.chromium.launch()
        try:
            page = browser.new_page()
            page.set_default_timeout(5000)
            page.add_init_script("""(() => {
                const fetchImpl = window.fetch;
                if (location.search === '?offline') {
                    const gate = new Promise(resolve => window.releaseLocal = resolve);
                    window.fetch = async (url, opts) => {
                        if (String(url).includes('/ema_anchor?')) {
                            if (String(url).includes('local_only')) await gate;
                            else return new Response(JSON.stringify({detail:'Exchange offline'}), {status:503});
                        }
                        return fetchImpl(url, opts);
                    };
                } else if (!location.search) {
                    const gate = new Promise(resolve => window.releaseLive = resolve);
                    window.fetch = async (url, opts) => {
                        if (String(url).includes('/ema_anchor?') && !String(url).includes('local_only')) await gate;
                        return fetchImpl(url, opts);
                    };
                }
                window.labels = {};
                const write = CanvasRenderingContext2D.prototype.fillText;
                CanvasRenderingContext2D.prototype.fillText = function(text,x,y,...rest) {
                    if (text === 'B' || text === 'S') window.labels[text] = [x,y];
                    return write.call(this,text,x,y,...rest);
                };
            })()""")
            page.route("**/*", respond)
            page.goto("http://localhost/api/dashboard/editor_page")
            page.wait_for_function("document.body.innerText.includes('Local candles')")
            assert page.locator(".anchor-plot canvas").count() > 0
            assert page.locator(".anchor-exposure").count() == 0
            page.evaluate("window.releaseLive()")
            page.wait_for_function("document.body.innerText.includes('1.90%')")
            assert "Insufficient warm-up history · Approximate levels" in page.locator(".anchor-card").inner_text()
            assert "Hourly warm-up: 200 closed 1h candles" in page.locator(".anchor-card").inner_text()
            # Reproduce the 18:14:52 buy. Both labels must stay on the same wick,
            # and the lower quote must slope from the wick to the closing value.
            geometry = page.evaluate("""() => {
              let primitive;
              const labels = [], paths = [], counts = [];
              const scale = {getVisibleLogicalRange:()=>({from:0,to:1}),
                logicalToCoordinate:i=>50+40*i, timeToCoordinate:t=>50+40*t/60};
              const series = {priceToCoordinate:y=>y, attachPrimitive:p=>{
                primitive=p; p.attached({requestUpdate:()=>{}});
              }};
              const overlay = anchorOverlay({timeScale:()=>scale},series,{buy:'#00ff00'}, (...n)=>counts.push(n));
              overlay.update({interval_minutes:1,points:[{time:0,buy:64.264},{time:60,buy:64.095},{time:120,buy:64.08}],
                fills:[52000,54000].map(ms=>({time:60,timestamp:60000+ms,side:'buy',price:64.257}))},'Neutral');
              const context = new Proxy({fillText:(text,x)=>labels.push(x),
                lineTo:(x,y)=>paths.push([x,y])}, {get:(obj,key)=>obj[key] || (()=>{})});
              primitive.paneViews()[0].renderer().draw({useMediaCoordinateSpace:fn=>
                fn({context,mediaSize:{width:200,height:200}})});
              const first = labels.slice();
              for (const [width,height] of [[80,200],[200,40],[200,200]]) {
                primitive.paneViews()[0].renderer().draw({useMediaCoordinateSpace:fn=>
                  fn({context,mediaSize:{width,height}})});
              }
              return {labels:first,paths,counts};
            }""")
            assert geometry["counts"] == [[2, 0], [0, 0], [0, 0], [2, 0]]
            assert geometry["labels"] == [90, 90]
            assert geometry["paths"][:3] == [[90, 64.264], [110, 64.095], [150, 64.08]]
            assert page.locator('[aria-label="Strategy instance"]').count() == 0
            # Exchange candles without EMA split the band and offer no band details there.
            bands = page.evaluate("""() => {
              let primitive, fills = 0;
              const scale = {getVisibleLogicalRange:()=>({from:0,to:6}),
                logicalToCoordinate:i=>50+40*i, timeToCoordinate:t=>50+40*t/60};
              const overlay = anchorOverlay({timeScale:()=>scale}, {priceToCoordinate:y=>200-y, attachPrimitive:p=>{
                primitive=p; p.attached({requestUpdate:()=>{}});
              }}, {buy:'#00ff00', lower:'#0000ff'});
              const ema = time => ({time, lower:90, upper:110});
              overlay.update({interval_minutes:1, points:[{time:0}, ema(60), ema(120), {time:180}, {time:240},
                ema(300), ema(360)]}, 'Neutral');
              const context = new Proxy({fill:()=>fills++}, {get:(obj,key)=>obj[key] || (()=>{})});
              primitive.paneViews()[0].renderer().draw({useMediaCoordinateSpace:fn=>
                fn({context,mediaSize:{width:400,height:200}})});
              return [fills, ...[130, 210, 290].map(x => overlay.bandAt({x, y:100})?.time ?? null)];
            }""")
            assert bands == [2, 120, None, 360]
            assert "PB9 · example" in page.locator(".anchor-card").inner_text()
            assert page.locator(".anchor-exposure").count() == 2
            assert "HYPE WE 0.15× / 0.5×" in page.locator(".anchor-card").inner_text()
            assert page.evaluate("""() => {
              const page = t => ({points:[t,t+60,t+120].map(time=>({time})),strategy:'ema_anchor',has_more:true});
              const old = {...page(0),history_warning:'Offline'};
              const latest = mergeAnchorPages(old,page(60));
              const extended = mergeAnchorPages(page(-180),old,true);
              const refreshed = mergeAnchorPages(extended,page(60));
              const gap = mergeAnchorPages(extended,page(900));
              return [latest.points.length,!!latest.history_warning,refreshed.points.length,gap.points.length];
            }""") == [3, False, 6, 3]
            assert "Buy orders 2 / ≈5" in page.locator(".anchor-card").inner_text()
            assert "TWE 0.25× / 1×" in page.locator(".anchor-card").inner_text()
            assert "Next Buy ≈ 2 HYPE" in page.locator(".anchor-card").inner_text()
            assert page.locator(".do-tf-btn").count() == 11
            for interval in ["1m", "5m", "1w"]:
                if interval != "1m":
                    page.evaluate(f"""Array.from(document.querySelectorAll('.do-tf-btn')).find(b=>b.textContent==='{interval}').click()""")
                page.wait_for_function("document.body.innerText.includes('1.90%')")
                assert page.locator(".anchor-plot canvas").count() > 0
                page.wait_for_function(r"""() => /Visible · B [1-9]\d* · S 1/.test(
                    document.querySelector('.anchor-trade-key')?.textContent)""")
                assert "Buy 96.00" in page.locator(".anchor-card").inner_text()
                page.locator('[aria-label="Band mode"]').select_option("Neutral")
                assert "Buy 97.00" in page.locator(".anchor-card").inner_text()
                page.locator('[aria-label="Band mode"]').select_option("Both")
                assert "Shift -1.00%" in page.locator(".anchor-card").inner_text()
            page.wait_for_function("window.labels.B && window.labels.S")
            page.wait_for_function("document.body.innerText.includes('Start of available history')")
            assert "EMA band 99.00 – 101.00" in page.locator(".anchor-bar .anchor-band-label").inner_text()
            box = page.locator(".anchor-plot").bounding_box()
            # The synthetic chart contains trades on every candle. Scan across
            # the envelope and a marker to verify that both tooltips are reachable.
            for offset in range(5, int(box["height"]), 5):
                page.mouse.move(box["x"] + box["width"]/2, box["y"] + offset)
                if "Upper · Sell reference" in page.locator(".anchor-fills").inner_text():
                    break
            assert "Lower · Buy reference 99.00" in page.locator(".anchor-fills").inner_text()
            page.mouse.move(box["x"] + box["width"]/2, box["y"] + 10)
            page.wait_for_function("document.body.innerText.includes('Buy 2 @ 100')")
            assert "2 fills" in page.locator(".anchor-fills").inner_text()
            assert "prior 1m target 99.5" in page.locator(".anchor-fills").inner_text()
            page.evaluate("window.labels = {}")
            page.mouse.wheel(0, -100)
            page.wait_for_function("window.labels.B && window.labels.S")
            # Simulate a narrow column. The fullscreen canvas must not stretch the cell on exit.
            page.locator(".editor-cell").first.evaluate("cell => cell.style.width = '660px'")
            page.wait_for_function("document.querySelector('.anchor-plot canvas').clientWidth < 660")
            dimensions = """() => ['.editor-cell', '.anchor-card', '.anchor-plot', '.anchor-plot canvas']
                .map(sel => {const node = document.querySelector(sel); return [node.offsetWidth, node.offsetHeight]})"""
            before_fullscreen = page.evaluate(dimensions)
            page.evaluate("window.labels = {}")
            page.locator('[aria-label="Fullscreen"]').click()
            page.wait_for_function("document.querySelector('.anchor-expand').ariaPressed === 'true'")
            page.wait_for_function("document.querySelector('.anchor-card').offsetHeight >= innerHeight")
            page.wait_for_function("window.labels.B && window.labels.S")
            page.locator('[aria-label="Exit fullscreen"]').click()
            page.wait_for_function("document.querySelector('.anchor-expand').ariaPressed === 'false'")
            page.wait_for_function("document.querySelector('.anchor-plot canvas').clientWidth < 660")
            assert page.evaluate(dimensions) == before_fullscreen
            assert page.locator('.anchor-plot a[href*="tradingview"]').count() == 0
            assert page.locator('.anchor-note a[href*="tradingview"]').is_visible()
            # Embedded fullscreen fallback must shrink back after Escape as well.
            page.locator(".anchor-card").evaluate("card => card.requestFullscreen = () => Promise.reject()")
            page.locator('[aria-label="Fullscreen"]').click()
            page.wait_for_function("document.querySelector('.anchor-plot canvas').clientWidth > 660")
            page.locator(".anchor-note").click(position={"x": 3, "y": 3})
            page.keyboard.press("Escape")
            page.wait_for_function("document.querySelector('.anchor-plot canvas').clientWidth < 660")
            assert page.evaluate(dimensions) == before_fullscreen
            assert "HYPEUSDC" in page.locator(".anchor-note").inner_text()
            page.locator('[aria-label="Bot coin"]').select_option("SOL")
            page.wait_for_function("document.querySelector('.anchor-note').textContent.includes('SOL')")
            page.locator('[aria-label="Strategy side"]').select_option("short")
            page.wait_for_function("document.body.innerText.includes('No positions')")
            assert page.locator(".anchor-plot canvas").count() == 0
            config.update(cols=2, dashboard_type_1_2="NONE")
            page.goto("http://localhost/api/dashboard/editor_page?edit=1")
            page.wait_for_function("document.body.innerText.includes('1.90%')")
            page.locator('[aria-label="Strategy instance"]').select_option("second")
            page.wait_for_function("document.querySelector('.anchor-note').textContent.includes('ADA')")
            assert page.locator('[aria-label="Strategy side"]').count() == 0
            assert "long" in page.locator(".anchor-card").inner_text()
            assert "Trailing Martingale" in page.locator(".anchor-strategy").inner_text()
            assert "Buy orders 1 / ≈4" in page.locator(".anchor-card").inner_text()
            assert page.locator(".anchor-exposure").get_attribute("value") == "0.5"
            assert "Next Buy ≈ 4 ADA" in page.locator(".anchor-card").inner_text()
            assert "Entry · Active 98.50" in page.locator(".anchor-card").inner_text()
            assert "Close · Waiting 103.00" in page.locator(".anchor-card").inner_text()
            assert page.locator('[aria-label="Band mode"]').is_hidden()
            scale = page.locator('[aria-label="Trailing price scale"]')
            assert scale.input_value() == "Fit price"
            scale.select_option("Fit all levels")
            page.locator('[aria-label="Strategy instance"]').select_option("grid")
            page.wait_for_function("document.body.innerText.includes('Trailing Grid V7') && document.querySelector('.anchor-note').textContent.includes('ADA')")
            assert scale.is_visible()
            assert "Buy orders 1 / ≈4" in page.locator(".anchor-card").inner_text()
            assert "TWE 1.5× / 3×" in page.locator(".anchor-card").inner_text()
            page.locator('[aria-label="Strategy instance"]').select_option("example")
            page.wait_for_function("document.body.innerText.includes('1.90%')")
            assert scale.is_hidden()
            assert page.locator('[aria-label="Band mode"]').is_visible()
            target = page.locator('.editor-cell[data-row="1"][data-col="2"]')
            header = page.locator(".anchor-card .dt-header strong").bounding_box()
            dest = target.bounding_box()
            page.mouse.move(header["x"] + 10, header["y"] + 6)
            page.mouse.down()
            page.mouse.move(dest["x"] + 50, dest["y"] + 60, steps=12)
            page.mouse.move(dest["x"] + 60, dest["y"] + 60)
            page.mouse.up()
            page.wait_for_function("""document.querySelector('.editor-cell[data-col="2"] .anchor-card')
                ?.innerText.includes('1.90%')""")
            assert target.locator('[aria-label="Strategy instance"]').input_value() == "example"
            assert page.locator('.editor-cell[data-col="1"] .anchor-card').count() == 0
            assert page.locator("#hdr-name").input_value() == "test"
            page.evaluate("""() => {
                window.addEventListener('message', e => {
                    if (e.data.type === 'pbgui_editor_saved') window.savedName = e.data.name;
                });
                window.postMessage({type:'pbgui_trigger_save'}, location.origin);
            }""")
            page.wait_for_function("window.savedName === 'test'")
            assert config["name"] == "test"
            assert config["dashboard_type_1_2"] == "EMA_ANCHOR"
            page.goto("about:blank")
            page.goto("http://localhost/api/dashboard/editor_page?return=1")
            page.wait_for_function("""document.querySelector('.editor-cell[data-col="2"] .anchor-card')
                ?.innerText.includes('1.90%')""")
            page.goto("http://localhost/api/dashboard/editor_page?offline")
            page.wait_for_function("document.body.innerText.includes('Exchange offline')")
            page.evaluate("window.releaseLocal()")
            page.wait_for_function("document.querySelector('.anchor-plot canvas') !== null")
            assert "Local candles · Exchange offline" in page.locator(".anchor-note").inner_text()
            assert page.locator(".anchor-freshness").get_attribute("data-state") == "error"
        finally:
            browser.close()
