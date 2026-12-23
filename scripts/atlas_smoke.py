#!/usr/bin/env python3
"""Headless smoke test of the Atlas (/atlas/), to run before and after a deploy.

    /usr/bin/python3 scripts/atlas_smoke.py https://dev.whgazetteer.org
    /usr/bin/python3 scripts/atlas_smoke.py https://whgazetteer.org --json out.json
    /usr/bin/python3 scripts/atlas_smoke.py https://dev.whgazetteer.org --prove-it-fails
    /usr/bin/python3 scripts/atlas_smoke.py https://dev.whgazetteer.org --bundle static/webpack

Anonymous only. It drives Playwright's own bundled Chromium (never the user's
Chrome, never a visible window) through the scenarios below, each in a fresh
browser context so no check inherits state from another:

  plain          /atlas/ at 1400x900: HTTP 200, Atlas DOM, the app's own
                 readiness flag, the globe is actually rendering (spinning),
                 planned controls are labelled by name, the first-visit tour
                 starts, no page errors.
  beta_gates     the beta-only JSON endpoints answer 403 with the honest
                 message for an anonymous caller; /atlas/status/ (ungated)
                 answers 200 from the same client, as the positive control.
  deeplink_gn    /atlas/?gazetteer=gn opens Places > Explore on GeoNames, the
                 gn marker layer exists, the anonymous place list says "beta
                 feature" WITHOUT asking /atlas/search/ (it would 403, which
                 beta_gates proves; before drop 3 it asked anyway and logged
                 the 403), no console errors at all, and the map settles
                 (loaded + tiles) because Explore stops the spin.
  deeplink_osm   the same for a namespace that is also a base-style source.
  boundary_tier /  place#317: the boundary-level select on a cold load. Auto
  boundary_tier_z10
                 by zoom is on from the start, so the select shows the tier
                 auto chose for the opening zoom (country at 2.5; local at
                 ?z=10), labelled "Auto: …" so it never reads as a choice the
                 visitor made, and the status line proves the tier is really
                 on screen ("N regions here").
  boundary_click place#319: a real mouse click on France at z4. Every boundary
                 source in the style has a FILL layer (the click handlers are
                 attached to fills only; osm/ohm had none 2026-08-07 to
                 2026-10-17), an osm feature is under the cursor (positive
                 control), the click emits boundary-click for it, the region
                 becomes a chip and an overlay, and /atlas/geometry/ is asked
                 for its place_id (403 anonymously; the swap needs `beta`).
  area_info      place#408/#410: in Places mode a click on France opens a popup
                 naming the area and its boundary source with a licence badge;
                 the same click again closes it; "Search inside this area" makes
                 it a chip whose boundary source is stated. Then, after a
                 gazetteer has been explored, Areas mode shows regions again.
  heat_gn        place#326: the GeoNames heat layer over central Europe at z5,
                 isolated (every other layer hidden, opacity 1) and read back
                 from the canvas: it must draw (>= 20% of pixels), must not be
                 at the top colour stop over more than 40% of the canvas (the
                 pre-fix paint: 94.5%), and must show the ramp (mid/low bands
                 >= 20%; pre-fix 3.4%). The anonymous ?gazetteer= deep link
                 builds the layer, so no beta login is needed.
  mobile_375 /   /atlas/ in a touch viewport: no horizontal scroll, no visible
  mobile_768     control off-screen, no tour. Controls must be FOUND for the
                 off-screen check to mean anything.
  places_typing  switch to Places and type: the text stays (tour marked seen,
                 so the mode switch is tested on its own); a tour started by
                 hand gives the text and mode back when closed (place#320).
                 Also the tooltip-over-sibling defect, place#321.
  first_visit /  the same two actions with NOTHING in localStorage, as a new
  first_visit_link
                 visitor: the tour auto-starts 1.5 s after boot and must not
                 reset the search bar or the deep link (place#320).

Scenarios that test something other than first-visit behaviour mark the tour
as seen and the welcome panel as dismissed, so the tour cannot reset state
under them.

Readiness. The harness waits on window.__whgAtlas.booted, which atlas.js sets as
the last statement of its boot when the debug gate is on. The gate is enabled by
an injected localStorage value, not ?debug, because the page rewrites its own
URL with replaceState. MapLibre's map.loaded()/idle is deliberately NOT the
signal: on a plain load the globe spins until the first interaction, so the map
never reports idle on a perfectly healthy page (measured 2026-10-09: stopping
the spin made loaded() true within 1.6 s).

--legacy-ready accepts, as a labelled second-best, "map instance present, style
loaded, loading overlay cleared" when the deployed bundle predates the flag.
Each such pass is marked LEGACY in the output. Drop that switch once every
target carries the flag.

Prove it can fail. --prove-it-fails points every page scenario at a page with
no map on it (data: URL) and every API check at a path that cannot answer, and
requires EVERY check to fail; it exits non-zero naming any check that passed.
--prove-it-fails=home does the same against the site's own home page, a live
healthy page that is not the Atlas, where only boot.http_200 may pass.

Beta-only checks. Nothing here can log in (ORCiD). --storage-state FILE takes a
Playwright storage-state JSON exported from a logged-in beta session and runs
the `beta` scenario with it. Untested at the time of writing; it is a hook.

Exit codes: 0 all checks pass (known failures excepted), 1 a check failed,
2 the harness could not run (Playwright missing, target unreachable).

Playwright is a development instrument, not a project dependency: it is a
--user install for /usr/bin/python3 on the development machine and is kept out
of requirements.txt on purpose. Never run this against a target where it could
create content: it only ever reads.
"""
import argparse
import json
import os
import re
import sys
import time
from datetime import datetime, timezone

try:
    from playwright.sync_api import sync_playwright
except ImportError:  # pragma: no cover
    sys.stderr.write(
        "playwright is not importable from this interpreter (%s).\n"
        "It is a --user install for /usr/bin/python3; run with that, or\n"
        "  /usr/bin/python3 -m pip install --user playwright && /usr/bin/python3 -m playwright install chromium\n"
        % sys.executable)
    sys.exit(2)

# Software-GL flags. Measured elsewhere as not load-bearing on this machine's
# bundled Chromium (it already reports a SwiftShader ANGLE backend without
# them), kept as insurance against another build. --no-gl-flags re-measures.
GL_FLAGS = ["--enable-unsafe-swiftshader", "--use-gl=angle", "--use-angle=swiftshader"]

# Debug gate on (exposes window.heroMapInstance and the readiness flag).
INIT_DEBUG = "try { localStorage.setItem('whg.debug', '1'); } catch (e) {}"
# ...plus the tour marked seen and the welcome panel dismissed: a returning
# visitor. First-visit scenarios use INIT_DEBUG alone.
INIT_QUIET = INIT_DEBUG + ("try { localStorage.setItem('whg_atlas_tour_seen', 'true');"
                           " localStorage.setItem('whg_atlas_welcome_dismissed', 'true'); } catch (e) {}")

BETA_MESSAGE_JSON = "beta access required"
BETA_MESSAGE_DOM = "This is a beta feature"
NO_MAP_PAGE = "data:text/html,<title>no map here</title><p>no map here</p>"

# Checks that fail on purpose until the named issue is fixed. They are run and
# reported; they do not affect the exit code. When one PASSES the run says so,
# which is the cue to remove it from this table.
KNOWN_FAILURES = {
    # Empty since drop 3: #320 and #321 are fixed and live (their three checks
    # XPASSed against dev on 2026-10-09 and were removed).
}


class Results:
    def __init__(self):
        self.rows = []

    def add(self, scenario, name, ok, detail="", **extra):
        key = f"{scenario}.{name}"
        row = {"check": key, "ok": bool(ok), "detail": detail}
        if key in KNOWN_FAILURES:
            row["known_failure"] = KNOWN_FAILURES[key]
        row.update(extra)
        self.rows.append(row)
        if ok and "known_failure" in row:
            tag = "XPASS"
        elif ok:
            tag = "LEGACY" if extra.get("legacy") else "ok"
        elif "known_failure" in row:
            tag = "KNOWN"
        else:
            tag = "FAIL"
        print(f"  {tag:6s} {key:44s} {detail}")
        return bool(ok)


# ── Page helpers ─────────────────────────────────────────────────────────────

def attach_listeners(page):
    state = {"pageerrors": [], "console": [], "responses": []}
    page.on("pageerror", lambda e: state["pageerrors"].append(str(e)[:300]))
    page.on("console", lambda m: m.type == "error" and state["console"].append(m.text[:300]))
    page.on("response", lambda r: state["responses"].append((r.url, r.status)))
    return state


READY_STATE_JS = """() => {
    const m = window.heroMapInstance;
    const ov = document.getElementById('map_loading_overlay');
    const ld = document.getElementById('atlas_loading');
    return {
        flag: (typeof window.__whgAtlas === 'object' && window.__whgAtlas) ? window.__whgAtlas : null,
        hasMap: !!m,
        styleLoaded: !!(m && m.isStyleLoaded()),
        overlayCleared: !ov || ov.style.display === 'none' || ov.classList.contains('fade-out'),
        loadingHidden: !ld || ld.style.display === 'none',
        hidden: document.hidden,
        progress: (ov ? ov.className : '-') + '|' + (m ? m.getStyle().layers.length + ' layers' : 'no map'),
    };
}"""


def wait_ready(page, budget_s, legacy_ok):
    """Wait for the Atlas's own flag. Returns (ok, detail, extra)."""
    t0 = time.monotonic()
    first = last = None
    while True:
        try:
            st = page.evaluate(READY_STATE_JS)
        except Exception as e:  # navigation or a dead page
            st = {"flag": None, "hasMap": False, "styleLoaded": False, "overlayCleared": False,
                  "loadingHidden": False, "hidden": None, "progress": f"evaluate failed: {str(e)[:80]}"}
        if first is None:
            first = st["progress"]
        last = st["progress"]
        elapsed = time.monotonic() - t0
        flag = st["flag"]
        if flag is not None:
            if flag.get("booted"):
                return True, f"booted at {flag.get('t')} ms (page clock), {elapsed:.1f}s", {"elapsed": round(elapsed, 1)}
            return False, f"boot FAILED: {flag.get('error')!r} after {elapsed:.1f}s", {"elapsed": round(elapsed, 1)}
        if legacy_ok and st["hasMap"] and st["styleLoaded"] and st["overlayCleared"]:
            return True, (f"LEGACY signal (no window.__whgAtlas on this bundle): map present, style loaded, "
                          f"overlay cleared, {elapsed:.1f}s"), {"elapsed": round(elapsed, 1), "legacy": True}
        if elapsed >= budget_s:
            over = elapsed - budget_s
            diag = {k: st[k] for k in ("hasMap", "styleLoaded", "overlayCleared", "loadingHidden", "hidden")}
            moved = "progress moved" if first != last else "progress did NOT move"
            detail = (f"timeout {budget_s}s ({moved}: {first!r} -> {last!r}); {json.dumps(diag)}"
                      + (f"; overshoot {over:.1f}s" if over > 1 else ""))
            return False, detail, {"elapsed": round(elapsed, 1), "overshoot": round(over, 1)}
        page.wait_for_timeout(250)


def bounded_wait(page, js, budget_s):
    """page.wait_for_function with the timeout reported as a result, not raised."""
    t0 = time.monotonic()
    try:
        page.wait_for_function(js, timeout=budget_s * 1000)
        return True, time.monotonic() - t0
    except Exception:
        return False, time.monotonic() - t0


def unexpected_console(state, allow):
    return [c for c in state["console"] if not any(p.search(c) for p in allow)]


def new_context(browser, opts, first_visit=False, **kw):
    ctx = browser.new_context(**kw)
    ctx.add_init_script(INIT_DEBUG if first_visit else INIT_QUIET)
    if opts.bundle:
        # A file: just atlas.bundle.js. A directory (webpack's output path):
        # atlas.bundle.js and atlas.bundle.css, so a CSS fix is exercised too,
        # and whg_maplibre.bundle.js/.css (the map layer code, place#326)
        # when the directory has them.
        files = ([("atlas.bundle.js", "application/javascript", opts.bundle)] if os.path.isfile(opts.bundle) else
                 [(name, ctype, os.path.join(opts.bundle, name))
                  for name, ctype in (("atlas.bundle.js", "application/javascript"), ("atlas.bundle.css", "text/css"),
                                      ("whg_maplibre.bundle.js", "application/javascript"), ("whg_maplibre.bundle.css", "text/css"))
                  if os.path.isfile(os.path.join(opts.bundle, name)) or name.startswith("atlas.")])
        def serve(body, ctype):
            # Playwright calls the handler as (route, request); bind by closure.
            return lambda route, request=None: route.fulfill(status=200, content_type=ctype, body=body)
        for name, ctype, path in files:
            ctx.route(f"**/static/webpack/{name}*", serve(open(path, "rb").read(), ctype))
    return ctx


def open_page(ctx, url, state_holder):
    page = ctx.new_page()
    st = attach_listeners(page)
    state_holder.update(st)
    try:
        resp = page.goto(url, wait_until="domcontentloaded")
        status = resp.status if resp else None
    except Exception as e:
        status = f"goto failed: {str(e)[:100]}"
    return page, status


def snapshot(page, opts, name):
    if opts.shots:
        try:
            page.screenshot(path=f"{opts.shots}/{name}.png")
        except Exception:
            pass


ATLAS_DOM_JS = """() => ({
    search: !!document.getElementById('atlas_search_input'),
    toggle: !!document.querySelector('.search-mode-toggle .btn[data-search-mode="toponyms"]'),
})"""

# The bundles are appended by base_webpack's deferred loader AFTER
# domcontentloaded, so the version is read once the page has booted.
BUNDLE_VERSION_JS = """() => [...document.scripts].map(s => s.src).filter(s => /atlas\\.bundle\\.js/.test(s))
    .map(s => (s.match(/[?&]v=([^&]+)/) || [, '?'])[1])[0] || null"""


def check_boot(R, S, page, status, opts):
    R.add(S, "http_200", status == 200, f"status {status}")
    dom = page.evaluate(ATLAS_DOM_JS)
    R.add(S, "atlas_dom", dom["search"] and dom["toggle"], f"search input {dom['search']}, mode toggle {dom['toggle']}")
    ok, detail, extra = wait_ready(page, opts.ready_timeout, opts.legacy_ready)
    v = page.evaluate(BUNDLE_VERSION_JS)
    R.add(S, "ready_flag", ok, f"{detail}; atlas bundle v={v}" + (" (served from --bundle)" if opts.bundle else ""), bundle_v=v, **extra)
    return ok


# ── Scenarios ────────────────────────────────────────────────────────────────

def scenario_plain(browser, R, opts, url_for):
    S = "plain"
    ctx = new_context(browser, opts, first_visit=True, viewport={"width": 1400, "height": 900})
    state = {}
    page, status = open_page(ctx, url_for("/atlas/"), state)
    try:
        booted = check_boot(R, S, page, status, opts)

        # The map is RENDERING, not just instantiated: on a plain load the globe
        # spins (centre longitude moves) and MapLibre emits render events.
        spin = page.evaluate("""() => new Promise(res => {
            const m = window.heroMapInstance; if (!m) return res({hasMap: false});
            let renders = 0; const h = () => renders++; m.on('render', h);
            const lng0 = m.getCenter().lng;
            setTimeout(() => { m.off('render', h); res({hasMap: true, renders, dlng: Math.abs(m.getCenter().lng - lng0)}); }, 1500);
        })""")
        R.add(S, "map_renders_and_spins", spin.get("hasMap") and spin["renders"] > 0 and spin["dlng"] > 0.05,
              f"{spin.get('renders', 0)} renders in 1.5s, centre moved {spin.get('dlng', 0):.2f} deg" if spin.get("hasMap") else "no map instance")

        planned = page.evaluate("""() => [...document.querySelectorAll('.gaz-planned[aria-disabled="true"]')]
            .map(b => ({pill: b.dataset.gazTypePill, tag: (b.querySelector('.whg-planned-tag') || {}).textContent || ''}))""")
        by_pill = {p["pill"]: p["tag"].strip().lower() for p in planned}
        R.add(S, "planned_controls_labelled",
              by_pill.get("itinerary") == "planned" and by_pill.get("network") == "planned",
              f"itinerary={by_pill.get('itinerary')!r} network={by_pill.get('network')!r} (by name, {len(planned)} aria-disabled pills)")

        ok, secs = bounded_wait(page, "!!document.querySelector('.driver-popover')", opts.tour_timeout)
        R.add(S, "tour_autostarts_desktop", ok, f"driver.js popover {'appeared' if ok else 'absent'} after {secs:.1f}s "
              "(positive control for the mobile no-tour checks)")

        unexpected = unexpected_console(state, [])
        R.add(S, "no_page_errors", booted and not state["pageerrors"] and not unexpected,
              f"booted {booted}; {len(state['pageerrors'])} page errors, {len(unexpected)} console errors"
              + (": " + "; ".join((state["pageerrors"] + unexpected)[:3]) if (state["pageerrors"] or unexpected) else ""))
        snapshot(page, opts, S)
    finally:
        ctx.close()


def scenario_beta_gates(browser, R, opts, url_for):
    S = "beta_gates"
    ctx = new_context(browser, opts)
    try:
        req = ctx.request
        for name, path in (("search", "/atlas/search/?q=smoke"),
                           ("place", "/atlas/place/?id=gn:2643743"),
                           ("boundaries", "/atlas/boundaries/?q=smoke")):
            url = url_for(path, api=True)
            try:
                r = req.get(url, timeout=20000)
                status = r.status
                try:
                    body = r.json()
                except Exception:
                    body = {"_text": r.text()[:80]}
            except Exception as e:
                status, body = f"request failed: {str(e)[:80]}", {}
            msg = body.get("error") if isinstance(body, dict) else None
            R.add(S, f"{name}_403_honest", status == 403 and msg == BETA_MESSAGE_JSON,
                  f"{path.split('?')[0]} -> {status}, error={msg!r}")
        url = url_for("/atlas/status/", api=True)
        try:
            r = req.get(url, timeout=20000)
            status = r.status
            is_json = isinstance(r.json(), dict)
        except Exception as e:
            status, is_json = f"request failed: {str(e)[:80]}", False
        R.add(S, "status_ungated_200", status == 200 and is_json,
              f"/atlas/status/ -> {status}, json={is_json} (same anonymous client reaches an ungated endpoint)")
    finally:
        ctx.close()


DEEPLINK_JS = """(ns) => {
    const m = window.heroMapInstance;
    const heading = document.querySelector('#atlas_placelists_view .placelist-title, .placelist-title');
    return {
        placesActive: !!document.querySelector('.search-mode-toggle .btn[data-search-mode="toponyms"].active'),
        modeClass: (document.getElementById('floating_search') || {}).className || '',
        exploreActive: !!document.querySelector('#gazetteers_offcanvas .gazetteer-mode-toggle .btn[data-gazetteer-mode="explore"].active'),
        checked: [...document.querySelectorAll('#gazetteers_offcanvas .authority-cb:checked')].map(e => e.value + ':' + e.type),
        layer: !!(m && m.getLayer(ns + '_circle')),
        heading: heading ? heading.textContent.trim() : null,
        betaText: document.body.textContent.includes(%r),
        url: location.href,
    };
}""" % BETA_MESSAGE_DOM


def scenario_deeplink(browser, R, opts, url_for, ns, heading_expected, expect_layer, expect_settle):
    S = f"deeplink_{ns}"
    ctx = new_context(browser, opts, viewport={"width": 1400, "height": 900})
    state = {}
    page, status = open_page(ctx, url_for(f"/atlas/?gazetteer={ns}"), state)
    try:
        booted = check_boot(R, S, page, status, opts)
        # The deep-link handler polls (<=2 s) for the radio, then opens the Place
        # List. Since drop 3 the anonymous list shows its beta text at once
        # (no request), so that text no longer proves the Explore flow has run
        # to the end; the gazetteer's marker layer, added by the same radio
        # change, is waited for separately where one is expected.
        ok, secs = bounded_wait(page, "document.body.textContent.includes(%r)" % BETA_MESSAGE_DOM, 30)
        _, layer_secs = (bounded_wait(page, f"window.heroMapInstance && !!window.heroMapInstance.getLayer('{ns}_circle')", 30)
                                if expect_layer else (None, 0))
        d = page.evaluate(DEEPLINK_JS, ns)
        R.add(S, "places_mode_active", d["placesActive"] and "mode-toponyms" in d["modeClass"], f"mode class {d['modeClass']!r}")
        R.add(S, "explore_tab_active", d["exploreActive"], "Explore tab active" if d["exploreActive"] else "Explore tab NOT active")
        R.add(S, "gazetteer_radio_checked", d["checked"] == [f"{ns}:radio"], f"checked inputs {d['checked']}")
        R.add(S, "placelist_heading", bool(d["heading"]) and heading_expected in d["heading"], f"heading {d['heading']!r}")
        if expect_layer:
            R.add(S, "marker_layer_present", d["layer"], f"map.getLayer('{ns}_circle') -> {d['layer']} after {layer_secs:.1f}s")
        R.add(S, "placelist_honest_beta_message", ok and d["betaText"],
              f"DOM says {BETA_MESSAGE_DOM!r}: {d['betaText']} after {secs:.1f}s")
        # The beta notice says what the beta is for and offers NO way to ask for access
        # (contact-form requests for gated data, 2026-10-19). The absence only counts
        # beside the presence of the wording, in the same call.
        n = page.evaluate("({text: document.body.textContent.includes('invited beta testers'),"
                          " links: document.querySelectorAll('.atlas-beta-request').length})")
        R.add(S, "beta_notice_has_no_request_link", ok and n["text"] and n["links"] == 0,
              f"'invited beta testers' in DOM: {n['text']}; .atlas-beta-request links: {n['links']}")
        # The list must not ASK: an anonymous caller gets a 403 from
        # /atlas/search/ (beta_gates.search_403_honest proves that), and until
        # drop 3 the list asked anyway and logged the 403 on every deep link.
        # "No request" is an absence, so it only counts beside the beta text
        # being up and other responses having been recorded by the listener.
        asked = [u for (u, s) in state["responses"] if "/atlas/search/" in u]
        R.add(S, "placelist_no_gated_request", ok and d["betaText"] and not asked and len(state["responses"]) > 0,
              f"/atlas/search/ asked {len(asked)}x (of {len(state['responses'])} responses recorded)")
        R.add(S, "url_keeps_gazetteer", f"gazetteer={ns}" in d["url"], d["url"][-60:])
        if expect_settle:
            ok, secs = bounded_wait(page, "window.heroMapInstance && window.heroMapInstance.loaded() && window.heroMapInstance.areTilesLoaded()",
                                    opts.settle_timeout)
            R.add(S, "map_settles", ok, f"loaded() && areTilesLoaded() {'after' if ok else 'NOT within'} {secs:.1f}s "
                  "(Explore stops the globe spin, so settling is expected here)")
        unexpected = unexpected_console(state, [])
        R.add(S, "no_page_errors", booted and not state["pageerrors"] and not unexpected,
              f"booted {booted}; {len(state['pageerrors'])} page errors, {len(unexpected)} console errors"
              + (": " + "; ".join((state["pageerrors"] + unexpected)[:3]) if (state["pageerrors"] or unexpected) else ""))
        snapshot(page, opts, S)
    finally:
        ctx.close()


TIER_JS = """() => {
    const m = window.heroMapInstance;
    const sel = document.getElementById('boundary_level_select');
    const auto = document.getElementById('admin_auto_zoom');
    const st = document.getElementById('boundary_level_status');
    return {
        zoom: m ? +m.getZoom().toFixed(2) : null,
        value: sel ? sel.value : null,
        label: sel ? sel.options[sel.selectedIndex].textContent.trim() : null,
        auto: auto ? auto.checked : null,
        status: st ? st.textContent.trim() : null,
    };
}"""

# The tier auto-by-zoom must choose for each opening zoom, and the option text
# it must show (place#317): the "Auto: " prefix is the whole point.
BOUNDARY_TIER_CASES = (
    ("boundary_tier", "/atlas/", 2.5, "country", "Auto: Country (2)"),
    ("boundary_tier_z10", "/atlas/?z=10", 10, "local", "Auto: Municipality / locality (7–11)"),
)


# place#326: the gazetteer heat layer read back from the WebGL canvas with
# every other layer hidden and heatmap-opacity forced to 1, so each pixel is a
# point on the colour ramp. `sat` = the top stop rgb(224,64,64) opaque; `hi`
# orange..red (density 0.8-1); `mid` green/yellow (0.4-0.8); `low` blue or
# fading in. drawImage inside the `render` callback reads the buffer before
# the frame is handed over (the canvas is not preserveDrawingBuffer).
HEAT_ISOLATE_JS = """({layerId, center, zoom}) => {
    const m = window.heroMapInstance;
    for (const l of m.getStyle().layers) if (l.id !== layerId) m.setLayoutProperty(l.id, 'visibility', 'none');
    m.setLayoutProperty(layerId, 'visibility', 'visible');
    m.setPaintProperty(layerId, 'heatmap-opacity', 1);
    m.jumpTo({center, zoom});
    return m.getStyle().layers.filter(l => (m.getLayoutProperty(l.id, 'visibility') || 'visible') !== 'none').length;
}"""
HEAT_MEASURE_JS = """() => new Promise(res => {
    const m = window.heroMapInstance; const c = m.getCanvas();
    m.once('render', () => {
        const w = c.width, h = c.height;
        const cv = document.createElement('canvas'); cv.width = w; cv.height = h;
        const ctx = cv.getContext('2d'); ctx.drawImage(c, 0, 0);
        const d = ctx.getImageData(0, 0, w, h).data;
        let sat = 0, heated = 0, hi = 0, mid = 0, low = 0;
        for (let i = 0; i < d.length; i += 4) {
            const a = d[i + 3]; if (a < 25) continue; heated++;
            const r = d[i], g = d[i + 1], b = d[i + 2];
            if (a >= 250 && Math.abs(r - 224) <= 4 && Math.abs(g - 64) <= 4 && Math.abs(b - 64) <= 4) sat++;
            else if (a >= 250 && r >= 224 && g < 170) hi++;
            else if (a >= 250 && r >= 120 && g >= 170) mid++;
            else low++;
        }
        res({total: w * h, w, h, heated, sat, hi, mid, low, zoom: +m.getZoom().toFixed(2)});
    });
    m.triggerRepaint();
})"""

# gn over central Europe at z5 (the dense case of place#326). Measured on the
# canvas (978x788 px at a 1400x900 viewport, 2026-10-10): the pre-fix paint
# put 94.5% of it at the top stop with 3.4% in the mid/low bands; the
# normalised paint 16.6% and 62%. The limits leave room for a retune, not for
# a return to solid red.
HEAT_CASE = ("gn", [10, 48], 5)
HEAT_MAX_SATURATED = 0.40    # share of canvas pixels at the top stop
HEAT_MIN_GRADIENT = 0.20     # share of canvas pixels in the mid or low bands
HEAT_MIN_HEATED = 0.20       # positive control: the layer drew at all


def scenario_heat(browser, R, opts, url_for):
    """place#326: the gazetteer heat layer must be a density FIELD on a dense
    gazetteer, not solid red over all land. The layer is isolated and read back
    pixel by pixel; the share that drew at all is the positive control, so a
    layer that never rendered cannot pass the saturation check by absence."""
    ns, center, zoom = HEAT_CASE
    S = f"heat_{ns}"
    ctx = new_context(browser, opts, viewport={"width": 1400, "height": 900})
    state = {}
    page, status = open_page(ctx, url_for(f"/atlas/?gazetteer={ns}"), state)
    try:
        booted = check_boot(R, S, page, status, opts)
        have, secs = bounded_wait(page, f"window.heroMapInstance && !!window.heroMapInstance.getLayer('{ns}_heat')", 30)
        R.add(S, "heat_layer_present", have, f"map.getLayer('{ns}_heat') -> {have} after {secs:.1f}s")
        m = None
        if have:
            visible = page.evaluate(HEAT_ISOLATE_JS, {"layerId": f"{ns}_heat", "center": center, "zoom": zoom})
            settled, ssecs = bounded_wait(page, "window.heroMapInstance.loaded() && window.heroMapInstance.areTilesLoaded()",
                                          opts.settle_timeout)
            page.wait_for_timeout(800)
            m = page.evaluate(HEAT_MEASURE_JS)
            m["visible_layers"] = visible
            m["settled"] = settled
        tot = max(1, (m or {}).get("total", 0))
        share = lambda k: (m or {}).get(k, 0) / tot
        where = f"{ns} at {center} z{zoom}"
        drew = bool(m) and m["settled"] and share("heated") >= HEAT_MIN_HEATED
        R.add(S, "heat_renders", drew,
              (f"{where}: {m['heated']:,} of {m['total']:,} canvas px heated ({100 * share('heated'):.1f}%, need >= {100 * HEAT_MIN_HEATED:.0f}%), "
               f"{m['visible_layers']} layer visible, settled {m['settled']}, zoom {m['zoom']}") if m else "no measurement (no heat layer)")
        R.add(S, "heat_not_saturated", drew and share("sat") <= HEAT_MAX_SATURATED,
              (f"{m['sat']:,} of {m['total']:,} px at the top stop ({100 * share('sat'):.1f}%, limit {100 * HEAT_MAX_SATURATED:.0f}%); "
               f"of heated px {100 * m['sat'] / max(1, m['heated']):.1f}%") if m else "no measurement")
        R.add(S, "heat_has_gradient", drew and share("mid") + share("low") >= HEAT_MIN_GRADIENT,
              (f"mid+low bands {m['mid'] + m['low']:,} px ({100 * (share('mid') + share('low')):.1f}%, need >= {100 * HEAT_MIN_GRADIENT:.0f}%); "
               f"bands sat {100 * share('sat'):.1f}% hi {100 * share('hi'):.1f}% mid {100 * share('mid'):.1f}% low {100 * share('low'):.1f}%") if m else "no measurement",
              **({"bands": {k: m[k] for k in ("total", "heated", "sat", "hi", "mid", "low")}} if m else {}))
        unexpected = unexpected_console(state, [])
        R.add(S, "no_page_errors", booted and not state["pageerrors"] and not unexpected,
              f"booted {booted}; {len(state['pageerrors'])} page errors, {len(unexpected)} console errors"
              + (": " + "; ".join((state["pageerrors"] + unexpected)[:3]) if (state["pageerrors"] or unexpected) else ""))
        snapshot(page, opts, S)
    finally:
        ctx.close()


def scenario_boundary_tier(browser, R, opts, url_for):
    """place#317: on a cold load the boundary-level select is written by
    auto-by-zoom before the visitor touches anything (country at the opening
    zoom 2.5; "local" when a ?z= deep link opens at 10). That is intended, so
    the select must SAY it was automatic. Returning-visitor context: the tour
    is not what is under test here."""
    for S, path, zoom, tier, label in BOUNDARY_TIER_CASES:
        ctx = new_context(browser, opts, viewport={"width": 1400, "height": 900})
        state = {}
        page, status = open_page(ctx, url_for(path), state)
        try:
            booted = check_boot(R, S, page, status, opts)
            # A ?z= deep link applies 1.4 s after boot, by which time the
            # opening zoom's tier (country, "212 regions here") is already up,
            # so waiting for "any tier with a status" returns on the WRONG
            # view. Wait for the expected tier itself (the select flips and the
            # status is rewritten in the same call), with the status line as
            # the positive control that the tier is really on screen; on a
            # bundle without the re-pick this times out and the check fails.
            ok, secs = bounded_wait(page, """(() => {
                const m = window.heroMapInstance;
                const s = document.getElementById('boundary_level_select');
                const st = document.getElementById('boundary_level_status');
                return !!(m && Math.abs(m.getZoom() - %s) < 0.01 && s && s.value === %r
                          && st && /regions here/.test(st.textContent));
            })()""" % (zoom, tier), 20)
            t = page.evaluate(TIER_JS)
            R.add(S, "auto_tier_for_opening_zoom", booted and t["auto"] is True and t["zoom"] == zoom and t["value"] == tier,
                  f"zoom {t['zoom']}, Auto by zoom {t['auto']}, select {t['value']!r} (want {tier!r}) after {secs:.1f}s")
            R.add(S, "auto_tier_labelled_auto",
                  booted and ok and t["label"] == label and bool(re.search(r"\d+ regions here", t["status"] or "")),
                  f"option text {t['label']!r} (want {label!r}); status {t['status']!r}")
            if S == "boundary_tier":
                # The converse: a tier the VISITOR picks is theirs, so it must
                # not be stamped "Auto: " (auto is switched off by the pick) —
                # and the auto-chosen label must have been there to lose.
                page.evaluate("""() => { const s = document.getElementById('boundary_level_select');
                    s.value = 'state'; s.dispatchEvent(new Event('change')); }""")
                page.wait_for_timeout(300)
                u = page.evaluate(TIER_JS)
                R.add(S, "manual_pick_not_labelled_auto",
                      ok and t["label"].startswith("Auto: ") and u["value"] == "state"
                      and u["label"] == "State / province (3–4)" and u["auto"] is False,
                      f"after picking 'state' by hand: option text {u['label']!r}, Auto by zoom {u['auto']} "
                      f"(was {t['label']!r})")
            snapshot(page, opts, S)
        finally:
            ctx.close()


# place#319: clicking a boundary needs a FILL layer for its source. heroMap
# attaches the hover and click handlers to the first fill layer of each
# boundary source-layer only. A style with outlines alone draws the regions
# and silently ignores the click: osm/ohm from 2026-08-07 (tileboss f6c60d6)
# until 47b277c.
BOUNDARY_SOURCE_LAYERS = ["osm", "ohm", "osm_misc", "po", "clio", "nl"]
CLICK_TARGET = {"lnglat": [2.5, 46.5], "zoom": 4, "fill": "osm-fill", "ns": "osm"}   # central France

FILLS_JS = """(sls) => {
    const m = window.heroMapInstance; if (!m) return null;
    const out = {};
    for (const l of m.getStyle().layers) {
        const sl = l['source-layer']; if (!sls.includes(sl)) continue;
        (out[sl] ||= {any: false, fill: null}).any = true;
        if (l.type === 'fill' && !out[sl].fill) out[sl].fill = l.id;
    }
    return out;
}"""

CLICK_PREP_JS = """(t) => {
    const m = window.heroMapInstance; if (!m) return null;
    window.__smokeClicks = [];
    document.addEventListener('boundary-click', e => window.__smokeClicks.push(
        {place_id: e.detail && e.detail.place_id, name: e.detail && e.detail.name}));
    const p = m.project(t.lnglat);
    const r = m.getCanvas().getBoundingClientRect();
    const f = m.queryRenderedFeatures([p.x, p.y], {layers: m.getLayer(t.fill) ? [t.fill] : []})[0];
    return {x: r.left + p.x, y: r.top + p.y, fillVisible: !!m.getLayer(t.fill) && m.getLayoutProperty(t.fill, 'visibility') === 'visible',
            under: f ? {place_id: f.properties.place_id || null, name: f.properties.name || null, type: f.geometry.type} : null};
}"""

CLICK_RESULT_JS = """() => {
    const m = window.heroMapInstance;
    // serialize(), not the private _data (its shape differs between MapLibre 5.3.1 and 5.24)
    const src = m && m.getSource('filter-overlay');
    const ov = src && src.serialize().data;
    return {
        clicks: window.__smokeClicks || [],
        chips: [...document.querySelectorAll('.filter-chip[data-region-id]')].map(e => e.dataset.regionId),
        overlay: ov && ov.features ? ov.features.length : 0,
    };
}"""


def scenario_boundary_click(browser, R, opts, url_for):
    """place#319: a real mouse click on an OSM country selects it. Anonymous, so
    /atlas/geometry/ answers 403 (beta) and the selection keeps the tile
    outline. The check is that the click is wired end to end: the style has a
    fill for every boundary source, a feature is under the cursor (positive
    control: without it a missed click proves nothing), the click emits
    boundary-click for that feature, the region becomes a chip and an overlay,
    and the exact-geometry request is made for its place_id. The exact swap
    itself needs a beta session (scenario `beta`)."""
    S = "boundary_click"
    ctx = new_context(browser, opts, viewport={"width": 1400, "height": 900})
    state = {}
    page, status = open_page(ctx, url_for("/atlas/"), state)
    try:
        booted = check_boot(R, S, page, status, opts)
        fills = page.evaluate(FILLS_JS, BOUNDARY_SOURCE_LAYERS) if booted else None
        present = sorted(fills or {})
        missing = [sl for sl in present if not fills[sl]["fill"]]
        R.add(S, "fill_layer_per_source", booted and "osm" in present and "ohm" in present and not missing,
              f"boundary sources in style {present}; without a fill layer: {missing or 'none'}")

        t = CLICK_TARGET
        if booted:
            # A zoom change stops the globe spin (heroMap._wireSpinStop), so the
            # target stays where it was projected.
            # Wait for the idle AFTER the jump: loaded() is still true from the
            # old view for a moment, so polling it alone returns before the new
            # tiles are even asked for.
            page.evaluate("""(t) => new Promise(res => { const m = window.heroMapInstance;
                m.once('idle', () => res(true)); m.jumpTo({center: t.lnglat, zoom: t.zoom});
                setTimeout(() => res(false), 30000); })""", t)
        settled, ssecs = bounded_wait(page, """(() => { const m = window.heroMapInstance;
            const st = document.getElementById('boundary_level_status');
            return !!(m && Math.abs(m.getZoom() - %s) < 0.01 && m.loaded() && m.areTilesLoaded()
                      && st && /regions here/.test(st.textContent)); })()""" % t["zoom"],
                                      opts.settle_timeout if booted else 1)
        prep = page.evaluate(CLICK_PREP_JS, t) if booted else None
        under = (prep or {}).get("under") or {}
        pid = under.get("place_id") or ""
        R.add(S, "feature_under_cursor", settled and bool(prep and prep["fillVisible"]) and pid.startswith(t["ns"] + ":"),
              f"settled {settled} after {ssecs:.1f}s; {t['fill']} visible {bool(prep and prep['fillVisible'])}; "
              f"under {t['lnglat']}: {under or None}")

        if prep:
            page.mouse.click(prep["x"], prep["y"])
        selected, csecs = bounded_wait(page, """(() => { const c = window.__smokeClicks || [];
            return c.length > 0 && document.querySelectorAll('.filter-chip[data-region-id]').length > 0; })()""",
                                       15 if prep else 1)
        res = page.evaluate(CLICK_RESULT_JS) if prep else {"clicks": [], "chips": [], "overlay": 0}
        got = (res["clicks"] or [{}])[-1].get("place_id")
        R.add(S, "click_selects_region",
              bool(pid) and selected and got == pid and any(pid in c for c in res["chips"]) and res["overlay"] >= 1,
              f"boundary-click {res['clicks'][-1:] or 'none'} (want {pid or '?'}); chips {res['chips']}; "
              f"overlay features {res['overlay']}; after {csecs:.1f}s")

        want = "/atlas/geometry/?id=" + pid.replace(":", "%3A")
        t0 = time.monotonic()
        hit = None
        while pid and time.monotonic() - t0 < 20 and hit is None:
            hit = next(((u, s) for u, s in state["responses"] if want in u), None)
            if hit is None:
                page.wait_for_timeout(250)
        R.add(S, "exact_geometry_requested", bool(pid) and hit is not None and hit[1] in (200, 403),
              f"{want if pid else '(no target)'} -> {hit[1] if hit else 'never asked'} (403 expected anonymously)")
        stray = unexpected_console(state, [re.compile(r"status of 403")])
        R.add(S, "no_page_errors", booted and not state["pageerrors"] and not stray,
              f"page errors {state['pageerrors'][:2] or 'none'}; console errors {stray[:2] or 'none'}")
        snapshot(page, opts, S)
    finally:
        ctx.close()


AREA_INFO_JS = """() => {
    const one = (root, s) => { const e = root && root.querySelector(s); return e ? e.textContent.trim() : ''; };
    const pop = document.querySelector('.whg-area-popup'), line = document.querySelector('#selection_chips .area-source-line');
    return {
        popup: !!pop, title: one(pop, '.area-popup-title'),
        source: one(pop, '.area-source-name'), licence: one(pop, '.whg-licence-code'),
        chips: document.querySelectorAll('.filter-chip[data-region-id]').length,
        chipSource: one(line, '.area-source-name'), chipLicence: one(line, '.whg-licence-code'),
    };
}"""


def scenario_area_info(browser, R, opts, url_for):
    S = "area_info"
    ctx = new_context(browser, opts, viewport={"width": 1400, "height": 900})
    state = {}
    page, status = open_page(ctx, url_for("/atlas/?panel=gazetteers&gmode=filter"), state)
    try:
        booted = check_boot(R, S, page, status, opts)
        t = CLICK_TARGET
        prep = None
        if booted:
            page.wait_for_timeout(500)   # the panel deep link acts 50 ms after boot
            page.evaluate("""(t) => new Promise(res => { const m = window.heroMapInstance;
                m.once('idle', () => res(true)); m.jumpTo({center: t.lnglat, zoom: t.zoom});
                setTimeout(() => res(false), 30000); })""", t)
            bounded_wait(page, "window.heroMapInstance.areTilesLoaded()", opts.settle_timeout)
            page.wait_for_timeout(1500)
            prep = page.evaluate(CLICK_PREP_JS, t)
        name = ((prep or {}).get("under") or {}).get("name")
        R.add(S, "feature_under_cursor", bool(name), f"under {t['lnglat']}: {name}")

        def click():
            if name:
                page.mouse.click(prep["x"], prep["y"])
                page.wait_for_timeout(800)
            return page.evaluate(AREA_INFO_JS)

        a = click()
        R.add(S, "popup_names_area_and_source", bool(name) and a["title"] == name and bool(a["source"]) and bool(a["licence"]), str(a))
        b = click()
        R.add(S, "second_click_closes", a["popup"] and not b["popup"] and b["chips"] == 0, str(b))
        c = click()
        if c["popup"]:
            page.click('[data-area-action="only"]')
            page.wait_for_timeout(500)
            c = page.evaluate(AREA_INFO_JS)
        R.add(S, "chip_states_source", c["chips"] == 1 and bool(c["chipSource"]) and bool(c["chipLicence"]), str(c))

        layer = "() => { const m = window.heroMapInstance; return !!m && !!m.getLayer('osm-fill') && m.getLayoutProperty('osm-fill', 'visibility') !== 'none'; }"
        hidden = shown = False
        if booted:
            page.click('#gazetteers_offcanvas [data-gazetteer-mode="explore"]')
            page.check('#gazetteers_offcanvas .authority-cb[value="pl"]')
            page.wait_for_timeout(4000)
            hidden = not page.evaluate(layer)
            page.click('.search-mode-toggle [data-search-mode="areas"]')
            page.wait_for_timeout(1500)
            shown = page.evaluate(layer)
        R.add(S, "regions_return_after_explore", hidden and shown, f"hidden while exploring {hidden}, shown in Areas {shown}")
        R.add(S, "no_page_errors", booted and not state["pageerrors"], f"page errors {state['pageerrors'][:2] or 'none'}")
        snapshot(page, opts, S)
    finally:
        ctx.close()


MOBILE_JS = """() => {
    const vis = [...document.querySelectorAll('button, input, select, a.btn')].filter(e => e.offsetParent && e.getBoundingClientRect().width > 0);
    const off = vis.filter(e => { const r = e.getBoundingClientRect(); return r.right > innerWidth + 1 || r.left < -1; });
    return {
        innerWidth, scrollWidth: document.documentElement.scrollWidth,
        visible: vis.length,
        offscreen: off.map(e => (e.id || e.className || e.tagName).toString().slice(0, 40)).slice(0, 8),
        tour: !!document.querySelector('.driver-popover'),
    };
}"""


def scenario_mobile(browser, R, opts, url_for, width, height):
    S = f"mobile_{width}"
    ctx = new_context(browser, opts, first_visit=True, viewport={"width": width, "height": height}, is_mobile=True, has_touch=True)
    state = {}
    page, status = open_page(ctx, url_for("/atlas/"), state)
    try:
        booted = check_boot(R, S, page, status, opts)
        page.wait_for_timeout(int(opts.tour_timeout * 1000 // 2))   # the desktop tour starts 1.5 s after boot; give it longer
        m = page.evaluate(MOBILE_JS)
        # Layout checks are generic, so they only count on a page that IS the
        # booted Atlas with controls on it (the home page passes them otherwise).
        subject = booted and m["visible"] >= 5
        R.add(S, "controls_found", subject, f"booted {booted}; {m['visible']} visible Atlas controls (the next three checks need both)")
        R.add(S, "no_horizontal_scroll", subject and m["scrollWidth"] <= m["innerWidth"] + 1,
              f"scrollWidth {m['scrollWidth']} vs innerWidth {m['innerWidth']}")
        R.add(S, "no_offscreen_controls", subject and not m["offscreen"], f"off-screen: {m['offscreen'] or 'none'}")
        R.add(S, "no_tour", subject and not m["tour"],
              f"driver.js popover present: {m['tour']} (control: plain.tour_autostarts_desktop)")
        R.add(S, "no_page_errors", booted and not state["pageerrors"] and not state["console"],
              f"booted {booted}; {len(state['pageerrors'])} page errors, {len(state['console'])} console errors"
              + (": " + "; ".join((state["pageerrors"] + state["console"])[:3]) if (state["pageerrors"] or state["console"]) else ""))
        snapshot(page, opts, S)
    finally:
        ctx.close()


def scenario_places_typing(browser, R, opts, url_for):
    S = "places_typing"
    ctx = new_context(browser, opts, viewport={"width": 1400, "height": 900})
    state = {}
    page, status = open_page(ctx, url_for("/atlas/"), state)
    try:
        booted = check_boot(R, S, page, status, opts)
        has_btn = page.evaluate("!!document.querySelector('.search-mode-toggle .btn[data-search-mode=\"toponyms\"]')")
        if booted and has_btn:
            # Switch mode by a DOM click (bypasses the tooltip defect checked below),
            # focus the box and type. The text must survive the mode switch's own
            # input.value = '' and the basemap swap that follows.
            page.evaluate("document.querySelector('.search-mode-toggle .btn[data-search-mode=\"toponyms\"]').click()")
            mode = page.evaluate("document.getElementById('floating_search').className")
            page.evaluate("document.getElementById('atlas_search_input').focus()")
            page.keyboard.type("Jerusalem")
            v0 = page.input_value("#atlas_search_input")
            page.wait_for_timeout(2000)
            v1 = page.input_value("#atlas_search_input")
            R.add(S, "text_retained_after_mode_switch", "mode-toponyms" in mode and v0 == "Jerusalem" and v1 == "Jerusalem",
                  f"mode {mode!r}; value immediately {v0!r}, after 2 s {v1!r}")

            # A tour started by hand while the visitor has typed something must
            # give the text and the mode back when it closes (place#320).
            page.evaluate("document.getElementById('atlas_tour_btn').click()")
            started, secs = bounded_wait(page, "!!document.querySelector('.driver-popover')", opts.tour_timeout)
            during = page.input_value("#atlas_search_input")
            # driver.js records the active step only when its 400 ms highlight
            # animation ends; a close before that destroys the tour WITHOUT
            # firing onDestroyed (so nothing can restore anything). Close the
            # way a person would, a moment after the popover is up.
            page.wait_for_timeout(1000)
            page.evaluate("const b = document.querySelector('.driver-popover-close-btn'); if (b) b.click();")
            closed, _ = bounded_wait(page, "!document.querySelector('.driver-popover')", 10)
            page.wait_for_timeout(300)
            v2 = page.input_value("#atlas_search_input")
            mode3 = page.evaluate("document.getElementById('floating_search').className")
            R.add(S, "tour_restores_state_on_close", started and closed and v2 == "Jerusalem" and "mode-toponyms" in mode3,
                  f"tour started {started} ({secs:.1f}s), text during tour {during!r}, closed {closed}; after: value {v2!r}, mode {mode3!r}")

            # Real-mouse path: rest on Areas (its tooltip opens to the RIGHT, over
            # Places), move to Places and click within the tooltip's fade.
            page.evaluate("document.querySelector('.search-mode-toggle .btn[data-search-mode=\"areas\"]').click()")
            areas = page.locator('.search-mode-toggle .btn[data-search-mode="areas"]').bounding_box()
            places = page.locator('.search-mode-toggle .btn[data-search-mode="toponyms"]').bounding_box()
            pc = (places["x"] + places["width"] / 2, places["y"] + places["height"] / 2)
            page.mouse.move(areas["x"] + areas["width"] / 2, areas["y"] + areas["height"] / 2)
            page.wait_for_timeout(400)
            tip_shown = page.evaluate("!!document.querySelector('.tooltip.show')")
            page.mouse.move(*pc)
            page.wait_for_timeout(120)
            under = page.evaluate("([x, y]) => { const e = document.elementFromPoint(x, y); return e ? ((e.getAttribute('class') || e.tagName) + '').slice(0, 40) : null; }", list(pc))
            page.mouse.down(); page.mouse.up()
            page.wait_for_timeout(150)
            mode2 = page.evaluate("document.getElementById('floating_search').className")
            R.add(S, "tooltip_not_over_sibling", tip_shown and "tooltip" not in (under or "") and "mode-toponyms" in mode2,
                  f"Areas tooltip shown: {tip_shown}; under cursor 120 ms after moving to Places: {under!r}; click -> {mode2!r}")
        else:
            R.add(S, "text_retained_after_mode_switch", False, "not attempted: page did not boot / no mode toggle")
            R.add(S, "tooltip_not_over_sibling", False, "not attempted: page did not boot / no mode toggle")
        snapshot(page, opts, S)
    finally:
        ctx.close()


def scenario_first_visit(browser, R, opts, url_for):
    """A new visitor: nothing in localStorage, so the tour auto-starts 1.5 s
    after boot. Both checks are KNOWN failures until place#320 is fixed."""
    S = "first_visit"
    # (a) click Places and type straight away
    ctx = new_context(browser, opts, first_visit=True, viewport={"width": 1400, "height": 900})
    state = {}
    page, status = open_page(ctx, url_for("/atlas/"), state)
    try:
        booted = check_boot(R, S, page, status, opts)
        tour_already = page.evaluate("!!document.querySelector('.driver-popover')")
        if tour_already:
            # Typing AFTER the tour's reset would pass for the wrong reason. The
            # legacy readiness signal (overlay cleared) can land after the
            # 1.5 s auto-start; only the app flag gives this check its ordering.
            R.add(S, "typed_text_survives_tour", False,
                  "not measurable: the tour was already running before the action (readiness came after the auto-start)")
        elif booted and page.evaluate("!!document.querySelector('.search-mode-toggle .btn[data-search-mode=\"toponyms\"]')"):
            page.evaluate("document.querySelector('.search-mode-toggle .btn[data-search-mode=\"toponyms\"]').click()")
            page.evaluate("document.getElementById('atlas_search_input').focus()")
            page.keyboard.type("Jerusalem")
            v0 = page.input_value("#atlas_search_input")
            # The auto-start timer is 1.5 s after boot; wait for the popover
            # itself (bounded), then one more second for its cleanup to land.
            tour, secs = bounded_wait(page, "!!document.querySelector('.driver-popover')", opts.tour_timeout)
            page.wait_for_timeout(1000)
            v1 = page.input_value("#atlas_search_input")
            mode = page.evaluate("document.getElementById('floating_search').className")
            R.add(S, "typed_text_survives_tour", v0 == "Jerusalem" and v1 == "Jerusalem" and "mode-toponyms" in mode,
                  f"value immediately {v0!r}, after the tour {'started' if tour else 'did not start'} ({secs:.1f}s) + 1 s: {v1!r}; mode {mode!r}")
        else:
            R.add(S, "typed_text_survives_tour", False, "not attempted: page did not boot / no mode toggle")
    finally:
        ctx.close()
    # (b) follow a shared ?gazetteer= link
    S = "first_visit_link"
    ctx = new_context(browser, opts, first_visit=True, viewport={"width": 1400, "height": 900})
    state = {}
    page, status = open_page(ctx, url_for("/atlas/?gazetteer=gn"), state)
    try:
        booted = check_boot(R, S, page, status, opts)
        tour, secs = bounded_wait(page, "!!document.querySelector('.driver-popover')", opts.tour_timeout)
        page.wait_for_timeout(1000)
        d = page.evaluate(DEEPLINK_JS, "gn")
        R.add(S, "deeplink_survives_tour", booted and d["placesActive"] and "mode-toponyms" in d["modeClass"] and d["exploreActive"] and d["checked"] == ["gn:radio"],
              f"after the tour {'started' if tour else 'did not start'} ({secs:.1f}s) + 1 s: mode {d['modeClass']!r}, Explore active {d['exploreActive']}, checked {d['checked']}")
        snapshot(page, opts, S)
    finally:
        ctx.close()


def scenario_beta(browser, R, opts, url_for):
    """Hook for checks that need a beta login. Needs --storage-state from a real
    logged-in session; nothing here can obtain one headlessly (ORCiD)."""
    S = "beta"
    ctx = new_context(browser, opts, storage_state=opts.storage_state)
    try:
        r = ctx.request.get(url_for("/atlas/search/?q=Jerusalem", api=True), timeout=60000)
        body = {}
        try:
            body = r.json()
        except Exception:
            pass
        R.add(S, "search_answers_for_beta_user", r.status == 200 and isinstance(body, dict) and "hits" in body,
              f"/atlas/search/ -> {r.status}, keys {sorted(body)[:6] if isinstance(body, dict) else type(body).__name__}")
    finally:
        ctx.close()


# ── Main ─────────────────────────────────────────────────────────────────────

def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("base", help="https://dev.whgazetteer.org or https://whgazetteer.org (no trailing slash)")
    ap.add_argument("--prove-it-fails", nargs="?", const="nomap", choices=["nomap", "home"],
                    help="run against a subject that cannot satisfy the checks and require every check to fail")
    ap.add_argument("--legacy-ready", action="store_true", help="accept the pre-flag readiness signal (labelled LEGACY)")
    ap.add_argument("--no-gl-flags", action="store_true", help="launch Chromium without the software-GL flags")
    ap.add_argument("--bundle", help="serve a local atlas.bundle.js (file) or atlas.bundle.js+css and whg_maplibre.bundle.js+css (webpack output dir) in place of the deployed ones")
    ap.add_argument("--storage-state", help="Playwright storage-state JSON of a logged-in beta session; enables the beta scenario")
    ap.add_argument("--json", help="write the results and run metadata here")
    ap.add_argument("--shots", help="directory for one screenshot per scenario (to look at, never to compare)")
    ap.add_argument("--ready-timeout", type=float, default=90, help="seconds to wait for the app readiness flag")
    ap.add_argument("--settle-timeout", type=float, default=60, help="seconds for loaded()+tiles on the gn deep link")
    ap.add_argument("--tour-timeout", type=float, default=12, help="seconds for the desktop tour to auto-start")
    ap.add_argument("--only", help="comma-separated scenario names to run")
    opts = ap.parse_args()
    base = opts.base.rstrip("/")

    prove = opts.prove_it_fails

    def url_for(path, api=False):
        if not prove:
            return base + path
        if api:
            return base + "/__atlas_smoke_no_such_prefix__" + path
        return (base + "/") if prove == "home" else NO_MAP_PAGE

    scenarios = [
        ("plain", lambda b, R: scenario_plain(b, R, opts, url_for)),
        ("beta_gates", lambda b, R: scenario_beta_gates(b, R, opts, url_for)),
        ("deeplink_gn", lambda b, R: scenario_deeplink(b, R, opts, url_for, "gn", "GeoNames", True, True)),
        ("deeplink_osm", lambda b, R: scenario_deeplink(b, R, opts, url_for, "osm", "OpenStreetMap", False, False)),
        ("boundary_tier", lambda b, R: scenario_boundary_tier(b, R, opts, url_for)),
        ("boundary_click", lambda b, R: scenario_boundary_click(b, R, opts, url_for)),
        ("area_info", lambda b, R: scenario_area_info(b, R, opts, url_for)),
        ("heat_gn", lambda b, R: scenario_heat(b, R, opts, url_for)),
        ("mobile_375", lambda b, R: scenario_mobile(b, R, opts, url_for, 375, 812)),
        ("mobile_768", lambda b, R: scenario_mobile(b, R, opts, url_for, 768, 1024)),
        ("places_typing", lambda b, R: scenario_places_typing(b, R, opts, url_for)),
        ("first_visit", lambda b, R: scenario_first_visit(b, R, opts, url_for)),
    ]
    if opts.storage_state:
        scenarios.append(("beta", lambda b, R: scenario_beta(b, R, opts, url_for)))
    if opts.only:
        wanted = set(opts.only.split(","))
        scenarios = [s for s in scenarios if s[0] in wanted]

    R = Results()
    started = datetime.now(timezone.utc)
    print(f"atlas_smoke: {base}  mode={'PROVE-IT-FAILS:' + prove if prove else 'check'}"
          f"  legacy_ready={opts.legacy_ready}  gl_flags={not opts.no_gl_flags}  bundle={opts.bundle or '-'}")
    t0 = time.monotonic()
    with sync_playwright() as pw:
        browser = pw.chromium.launch(args=[] if opts.no_gl_flags else GL_FLAGS)
        try:
            for name, fn in scenarios:
                print(f"[{name}]")
                try:
                    fn(browser, R)
                except Exception as e:   # a harness fault is a failure, never a skip
                    R.add(name, "harness", False, f"scenario raised {type(e).__name__}: {str(e)[:160]}")
        finally:
            browser.close()
    elapsed = time.monotonic() - t0

    rows = R.rows
    n = len(rows)
    if prove:
        allowed = {"plain.http_200", "deeplink_gn.http_200", "deeplink_osm.http_200",
                   "boundary_tier.http_200", "boundary_tier_z10.http_200", "boundary_click.http_200", "area_info.http_200", "heat_gn.http_200",
                   "mobile_375.http_200", "mobile_768.http_200", "places_typing.http_200", "first_visit.http_200",
                   "first_visit_link.http_200"} if prove == "home" else set()
        could_not_fail = [r["check"] for r in rows if r["ok"] and r["check"] not in allowed]
        passed = sum(1 for r in rows if r["ok"])
        print(f"\nprove-it-fails ({prove}): {n} checks, {n - passed} failed as required, "
              f"{len(could_not_fail)} COULD NOT FAIL" + (": " + ", ".join(could_not_fail) if could_not_fail else "")
              + (f"; {len(allowed & {r['check'] for r in rows if r['ok']})} allowed passes (http_200 on a live non-Atlas page)" if prove == "home" else "")
              + f"; {elapsed:.0f}s")
        code = 0 if not could_not_fail else 1
    else:
        failed = [r for r in rows if not r["ok"] and "known_failure" not in r]
        known = [r for r in rows if not r["ok"] and "known_failure" in r]
        xpass = [r for r in rows if r["ok"] and "known_failure" in r]
        legacy = [r for r in rows if r.get("legacy")]
        print(f"\n{n} checks: {n - len(failed) - len(known)} pass ({len(legacy)} LEGACY), "
              f"{len(known)} known-fail ({', '.join(sorted({r['known_failure'] for r in known})) or '-'}), {len(failed)} fail; {elapsed:.0f}s")
        if xpass:
            print("XPASS, remove from KNOWN_FAILURES once the fix is confirmed: " + ", ".join(r["check"] for r in xpass))
        code = 0 if not failed else 1

    if opts.json:
        with open(opts.json, "w") as f:
            json.dump({"base": base, "started": started.isoformat(), "elapsed_s": round(elapsed, 1),
                       "mode": prove or "check", "legacy_ready": opts.legacy_ready, "gl_flags": not opts.no_gl_flags,
                       "bundle_override": opts.bundle, "exit": code, "results": rows}, f, indent=1)
    sys.exit(code)


if __name__ == "__main__":
    main()
