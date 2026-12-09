import asyncio
import json
import time

import aiohttp
from aiohttp import web

from alerter import Alerter


def make_alerter(tmp_path, sources, on_update=None, **kw):
    async def noop(name, lines):
        pass

    return Alerter(
        sources=sources,
        on_update=on_update or noop,
        state_path=str(tmp_path / "state.json"),
        **kw,
    )


async def serve(handler):
    app = web.Application()
    app.router.add_get("/", handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    return runner, f"http://127.0.0.1:{port}/"


def test_state_save_is_atomic_and_compact(tmp_path):
    a = make_alerter(tmp_path, [])
    a.state = {"x": ["a", "b"]}
    a._save_state()
    assert json.loads((tmp_path / "state.json").read_text()) == {"x": ["a", "b"]}
    assert not (tmp_path / "state.json.tmp").exists()
    assert " " not in (tmp_path / "state.json").read_text()


def test_first_snapshot_is_silent_then_only_new_lines_alert(tmp_path):
    body = {"text": "<p>one</p><p>two</p>"}

    async def handler(request):
        return web.Response(text=body["text"], content_type="text/html")

    async def run():
        runner, url = await serve(handler)
        alerts = []

        async def on_update(name, lines):
            alerts.append((name, lines))

        a = make_alerter(tmp_path, [{"type": "webpage", "name": "S", "url": url}], on_update)
        await a.poll_once()
        assert alerts == []  # first sight: silent baseline
        body["text"] = "<p>one</p><p>two</p><p>three</p>"
        await a.poll_once()
        await runner.cleanup()
        return alerts

    assert asyncio.run(run()) == [("S", ["three"])]


def test_require_text_alerts_only_on_matching_new_lines(tmp_path):
    body = {"text": "<p>🔥 Google — Intern</p><p>Acme — Intern</p>"}

    async def handler(request):
        return web.Response(text=body["text"], content_type="text/html")

    async def run():
        runner, url = await serve(handler)
        alerts = []

        async def on_update(name, lines):
            alerts.append((name, lines))

        src = {"type": "webpage", "name": "S", "url": url, "require_text": "🔥"}
        a = make_alerter(tmp_path, [src], on_update)
        await a.poll_once()
        body["text"] += "<p>🔥 Meta — Intern</p><p>Foo — Intern</p>"
        await a.poll_once()
        body["text"] += "<p>Bar — Intern</p>"
        await a.poll_once()  # only a non-matching line is new: no alert
        await runner.cleanup()
        return alerts, a.state["S"]

    alerts, state = asyncio.run(run())
    assert alerts == [("S", ["🔥 Meta — Intern"])]
    assert "Bar — Intern" in state  # every line is still remembered


def test_empty_fetch_keeps_snapshot_and_does_not_realert(tmp_path):
    body = {"text": "<p>one</p><p>two</p>"}

    async def handler(request):
        return web.Response(text=body["text"], content_type="text/html")

    async def run():
        runner, url = await serve(handler)
        alerts = []

        async def on_update(name, lines):
            alerts.append((name, lines))

        a = make_alerter(tmp_path, [{"type": "webpage", "name": "S", "url": url}], on_update)
        await a.poll_once()
        body["text"] = ""  # a failed scrape: nothing came back
        await a.poll_once()
        body["text"] = "<p>one</p><p>two</p><p>three</p>"
        await a.poll_once()
        await runner.cleanup()
        return alerts, a.state["S"]

    alerts, state = asyncio.run(run())
    assert alerts == [("S", ["three"])]  # not "one", "two" again
    assert state == ["one", "two", "three"]


def test_browser_source_empty_fetch_is_never_a_baseline(tmp_path):
    # Meta's page sometimes never loads its results; the scraper then returns [].
    results = [[], ["a", "b"], ["a", "b", "c"]]
    alerts = []

    async def on_update(name, lines):
        alerts.append((name, lines))

    async def run():
        a = make_alerter(tmp_path, [], on_update)
        a.state = {"Meta": []}  # an empty baseline saved by an older version

        async def fake_fetch(browser, source):
            return results.pop(0)

        a._fetch_meta_jobs_lines = fake_fetch
        src = {"type": "meta_jobs", "name": "Meta", "url": "x"}
        async with aiohttp.ClientSession() as session:
            await a._check_source(session, src, browser=object())  # failed load: ignored
            assert a.state["Meta"] == []
            await a._check_source(session, src, browser=object())  # first good load: silent
            await a._check_source(session, src, browser=object())  # real new posting
        return a.state["Meta"]

    assert asyncio.run(run()) == ["a", "b", "c"]
    assert alerts == [("Meta", ["c"])]


def test_postings_that_flicker_out_and_back_do_not_realert(tmp_path):
    # Meta sometimes returns only part of its list; the rest then reappear.
    results = [["a", "b", "c"], ["a"], ["a", "b", "c", "d"]]
    alerts = []

    async def on_update(name, lines):
        alerts.append((name, lines))

    async def run():
        a = make_alerter(tmp_path, [], on_update)

        async def fake_fetch(browser, source):
            return results.pop(0)

        a._fetch_meta_jobs_lines = fake_fetch
        src = {"type": "meta_jobs", "name": "Meta", "url": "x"}
        async with aiohttp.ClientSession() as session:
            for _ in range(3):
                await a._check_source(session, src, browser=object())
        return a

    a = asyncio.run(run())
    assert alerts == [("Meta", ["d"])]  # b and c came back: not re-sent
    assert "Meta" not in a.state.get("\x00recently_gone", {})  # nothing is gone now
    reloaded = make_alerter(tmp_path, [])
    assert reloaded.state["Meta"] == ["a", "b", "c", "d"]


def test_state_only_written_when_content_changes(tmp_path):
    async def handler(request):
        return web.Response(text="<p>same</p>", content_type="text/html")

    async def run():
        runner, url = await serve(handler)
        a = make_alerter(tmp_path, [{"type": "webpage", "name": "S", "url": url}])
        saves = []
        orig = a._save_state
        a._save_state = lambda: (saves.append(1), orig())
        await a.poll_once()
        await a.poll_once()
        await a.poll_once()
        await runner.cleanup()
        return len(saves)

    assert asyncio.run(run()) == 1


def test_conditional_get_uses_304_and_reuses_state(tmp_path):
    hits = {"full": 0, "304": 0}

    async def handler(request):
        if request.headers.get("If-None-Match") == '"v1"':
            hits["304"] += 1
            return web.Response(status=304, headers={"ETag": '"v1"'})
        hits["full"] += 1
        return web.json_response({"jobs": []}, headers={"ETag": '"v1"'})

    async def run():
        runner, url = await serve(handler)
        a = make_alerter(tmp_path, [])
        async with aiohttp.ClientSession() as s:
            first = await a._get_json_conditional(s, url, "S")
            a.state["S"] = ["line"]
            second = await a._get_json_conditional(s, url, "S")
        await runner.cleanup()
        return first, second

    first, second = asyncio.run(run())
    assert first == {"jobs": []}
    assert second is None  # 304: caller reuses stored lines
    assert hits == {"full": 1, "304": 1}


def test_no_conditional_header_without_stored_state(tmp_path):
    seen = []

    async def handler(request):
        seen.append(request.headers.get("If-None-Match"))
        return web.json_response({}, headers={"ETag": '"v1"'})

    async def run():
        runner, url = await serve(handler)
        a = make_alerter(tmp_path, [])
        async with aiohttp.ClientSession() as s:
            await a._get_json_conditional(s, url, "S")
            await a._get_json_conditional(s, url, "S")  # no state yet -> still full fetch
        await runner.cleanup()

    asyncio.run(run())
    assert seen == [None, None]


def test_sources_are_polled_concurrently(tmp_path):
    sources = [{"type": "webpage", "name": f"s{i}", "url": "x"} for i in range(8)]

    async def run(limit):
        a = make_alerter(tmp_path, sources, max_concurrency=limit)

        async def slow(session, source, browser=None):
            await asyncio.sleep(0.2)

        a._check_source = slow
        t0 = time.perf_counter()
        await a.poll_once()
        return time.perf_counter() - t0

    assert asyncio.run(run(8)) < 0.6
    assert asyncio.run(run(1)) > 1.5


def test_one_failing_source_does_not_stop_the_others(tmp_path):
    sources = [{"type": "webpage", "name": n, "url": "x"} for n in ("bad", "good")]
    done = []

    async def run():
        a = make_alerter(tmp_path, sources)

        async def check(session, source, browser=None):
            if source["name"] == "bad":
                raise RuntimeError("boom")
            done.append(source["name"])

        a._check_source = check
        await a.poll_once()

    asyncio.run(run())
    assert done == ["good"]


def test_stale_postings_are_dropped_and_unknown_ages_kept(tmp_path, monkeypatch):
    import datetime
    import re

    import alerter as alerter_mod

    now = datetime.datetime.now(datetime.timezone.utc)
    fmt = "%Y-%m-%d %H:%M:%S"
    pages = {
        "fresh": f'{{"publishTime":"{(now - datetime.timedelta(hours=2)).strftime(fmt)}"}}',
        "old": f'{{"publishTime":"{(now - datetime.timedelta(hours=500)).strftime(fmt)}"}}',
        "nodate": "<html>security check</html>",
    }

    async def handler(request):
        return web.Response(text=pages[request.match_info["job"]])

    monkeypatch.setattr(alerter_mod, "_JOBRIGHT_URL_RE", re.compile(r"http://127\.0\.0\.1:\d+/job/\w+"))

    async def run():
        app = web.Application()
        app.router.add_get("/job/{job}", handler)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        base = f"http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}/job"
        a = make_alerter(tmp_path, [])
        lines = [f"| {n} | {base}/{n} |" for n in ("fresh", "old", "nodate")] + ["no link here"]
        async with aiohttp.ClientSession() as s:
            kept = await a._drop_stale(s, lines, 24)
        await runner.cleanup()
        return [l.split("|")[1].strip() if "|" in l else l for l in kept]

    # fresh kept; old dropped; undeterminable (no date / no link) kept so nothing real is hidden
    assert asyncio.run(run()) == ["fresh", "nodate", "no link here"]


def test_markdown_table_keeps_only_us_internships():
    from alerter import _extract_markdown_table_rows

    md = """
Some intro text
| Company | Job Title | Location | Work Model | Date Posted |
| ----- | --------- |  --------- | ---- | ------- |
| **[Uber](https://u.com)** | **[2027 Software Engineering Intern, US](https://jobright.ai/jobs/info/aa)** | San Francisco, CA, United States | On Site | Oct 20 |
| ↳ | **[Backend Co-op](https://jobright.ai/jobs/info/bb)** | Remote | Remote | Oct 20 |
| **[Acme](https://a.com)** | **[Senior Software Engineer](https://jobright.ai/jobs/info/cc)** | Austin, TX, United States | On Site | Oct 20 |
| **[Foo](https://f.com)** | **[Software Engineering Intern](https://jobright.ai/jobs/info/dd)** | London, United Kingdom | On Site | Oct 20 |
| **[Bar](https://b.com)** | **[Internal Tools Engineer](https://jobright.ai/jobs/info/ee)** | Seattle, WA, United States | On Site | Oct 20 |
"""
    rows = _extract_markdown_table_rows(md)
    assert [r.split("|")[2].strip() for r in rows] == [
        "**[2027 Software Engineering Intern, US](https://jobright.ai/jobs/info/aa)**",
        "**[Backend Co-op](https://jobright.ai/jobs/info/bb)**",
    ]
    assert _extract_markdown_table_rows("no table here") is None


def _apple_obj(pid, title, country_id, country):
    loc = f'[{{"countryName":"{country}","countryID":"{country_id}","name":"X"}}]'
    return (
        f'\\"locations\\":{loc.replace(chr(34), chr(92) + chr(34))},\\"positionId\\":\\"{pid}\\",'
        f'\\"postingDate\\":\\"Oct 21, 2026\\",\\"postingTitle\\":\\"{title}\\",'
        f'\\"localeInfo\\":{{\\"a\\":1}},\\"postDateInGMT\\":\\"2026-10-21T09:30:18Z\\",'
        f'\\"transformedPostingTitle\\":\\"slug-{pid}\\"'
    )


def test_apple_extractor_keeps_only_us_internships():
    from alerter import _extract_apple_jobs

    html = "<script>" + " ".join(
        _apple_obj(*a)
        for a in [
            (1, "Software Internship", "iso-country-USA", "United States"),
            (2, "Software Internship", "iso-country-GBR", "United Kingdom"),
            (3, "Senior Engineer", "iso-country-USA", "United States"),
        ]
    ) + "</script>"
    lines, seen = _extract_apple_jobs(html, "Apple")
    assert seen == 3
    assert lines == ["**Apple** — Software Internship — [Apply](https://jobs.apple.com/en-us/details/1/slug-1)"]


def test_radancy_extractor_keeps_only_us_internships():
    from alerter import _extract_radancy_jobs

    html = """<section id="search-results-list"><ul>
    <li><a href="/job/a/1"><h2>Data Intern</h2><span class="job-location">McLean, VA</span></a></li>
    <li><a href="/job/b/2"><h2>Data Intern</h2><span class="job-location">London, United Kingdom</span></a></li>
    <li><a href="/job/c/3"><h2>Director</h2><span class="job-location">McLean, VA</span></a></li>
    </ul></section>"""
    lines, seen = _extract_radancy_jobs(html, "Capital One", "https://x.com/search")
    assert seen == 3
    assert lines == ["**Capital One** — Data Intern — [Apply](https://x.com/job/a/1)"]


def test_wp_job_manager_feed_keeps_us_internships_only():
    from alerter import _extract_wp_job_manager_feed

    xml = """<?xml version="1.0"?><rss xmlns:job_listing="https://example.com/ns"><channel>
    <item><title>Water Engineering Intern (2027)</title><link>https://x.com/job/a/</link>
      <job_listing:location>Champaign, IL</job_listing:location><job_listing:company>MSA</job_listing:company></item>
    <item><title>Graphic Designer</title><link>https://x.com/job/b/</link>
      <job_listing:location>Champaign, IL</job_listing:location><job_listing:company>Acme</job_listing:company></item>
    <item><title>Data Intern</title><link>https://x.com/job/c/</link>
      <job_listing:location>Toronto, Canada</job_listing:location><job_listing:company>Foo</job_listing:company></item>
    </channel></rss>"""
    assert _extract_wp_job_manager_feed(xml) == [
        "**MSA** — Water Engineering Intern (2027) — [Apply](https://x.com/job/a/)"
    ]


def test_wp_feed_request_identifies_the_bot(tmp_path):
    seen = {}

    async def handler(request):
        seen["ua"] = request.headers.get("User-Agent")
        return web.Response(text='<rss><channel></channel></rss>')

    async def run():
        runner, url = await serve(handler)
        a = make_alerter(tmp_path, [])
        async with aiohttp.ClientSession(headers={"User-Agent": "Mozilla/5.0 Chrome"}) as s:
            lines = await a._fetch_wp_job_manager_lines(s, {"url": "x", "feed_url": url})
        await runner.cleanup()
        return lines

    assert asyncio.run(run()) == []
    assert seen["ua"] == "internship-alert-bot/1.0"


def test_catch_up_message_only_when_something_new_was_found():
    assert Alerter._catch_up_message(3600, 0) is None
    msg = Alerter._catch_up_message(95 * 60, 3)
    assert "1h 35m" in msg and "3 new postings" in msg
    assert "1 new posting " in Alerter._catch_up_message(600, 1)


def test_run_sends_one_notice_after_machine_sleep(tmp_path, monkeypatch):
    import alerter as m

    clock = {"t": 1000.0}
    monkeypatch.setattr(m.time, "time", lambda: clock["t"])
    orig_sleep = asyncio.sleep

    async def fake_sleep(seconds):
        clock["t"] += seconds
        await orig_sleep(0)

    monkeypatch.setattr(m.asyncio, "sleep", fake_sleep)

    notices = []

    async def notice(message):
        notices.append(message)

    a = make_alerter(tmp_path, [], poll_interval_seconds=300, on_notice=notice)
    cycle = {"n": 0}

    async def fake_poll():
        cycle["n"] += 1
        if cycle["n"] == 1:
            clock["t"] += 5000  # the laptop "sleeps" for ~83 minutes during this cycle's sleep
        if cycle["n"] == 2:
            a._alerts_this_cycle += 2  # two postings found on the catch-up poll
        if cycle["n"] == 4:
            raise asyncio.CancelledError

    a.poll_once = fake_poll
    try:
        asyncio.run(a.run())
    except asyncio.CancelledError:
        pass
    assert len(notices) == 1 and "2 new postings" in notices[0]
