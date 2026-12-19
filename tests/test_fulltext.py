import xml.etree.ElementTree as ET

import pytest
import requests

import fulltext
from fulltext import ChallengeError, FullText, UnavailableError, fetch_page, parse_page
from library import Library
from service import AppDB, CredentialStore, Scheduler, SyncService
from test_web import call_wsgi
from web_app import WebApp
from wechat_mp_fetcher import Article, save_article

NOW = 1_800_000_000
ENCODED = "{http://purl.org/rss/1.0/modules/content/}encoded"


def rid(n, book="MP_WXS_1"):
    return f"{book}_{n:022d}"


def add(db, *numbers, book="MP_WXS_1", **kwargs):
    with db.connect() as conn:
        for n in numbers:
            save_article(conn, Article(rid(n, book), book, f"t{n}", publish_at=n, **kwargs))
        conn.commit()


@pytest.fixture
def db(tmp_path):
    db = AppDB(tmp_path / "db.sqlite")
    db.add_source(source_value="MP_WXS_1", name="Feed")
    return db


def test_parse_page_cleans_markup():
    body, summary = parse_page("""<div id="js_content" style="visibility:hidden"><!-- x -->
      <section onclick="x()"><span style="font-weight: bold">粗</span><span>体\x08</span></section>
      <script>alert(1)</script><p></p><a href="javascript:alert(1)">bad</a><a href="https://e.com" onclick="x">ok</a>
      <img data-src="http://mmbiz.qpic.cn/a" src="data:image/gif;base64,x" onerror="x()"><img src="javascript:x">
      <pre><code>a</code><code>b</code></pre><mp-style-type data-value="3"></mp-style-type></div>""")
    assert "<strong>粗</strong>体" in body
    assert '<a href="https://e.com">ok</a>' in body
    assert 'src="https://mmbiz.qpic.cn/a"' in body and 'referrerpolicy="no-referrer"' in body
    assert "<code>a\n</code><code>b\n</code>" in body
    for bad in ("script", "onclick", "onerror", "javascript:", "style=", "mp-style-type", "<!--", "\x08", "<p></p>"):
        assert bad not in body
    assert summary.startswith("粗 体")


def test_parse_page_prefers_description_and_truncates():
    html = '<meta property="og:description" content="%s"><div id="js_content">正文</div>'
    assert parse_page(html % "简介")[1] == "简介"
    long = parse_page(html % ("长" * 500))[1]
    assert len(long) == fulltext.SUMMARY_CHARS + 1 and long.endswith("…")


def test_parse_page_special_pages():
    body, summary = parse_page('<meta property="og:description" content="一&lt;b&gt;\\x0a二">'
                               '<meta property="og:image" content="http://mmbiz.qpic.cn/c">')
    assert body.startswith("<p>一&lt;b&gt;</p><p>二</p><img") and summary == "一<b> 二"
    with pytest.raises(ChallengeError):
        parse_page("<p>当前环境异常，完成验证后即可继续访问</p>")
    with pytest.raises(UnavailableError):
        parse_page("<p>该内容已被发布者删除</p>")
    assert "访问过于频繁" in parse_page('<div id="js_content">讨论访问过于频繁</div>')[0]


@pytest.mark.parametrize("url", ["", "https://evil.example/s/x", "file:///etc/passwd", "https://mp.weixin.qq.com.evil.test/"])
def test_fetch_page_rejects_other_hosts(url, monkeypatch):
    monkeypatch.setattr(requests, "get", lambda *a, **k: pytest.fail("must not request"))
    with pytest.raises(UnavailableError):
        fetch_page(url)


def test_initial_limit_then_every_new_article(db):
    add(db, *range(1, 9))
    urls = []
    ft = FullText(db, fetch=lambda url: urls.append(url) or ("<p>正文</p>", "摘要"))
    results = [ft.run_once(NOW) for _ in range(6)]
    assert results == ["done"] * 5 + ["idle"]
    assert urls[0] == "https://mp.weixin.qq.com/s/" + f"{8:022d}"
    add(db, *range(10, 18))
    assert [ft.run_once(NOW) for _ in range(9)] == ["done"] * 8 + ["idle"]
    assert ft.stats()["counts"] == {"done": 13, "skipped": 3}


def test_resync_keeps_content_and_summary(db):
    add(db, 1)
    FullText(db, fetch=lambda url: ("<p>正文</p>", "摘要")).run_once(NOW)
    add(db, 1)
    article = db.article_by_review(rid(1))
    assert (article.content_html, article.summary) == ("<p>正文</p>", "摘要")
    add(db, 1, summary="上游")
    assert db.article_by_review(rid(1)).summary == "上游"


def test_challenge_pauses_everything(db):
    add(db, 1, 2)
    calls = []

    def fetch(url):
        calls.append(url)
        raise ChallengeError("验证")
    ft = FullText(db, fetch=fetch)
    assert [ft.run_once(NOW), ft.run_once(NOW + 1)] == ["paused", "paused"]
    assert len(calls) == 1
    assert len(ft.visible(db.get_articles("MP_WXS_1"), NOW + 1)) == 2
    ft.run_once(NOW + fulltext.PAUSE_SECONDS + 1)
    assert len(calls) == 2


@pytest.mark.parametrize("error", [UnavailableError("gone"), requests.Timeout("slow")])
def test_failure_retries_then_gives_up(db, error):
    add(db, 1)

    def fetch(url):
        raise error
    ft = FullText(db, fetch=fetch)
    assert len(ft.visible(db.get_articles("MP_WXS_1"), NOW)) == 0
    step = fulltext.RETRY_SECONDS
    assert [ft.run_once(NOW), ft.run_once(NOW + 1)] == ["retry", "idle"]
    assert len(ft.visible(db.get_articles("MP_WXS_1"), NOW)) == 1
    assert [ft.run_once(NOW + step), ft.run_once(NOW + 2 * step), ft.run_once(NOW + 9 * step)] == ["retry", "failed", "idle"]


def test_hold_expires(db):
    add(db, 1)
    ft = FullText(db)
    articles = db.get_articles("MP_WXS_1")
    assert ft.visible(articles, NOW) == []
    assert ft.visible(articles, NOW + fulltext.HOLD_SECONDS) == articles


@pytest.mark.parametrize("on", [True, False])
def test_feeds_and_health(tmp_path, monkeypatch, on):
    monkeypatch.setenv("FULLTEXT_ENABLED", "1" if on else "0")
    db = AppDB(tmp_path / "db.sqlite")
    source = db.add_source(source_value="MP_WXS_1", name="Feed")
    creds = CredentialStore(tmp_path / "credentials.json")
    service = SyncService(db, creds)
    app = WebApp(db, creds, service, Scheduler(db, service))
    add(db, 1, 2)
    group = Library(db).save_group(None, "G", [source.id])
    paths = [f"/feeds/{source.id}.xml", f"/group-feeds/{group}.xml"]

    def items(path):
        return ET.fromstring(call_wsgi(app, path)[1]).findall(".//item")
    if on:
        assert [len(items(p)) for p in paths] == [0, 0]
        service.fulltext.fetch = lambda url: ("<p>正文</p>", "摘要")
        service.fulltext.run_once()
        for path in paths:
            (item,) = items(path)
            assert item.findtext(ENCODED) == "<p>正文</p>" and item.findtext("description") == "摘要"
    else:
        assert service.fulltext is None
        assert [len(items(p)) for p in paths] == [2, 2]
    assert (b'"fulltext"' in call_wsgi(app, "/api/health")[1]) is on


def test_pages_show_derived_link_without_storing_it(tmp_path):
    db = AppDB(tmp_path / "db.sqlite")
    source = db.add_source(source_value="MP_WXS_1", name="Feed")
    creds = CredentialStore(tmp_path / "credentials.json")
    service = SyncService(db, creds)
    app = WebApp(db, creds, service, Scheduler(db, service))
    add(db, 1)
    link = ("https://mp.weixin.qq.com/s/" + f"{1:022d}").encode()
    detail = f"/sources/{source.id}"
    for path in (detail, f"/articles/{rid(1)}"):
        page = call_wsgi(app, path)[1]
        assert link in page and "补全".encode() not in page
    assert db.article_by_review(rid(1)).url == ""
    with db.connect() as conn:
        save_article(conn, Article("odd", "MP_WXS_1", "odd"))
        conn.commit()
    assert "补全缺失原文链接".encode() in call_wsgi(app, detail)[1]
