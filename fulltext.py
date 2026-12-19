"""可选的正文抓取（fork 功能，默认关闭，``FULLTEXT_ENABLED=1`` 开启）。

低频逐篇读取公开文章页，清理后写入 ``articles.content_html``。遇到验证页立即暂停，不尝试绕过。
"""
from __future__ import annotations

import logging
import os
import re
import sqlite3
import threading
import time
from contextlib import closing
from urllib.parse import urlparse

import requests
from bs4 import BeautifulSoup, Comment

from wechat_mp_fetcher import BROWSER_UA, CHALLENGE_MARKERS, Article, article_url_from_review_id

logger = logging.getLogger(__name__)

SCHEMA = """
CREATE TABLE IF NOT EXISTS fulltext_jobs (
    review_id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    next_at INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    error TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_fulltext_jobs_status ON fulltext_jobs(status, next_at);
CREATE TABLE IF NOT EXISTS fulltext_sources (book_id TEXT PRIMARY KEY);
"""
INITIAL_PER_SOURCE = 5
MAX_ATTEMPTS = 3
RETRY_SECONDS = 30 * 60
PAUSE_SECONDS = 6 * 3600
HOLD_SECONDS = 3 * 3600
SUMMARY_CHARS = 140

DROP_TAGS = ["script", "style", "iframe", "object", "embed", "form", "svg", "noscript", "template", "link", "meta"]
KEEP_TAGS = {
    "a", "b", "blockquote", "br", "code", "div", "em", "figcaption", "figure", "h1", "h2", "h3", "h4", "h5", "h6",
    "hr", "i", "img", "li", "ol", "p", "pre", "strong", "sub", "sup", "table", "tbody", "td", "tfoot", "th",
    "thead", "tr", "u", "ul",
}
BOLD = re.compile(r"font-weight\s*:\s*(bold|[6-9]00)", re.I)
# XML 1.0 不允许的控制字符会让整个 Feed 无法解析。
INVALID_XML = re.compile("[\x00-\x08\x0b\x0c\x0e-\x1f\ud800-\udfff\ufffe\uffff]")


class ChallengeError(RuntimeError):
    """微信要求验证。"""


class UnavailableError(RuntimeError):
    """这篇文章没有可用正文。"""


def enabled() -> bool:
    return os.getenv("FULLTEXT_ENABLED", "0").strip().lower() in {"1", "true", "yes", "on"}


def _web_url(value: object) -> str:
    url = str(value or "").strip()
    if url.startswith("//"):
        url = "https:" + url
    if url.startswith("http://") and urlparse(url).netloc.endswith((".qpic.cn", ".qq.com")):
        url = "https://" + url[7:]
    return url if url.startswith(("http://", "https://")) else ""


def clean_content(content) -> str:
    """只保留白名单标签和属性，返回可安全嵌入 RSS 与网页的 HTML。"""
    for node in content.find_all(string=lambda text: isinstance(text, Comment)):
        node.extract()
    for node in content.find_all(DROP_TAGS):
        node.decompose()
    for line in content.select("pre code"):
        line.append("\n")
    for node in content.find_all(True):
        attrs, node.attrs = node.attrs, {}
        if node.name == "section":
            node.name = "div"
        elif node.name == "span" and BOLD.search(str(attrs.get("style", ""))):
            node.name = "strong"
        if node.name == "img":
            src = _web_url(attrs.get("data-src") or attrs.get("data-original") or attrs.get("src"))
            if not src:
                node.decompose()
                continue
            # 微信图片按 Referer 防盗链，不发送 Referer 才能在阅读器中显示。
            node.attrs = {"src": src, "alt": str(attrs.get("alt") or ""), "referrerpolicy": "no-referrer"}
        elif node.name == "a":
            href = _web_url(attrs.get("href"))
            if href:
                node.attrs = {"href": href}
            else:
                node.unwrap()
        elif node.name in {"td", "th"}:
            node.attrs = {k: attrs[k] for k in ("colspan", "rowspan") if str(attrs.get(k, "")).isdigit()}
        elif node.name not in KEEP_TAGS:
            node.unwrap()
    for node in reversed(content.find_all(["p", "div", "strong", "b", "em", "i", "u"])):
        if not node.get_text(strip=True) and not node.find(["img", "br", "hr", "table"]):
            node.unwrap()
    return INVALID_XML.sub("", content.decode_contents()).strip()


def make_summary(text: str) -> str:
    text = INVALID_XML.sub("", re.sub(r"\s+", " ", text)).strip()
    return text if len(text) <= SUMMARY_CHARS else text[:SUMMARY_CHARS].rstrip() + "…"


def parse_page(html: str) -> tuple[str, str]:
    """返回 ``(正文 HTML, 摘要)``。"""
    soup = BeautifulSoup(html, "html.parser")
    content = soup.select_one("#js_content")
    meta = soup.select_one('meta[property="og:description"]')
    description = str(meta.get("content") or "") if meta else ""
    description = re.sub(r"\\x0a|\\n", "\n", description).strip()
    if content is not None:
        body = clean_content(content)
        text = content.get_text(" ", strip=True)
        if text or "<img" in body:
            return body, make_summary(description or text)
    # 只有正文容器缺失时才看验证提示，避免正文恰好提到这些词时误判。
    if any(marker in html for marker in CHALLENGE_MARKERS):
        raise ChallengeError("微信要求验证")
    if description:  # 图片消息等类型没有 js_content，只有文字说明。
        page = BeautifulSoup("<div></div>", "html.parser")
        for line in filter(None, map(str.strip, description.split("\n"))):
            node = page.new_tag("p")
            node.string = line
            page.div.append(node)
        cover = soup.select_one('meta[property="og:image"]')
        src = _web_url(cover.get("content")) if cover else ""
        if src:
            page.div.append(page.new_tag("img", attrs={"src": src, "alt": "", "referrerpolicy": "no-referrer"}))
        return INVALID_XML.sub("", page.div.decode_contents()), make_summary(description)
    raise UnavailableError("页面中没有正文，文章可能已删除或类型特殊")


def fetch_page(url: str, *, timeout: float = 20.0) -> tuple[str, str]:
    parsed = urlparse(url)
    if parsed.hostname != "mp.weixin.qq.com" or parsed.scheme not in {"http", "https"}:
        raise UnavailableError("没有可用的微信原文链接")
    response = requests.get(
        parsed._replace(scheme="https", fragment="").geturl(), timeout=timeout,
        headers={"User-Agent": BROWSER_UA, "Accept": "text/html,*/*;q=0.8", "Accept-Language": "zh-CN,zh;q=0.9"},
    )
    if response.status_code in {403, 429}:
        raise ChallengeError(f"HTTP {response.status_code}")
    response.raise_for_status()
    response.encoding = "utf-8"
    return parse_page(response.text)


class FullText:
    def __init__(self, db, *, interval: float | None = None, fetch=fetch_page):
        self.db = db
        self.interval = max(30.0, float(interval or os.getenv("FULLTEXT_INTERVAL_SECONDS") or 90))
        self.fetch = fetch
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        with closing(db.connect()) as conn, conn:
            conn.executescript(SCHEMA)

    def register(self, conn: sqlite3.Connection, now: int) -> None:
        """登记新文章；一个公众号首次出现时只取最近几篇，其余历史文章跳过。"""
        rows = conn.execute(
            """SELECT a.review_id, a.book_id, a.content_html<>'',
                      EXISTS(SELECT 1 FROM fulltext_sources s WHERE s.book_id=a.book_id)
               FROM articles a LEFT JOIN fulltext_jobs j ON j.review_id=a.review_id
               WHERE j.review_id IS NULL ORDER BY a.publish_at DESC, a.review_id DESC"""
        ).fetchall()
        seen: dict[str, int] = {}
        for review_id, book_id, has_content, known in rows:
            rank = seen[book_id] = seen.get(book_id, 0) + 1
            status = "done" if has_content else "pending" if known or rank <= INITIAL_PER_SOURCE else "skipped"
            conn.execute("INSERT OR IGNORE INTO fulltext_jobs(review_id,status,created_at) VALUES(?,?,?)",
                         (review_id, status, now))
        conn.executemany("INSERT OR IGNORE INTO fulltext_sources(book_id) VALUES(?)", [(b,) for b in seen])

    def paused_until(self) -> int:
        return int(self.db.get_setting("fulltext_paused_until", "0") or 0)

    def run_once(self, now: int | None = None) -> str:
        """最多抓取一篇，返回 done / retry / failed / paused / idle。"""
        now = int(now or time.time())
        if self.paused_until() > now:
            return "paused"
        with closing(self.db.connect()) as conn, conn:
            self.register(conn, now)
            row = conn.execute(
                """SELECT a.review_id, a.book_id, a.url, j.attempts FROM fulltext_jobs j
                   JOIN articles a ON a.review_id=j.review_id
                   WHERE j.status='pending' AND j.next_at<=? ORDER BY a.publish_at DESC LIMIT 1""", (now,)
            ).fetchone()
        if not row:
            return "idle"
        review_id, book_id, url, attempts = tuple(row)
        try:
            content, summary = self.fetch(url or article_url_from_review_id(review_id, book_id))
        except ChallengeError as exc:
            self.db.set_setting("fulltext_paused_until", str(now + PAUSE_SECONDS))
            logger.warning("Full text paused: %s", exc)
            return "paused"
        except (UnavailableError, requests.RequestException) as exc:
            attempts += 1
            status = "failed" if attempts >= MAX_ATTEMPTS else "pending"
            with closing(self.db.connect()) as conn, conn:
                conn.execute("UPDATE fulltext_jobs SET status=?,attempts=?,next_at=?,error=? WHERE review_id=?",
                             (status, attempts, now + RETRY_SECONDS, str(exc)[:200], review_id))
            return "failed" if status == "failed" else "retry"
        with closing(self.db.connect()) as conn, conn:
            conn.execute("UPDATE articles SET content_html=?, summary=CASE WHEN summary='' THEN ? ELSE summary END "
                         "WHERE review_id=?", (content, summary, review_id))
            conn.execute("UPDATE fulltext_jobs SET status='done',error='' WHERE review_id=?", (review_id,))
        return "done"

    def visible(self, articles: list[Article], now: int | None = None) -> list[Article]:
        """暂缓输出正在等正文的文章。

        许多阅读器按 guid 只收录一次，先输出空条目就再也看不到正文。已尝试失败、抓取暂停或等待超过
        ``HOLD_SECONDS`` 时照常输出，只带标题和链接。
        """
        now = int(now or time.time())
        with closing(self.db.connect()) as conn, conn:
            self.register(conn, now)
            if self.paused_until() > now:
                return articles
            held = {r[0] for r in conn.execute(
                "SELECT review_id FROM fulltext_jobs WHERE status='pending' AND attempts=0 AND created_at>?",
                (now - HOLD_SECONDS,))}
        return [a for a in articles if a.content_html or a.review_id not in held]

    def stats(self) -> dict:
        with closing(self.db.connect()) as conn:
            counts = dict(tuple(r) for r in conn.execute("SELECT status,COUNT(*) FROM fulltext_jobs GROUP BY status"))
        return {"counts": counts, "paused_until": self.paused_until(), "interval_seconds": self.interval}

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name="wechrss-fulltext", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()

    def _run(self) -> None:
        while not self._stop.wait(self.interval):
            try:
                self.run_once()
            except Exception:
                logger.exception("Full text worker error")
