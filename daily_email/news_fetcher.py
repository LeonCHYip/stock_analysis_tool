"""
news_fetcher.py -- Google News RSS headlines for the daily close newsletter.

Google News exposes an undocumented RSS search endpoint that supports a
`when:<N>h` recency operator, which is how the newsletter restricts itself to
headlines from the last 48 hours.  Yahoo's search endpoint was evaluated and
rejected: it mostly returns evergreen "analysis" pieces that have nothing to do
with the day's move.

Nothing here raises.  A failed fetch returns an empty list so that one bad
ticker can never abort the newsletter.
"""

from __future__ import annotations

import html
import re
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime

_RSS = "https://news.google.com/rss/search"
_UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36"

# Politeness delay between consecutive Google News requests. ~20 movers per run
# is well inside anything Google throttles, but the newsletter is unattended so
# it should not hammer.
_DELAY_S = 0.3
_TIMEOUT_S = 20

_last_request_at = 0.0


def _throttle() -> None:
    global _last_request_at
    wait = _DELAY_S - (time.monotonic() - _last_request_at)
    if wait > 0:
        time.sleep(wait)
    _last_request_at = time.monotonic()


def _clean_title(title: str) -> tuple[str, str]:
    """Google News appends ' - <Publisher>' to every headline. Split it off so
    the publisher can be rendered separately. Returns (headline, publisher)."""
    title = html.unescape(title or "").strip()
    m = re.match(r"^(.*)\s+-\s+([^-]+)$", title)
    if m:
        return m.group(1).strip(), m.group(2).strip()
    return title, ""


def _parse_pubdate(raw: str | None) -> datetime | None:
    if not raw:
        return None
    try:
        dt = parsedate_to_datetime(raw)
    except (TypeError, ValueError):
        return None
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def _age_label(dt: datetime | None) -> str:
    if dt is None:
        return ""
    delta = datetime.now(timezone.utc) - dt
    hours = delta.total_seconds() / 3600.0
    if hours < 1:
        return f"{max(int(delta.total_seconds() // 60), 1)}m ago"
    if hours < 24:
        return f"{int(hours)}h ago"
    return f"{int(hours // 24)}d ago"


def fetch_headlines(query: str, hours: int = 48, limit: int = 3) -> list[dict]:
    """Return up to `limit` Google News items for `query`, newest first.

    Each item: {title, publisher, link, published (datetime|None), age}.
    Returns [] on any failure -- callers render "no recent news" instead.
    """
    if not query:
        return []

    q = urllib.parse.quote_plus(f"{query} when:{hours}h")
    url = f"{_RSS}?q={q}&hl=en-US&gl=US&ceid=US:en"

    try:
        _throttle()
        req = urllib.request.Request(url, headers={"User-Agent": _UA})
        with urllib.request.urlopen(req, timeout=_TIMEOUT_S) as resp:
            raw = resp.read()
        root = ET.fromstring(raw)
    except (urllib.error.URLError, ET.ParseError, OSError, ValueError):
        return []

    # Google's `when:` filter is applied server-side, but it has been seen to
    # leak slightly older items, so the cutoff is enforced here too.
    cutoff = datetime.now(timezone.utc) - timedelta(hours=hours)

    items: list[dict] = []
    for node in root.findall(".//item"):
        title, publisher = _clean_title(node.findtext("title") or "")
        if not title:
            continue
        published = _parse_pubdate(node.findtext("pubDate"))
        if published is not None and published < cutoff:
            continue
        items.append({
            "title": title,
            "publisher": publisher or (node.findtext("source") or "").strip(),
            "link": (node.findtext("link") or "").strip(),
            "published": published,
            "age": _age_label(published),
        })

    items.sort(key=lambda it: it["published"] or datetime.min.replace(tzinfo=timezone.utc), reverse=True)
    return items[:limit]


def build_query(ticker: str, name: str | None) -> str:
    """Company name is far more targeted than a bare ticker (which collides with
    unrelated acronyms), so prefer it and keep the ticker only as a fallback."""
    name = (name or "").strip()
    if name:
        # Trim corporate suffixes -- they add nothing and dilute the match.
        name = re.sub(r"\b(Inc|Corp|Corporation|Incorporated|Company|Co|Ltd|plc|PLC|Holdings|Group|NV|SA|AG)\b\.?,?\s*$",
                      "", name).strip().rstrip(",")
    if name:
        return f'"{name}" stock'
    return f"{ticker} stock"


# ─────────────────────────────────────────────────────────────────────────────
# Article bodies
# ─────────────────────────────────────────────────────────────────────────────
# Google News RSS is excellent for *finding* relevant, recent stories, but its
# links are JS redirects whose real URL is encoded in the article id -- neither
# base64-decoding the id nor Google's batchexecute resolver works any more, so
# those links cannot be followed to fetch text.
#
# Yahoo (search API) and Finviz return DIRECT links, so they are the body
# sources. All three are merged and de-duplicated by title.

import concurrent.futures
import json as _json

_BODY_TIMEOUT_S = 10
_MAX_BODY_CHARS = 1500
_MAX_PAGE_BYTES = 2_000_000
_FETCH_WORKERS = 24


def _strip(fragment: str) -> str:
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", "", fragment))).strip()


def extract_article_text(raw_html: str) -> str:
    """Pull the article body out of a page, preferring structured markup.

    A naive <p> sweep picks up navigation chrome ("Skip to main content",
    market tickers, subscribe prompts), so JSON-LD and <article> are tried
    first and the plain sweep is never used.
    """
    for m in re.finditer(r"(?is)<script[^>]+application/ld\+json[^>]*>(.*?)</script>", raw_html):
        try:
            data = _json.loads(m.group(1).strip())
        except Exception:
            continue
        for node in (data if isinstance(data, list) else [data]):
            if isinstance(node, dict):
                body = node.get("articleBody")
                if isinstance(body, str) and len(body) > 250:
                    return _strip(body)

    art = re.search(r"(?is)<article[^>]*>(.*?)</article>", raw_html)
    if art:
        paras = re.findall(r"(?is)<p[^>]*>(.*?)</p>", art.group(1))
        text = _strip(" ".join(paras))
        if len(text) > 250:
            return text

    m = re.search(r'(?is)<meta[^>]+property=["\']og:description["\'][^>]+content=["\'](.*?)["\']',
                  raw_html)
    return _strip(m.group(1)) if m else ""


# Chrome that survives structured extraction on Yahoo-hosted pages. Left in
# place it would consume most of the per-article character budget before any
# real reporting is reached.
_BOILERPLATE = [
    r"Explore stocks on \w+",
    r"Trading disclosure",
    r"The above button links to [^.]+\.",
    r"Yahoo Finance is not a broker-dealer[^.]*\.",
    r"Oops, something went wrong",
    r"Skip to (navigation|main content|right column)",
    r"U\.S\. markets (open|close) in [^.]{0,30}",
    r"\b\d+ min read\b",
    r"(Mon|Tue|Wed|Thu|Fri|Sat|Sun), \w+ \d{1,2}, \d{4} at [\d:]+ ?[AP]M [A-Z]{2,4}",
    r"Sign in to access your portfolio",
    r"Story Continues",
    r"Coinbase pays us for certain activity[^.]*\.",
    r"Prices displayed are informational[^.]*\.",
    r"Trade \w{1,6} on Coinbase",
]
_BOILERPLATE_RE = re.compile("|".join(_BOILERPLATE), re.I)


def scrub_boilerplate(text: str) -> str:
    return re.sub(r"\s+", " ", _BOILERPLATE_RE.sub(" ", text)).strip()


def _fetch_body(url: str) -> str:
    try:
        req = urllib.request.Request(url, headers={"User-Agent": _UA})
        with urllib.request.urlopen(req, timeout=_BODY_TIMEOUT_S) as resp:
            # Yahoo article pages run ~800 KB; a smaller cap truncates before
            # </article> and silently degrades the body to a meta description.
            raw = resp.read(_MAX_PAGE_BYTES).decode("utf-8", errors="replace")
        return scrub_boilerplate(extract_article_text(raw))[:_MAX_BODY_CHARS]
    except Exception:
        return ""


def fetch_yahoo_news(ticker: str, hours: int = 48, limit: int = 10) -> list[dict]:
    """Recent stories for one ticker from Yahoo, with direct links.

    Source: Yahoo's search API (v1/finance/search, via yfinance's `yf.Search`).
    Until 2026-09-30 this used `yf.Ticker(t).news`, which posts to Yahoo's
    `finance.yahoo.com/xhr/ncp` endpoint. That endpoint has answered HTTP 404
    since 2026-10-01; yfinance swallows it and returns [], so every newsletter
    from Oct 1 to Dec 8 went out with ZERO article bodies ("bodies: 0/N") and
    nothing flagged it. The search API returns the same Yahoo stories, each
    tagged with `relatedTickers`, and its links are mostly Yahoo-hosted copies
    (finance.yahoo.com/...), whose text extracts reliably: 32/36 in testing
    vs 0/13 for paywalled publisher links (Barron's, WSJ, MarketWatch).

    Uses yfinance, which routes through curl_cffi/libcurl-impersonate (Yahoo
    wants the cookie/crumb handshake). libcurl-impersonate has aborted the
    process (SIGABRT inside SSL_write) during a live run while Yahoo was
    rate-limiting. A native abort cannot be caught in Python, which is why
    callers run this module as a SUBPROCESS -- see __main__ below and
    daily_close.attach_news.
    """
    try:
        import yfinance as yf
        raw = yf.Search(ticker, max_results=0, news_count=max(limit, 10),
                        include_research=False, raise_errors=False).news or []
    except Exception:
        return []

    cutoff = datetime.now(timezone.utc) - timedelta(hours=hours)
    items: list[dict] = []
    for c in raw:
        title = (c.get("title") or "").strip()
        link = (c.get("link") or "").strip()
        if not title or not link:
            continue
        # A symbol search can surface stories that merely mention the string.
        # Keep a story only if Yahoo tags it with this ticker (or tags nothing).
        related = c.get("relatedTickers") or []
        if related and ticker.upper() not in {str(r).upper() for r in related}:
            continue
        published = None
        if c.get("providerPublishTime"):
            try:
                published = datetime.fromtimestamp(float(c["providerPublishTime"]), timezone.utc)
            except (TypeError, ValueError, OSError):
                published = None
        if published is not None and published < cutoff:
            continue
        items.append({"title": title, "publisher": str(c.get("publisher") or ""),
                      "link": link, "published": published,
                      "age": _age_label(published), "body": ""})
    items.sort(key=lambda it: it["published"] or datetime.min.replace(tzinfo=timezone.utc),
               reverse=True)
    return items[:limit]


# Finviz quote-page news table: a second, independent source that needs only
# plain urllib (cannot abort), so it also serves the crash-proof retry pass.
# Most of its links are Yahoo-hosted copies (42/42 extracted in testing);
# relative /news/... links are Finviz's own pages with no extractable body and
# are kept as headlines only. Row times are US/Eastern: the first row of each
# day reads "Dec-08-26 01:28PM" (or "Today 12:58AM"), later rows "12:53AM".
_FINVIZ_QUOTE = "https://finviz.com/quote.ashx?t={t}&p=d"
_FINVIZ_DELAY_S = 0.5
_last_finviz_at = 0.0


def _finviz_throttle() -> None:
    global _last_finviz_at
    wait = _FINVIZ_DELAY_S - (time.monotonic() - _last_finviz_at)
    if wait > 0:
        time.sleep(wait)
    _last_finviz_at = time.monotonic()


def fetch_finviz_news(ticker: str, hours: int = 48, limit: int = 10) -> list[dict]:
    """Recent stories for one ticker from Finviz's news table. Never raises."""
    from zoneinfo import ZoneInfo
    et = ZoneInfo("America/New_York")
    try:
        _finviz_throttle()
        req = urllib.request.Request(_FINVIZ_QUOTE.format(t=urllib.parse.quote(ticker)),
                                     headers={"User-Agent": _UA})
        with urllib.request.urlopen(req, timeout=_TIMEOUT_S) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
    except Exception:
        return []
    tbl = re.search(r'(?s)id="news-table"(.*?)</table>', raw)
    if not tbl:
        return []

    cutoff = datetime.now(timezone.utc) - timedelta(hours=hours)
    day = None
    items: list[dict] = []
    for row in re.findall(r"(?s)<tr[^>]*>(.*?)</tr>", tbl.group(1)):
        cell = re.search(r"(?s)<td[^>]*>(.*?)</td>", row)
        a = re.search(r'(?s)<a[^>]+class="tab-link-news"[^>]+href="([^"]+)"[^>]*>(.*?)</a>', row)
        if not cell or not a:
            continue
        stamp = _strip(cell.group(1))
        m = re.match(r"(?:(Today|[A-Z][a-z]{2}-\d{2}-\d{2})\s+)?(\d{1,2}:\d{2}[AP]M)$", stamp)
        if not m:
            continue
        if m.group(1) == "Today":
            day = datetime.now(et).date()
        elif m.group(1):
            try:
                day = datetime.strptime(m.group(1), "%b-%d-%y").date()
            except ValueError:
                continue
        if day is None:
            continue
        try:
            t = datetime.strptime(m.group(2), "%I:%M%p").time()
        except ValueError:
            continue
        published = datetime.combine(day, t, tzinfo=et).astimezone(timezone.utc)
        if published < cutoff:
            break                                  # rows are newest-first
        link = html.unescape(a.group(1))
        if link.startswith("/"):
            link = "https://finviz.com" + link
        pub = re.search(r"(?s)news-link-right.*?<span>\(?(.*?)\)?</span>", row)
        items.append({"title": _strip(a.group(2)),
                      "publisher": _strip(pub.group(1)) if pub else "Finviz",
                      "link": link, "published": published,
                      "age": _age_label(published), "body": ""})
        if len(items) >= limit:
            break
    return items


def _fetchable(link: str) -> bool:
    """Links whose text has extracted reliably in testing."""
    return "finance.yahoo.com/" in link


def _norm_title(t: str) -> str:
    return re.sub(r"[^a-z0-9]+", "", (t or "").lower())[:70]


def gather_meta(ticker: str, name: str | None, hours: int = 48,
                max_articles: int = 6, use_yahoo: bool = True) -> list[dict]:
    """Merge Google News + Yahoo results, WITHOUT fetching bodies (fast).

    Google supplies breadth and recency ranking; Yahoo supplies followable
    links. Items whose body cannot be retrieved still carry their headline,
    which is often enough on its own ("Why X Stock Is Jumping as ...").

    use_yahoo=False is the crash-proof mode: Google News goes through plain
    urllib, so nothing touches libcurl-impersonate and nothing can abort.
    """
    google = fetch_headlines(build_query(ticker, name), hours=hours, limit=max_articles)
    yahoo = fetch_yahoo_news(ticker, hours=hours, limit=max_articles) if use_yahoo else []
    # Finviz fills in when Yahoo is thin or unavailable (and always in the
    # crash-proof retry mode, since it needs no curl_cffi).
    finviz = (fetch_finviz_news(ticker, hours=hours, limit=max_articles)
              if len([y for y in yahoo if _fetchable(y["link"])]) < 3 else [])

    merged: list[dict] = []
    seen: set[str] = set()
    for item in yahoo + finviz + google:   # direct, fetchable links first
        key = _norm_title(item["title"])
        if key and key not in seen:
            seen.add(key)
            merged.append({**item, "body": item.get("body", "")})
    return merged[:max_articles]


def fill_bodies(articles: list[dict], deadline_s: float = 180.0) -> int:
    """Fetch article text for many articles at once, bounded by a wall clock.

    One shared pool across EVERY ticker rather than a pool per ticker: per-ticker
    pools ran serially and cost ~40 s each, which overran the caller's timeout
    at 20 tickers. Whatever has not returned by the deadline keeps its headline
    and an empty body.
    """
    # Google News links are unfollowable redirects and Finviz's own /news/
    # pages carry no extractable body, so neither is worth a pool slot.
    targets = [a for a in articles if a.get("link")
               and "news.google.com" not in a["link"]
               and not a["link"].startswith("https://finviz.com/news/")]
    if not targets:
        return 0

    done = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=_FETCH_WORKERS) as pool:
        futures = {pool.submit(_fetch_body, a["link"]): a for a in targets}
        try:
            for fut in concurrent.futures.as_completed(futures, timeout=deadline_s):
                try:
                    body = fut.result()
                except Exception:
                    body = ""
                if body:
                    futures[fut]["body"] = body
                    done += 1
        except concurrent.futures.TimeoutError:
            pass
        for fut in futures:                      # never block on stragglers
            fut.cancel()
    return done


def gather_with_bodies(ticker: str, name: str | None, hours: int = 48,
                       max_articles: int = 6) -> list[dict]:
    """Single-ticker convenience wrapper (metadata + bodies)."""
    arts = gather_meta(ticker, name, hours=hours, max_articles=max_articles)
    fill_bodies(arts)
    return arts



# ─────────────────────────────────────────────────────────────────────────────
# Subprocess entry point
# ─────────────────────────────────────────────────────────────────────────────
# Run as: python news_fetcher.py  with a JSON spec on stdin, JSON LINES on
# stdout. Isolates the curl_cffi-backed Yahoo calls so a native abort takes
# down only this child.
#
# Output is streamed, one flushed line per ticker as its headlines arrive, then
# a final line carrying the bodies:
#   {"ticker": "AMD", "articles": [...]}     (headlines, no bodies)
#   {"final": {"AMD": [...], ...}}           (everything, with bodies)
# Writing a single blob at the end meant an abort on ticker 40 of 47 threw
# away the 39 already fetched -- 2026-09-28 went out with no news at all. Now
# the parent keeps every line that made it out and retries only the rest.

def _public(arts: list[dict]) -> list[dict]:
    """JSON-safe copy. `published` is KEPT, as an ISO-8601 UTC string: it used
    to be dropped here, leaving the parent only a run-relative "2h ago", so
    nothing downstream could tell a pre-close story from a post-close one and
    Gemini attributed MRVL's up day to acquisition news published after the
    close (Oct 2026)."""
    out = []
    for a in arts:
        b = dict(a)
        p = b.get("published")
        b["published"] = p.astimezone(timezone.utc).isoformat() if p else None
        out.append(b)
    return out


def _cli_main() -> int:
    import sys

    def emit(obj: dict) -> None:
        sys.stdout.write(_json.dumps(obj) + "\n")
        sys.stdout.flush()               # must reach the pipe before any abort

    try:
        spec = _json.loads(sys.stdin.read())
        hours = int(spec.get("hours", 48))
        limit = int(spec.get("limit", 6))
        deadline = float(spec.get("body_deadline", 180))
        use_yahoo = bool(spec.get("yahoo", True))
        # bodies_for narrows the expensive phase. Headlines are cheap (one RSS
        # call per ticker); article bodies are not, and they all share ONE pool
        # under a single wall-clock deadline. Widening the ticker list without
        # narrowing the body list just means more articles competing for the
        # same seconds, so tickers that only feed a sector summary ask for
        # headlines and skip the fetch.
        movers = spec.get("movers", [])
        bodies_for = spec.get("bodies_for")
        want_bodies = set(bodies_for) if bodies_for is not None else {
            m["ticker"] for m in movers}

        out, every = {}, []
        for m in movers:
            arts = gather_meta(m["ticker"], m.get("name"), hours=hours,
                               max_articles=limit, use_yahoo=use_yahoo)
            out[m["ticker"]] = arts
            emit({"ticker": m["ticker"], "articles": _public(arts)})
            if m["ticker"] in want_bodies:
                every.extend(arts)
        filled = fill_bodies(every, deadline_s=deadline)
        sys.stderr.write(f"bodies: {filled}/{len(every)} "
                         f"({len(want_bodies)}/{len(movers)} tickers)\n")
        emit({"final": {t: _public(arts) for t, arts in out.items()}})
        return 0
    except Exception as exc:
        sys.stderr.write(f"{type(exc).__name__}: {exc}")
        return 1


if __name__ == "__main__":
    raise SystemExit(_cli_main())
