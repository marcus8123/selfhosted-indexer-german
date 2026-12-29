"""Aggregator-Proxy: mehrere Newznab-Indexer + eigene DB hinter EINEM Newznab-Endpunkt.

    python -m indexer.proxy

Ablauf je Suche (t=search|tvsearch|movie):
  1. Alle Upstreams (PROXY_UPSTREAMS) parallel abfragen, Parameter inkl. imdbid/tvdbid/
     tmdbid durchreichen; dazu die eigene DB (api.search, mit TMDB-Titelauflösung).
  2. Sprache einordnen: deutsch > MULTI > unbekannt; ausdrücklich andere Sprache fliegt raus,
     unbekannt nur mit PROXY_KEEP_UNKNOWN=1.
  3. Duplikate (gleicher Release-Name) zusammenfassen – Upstream-Reihenfolge = Priorität,
     eigene DB zuletzt.
  4. Cap: höchstens PROXY_MAX_PER_TITLE Treffer je Titel + Auflösung.
  5. Eine Newznab-RSS-Antwort. Ausgefallene Upstreams (Timeout, 401, 429 …) werden
     übersprungen und im Header X-Proxy-Skipped genannt – nie Totalausfall.

t=get: das NZB wird über den Proxy geholt (Durchgriff) – die Upstream-Keys verlassen den
Proxy nie, auch nicht in Links. Keys und Upstream-URLs stehen nur im Env und werden nie
geloggt. Nur stdlib.

PROXY_UPSTREAMS: "name|https://basis-url|apikey;name2|https://…|key2" (Basis-URL ohne /api)
"""
import base64
import email.utils
import logging
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, quote, urlencode, urlparse

from . import api, config, db, normalize

log = logging.getLogger("proxy")
NS = "http://www.newznab.com/DTD/2010/feeds/attributes/"
UA = "deutsch-indexer-proxy/1.0"
PASS = ("t", "q", "cat", "season", "ep", "imdbid", "tvdbid", "tmdbid", "tvmazeid", "rid",
        "limit", "offset", "maxage")

# Sprache (feiner als normalize.GERMAN_RE, das auch multi/dual als deutsch zählt)
DE_RE = re.compile(r"(?<![a-z0-9])(?:german|deutsch|ger)(?![a-z0-9])", re.I)
MULTI_RE = re.compile(r"(?<![a-z0-9])(?:multi|dual)(?![a-z0-9])", re.I)
# nur eindeutige Szene-Sprachtags (keine Wörter wie "dan", "fin", "nor", die in Titeln vorkommen)
FOREIGN_RE = re.compile(
    r"(?<![a-z0-9])(?:french|truefrench|vff|vfq|vostfr|ita|italian|spanish|castellano|latino|esp|"
    r"dutch|flemish|nl|polish|pl|russian|rus|swedish|danish|norwegian|finnish|hungarian|czech|turkish|"
    r"hindi|tamil|telugu|korean|japanese|chinese|portuguese|brazilian|greek|hebrew|arabic|thai|"
    r"vietnamese)(?![a-z0-9])", re.I)
RANK = {"de": 0, "multi": 1, "unknown": 2}
# Nur diese Upstream-Attribute gehen an den Client – keine URLs (comments, coverurl, info …),
# keine Upstream-guids. Werte mit "://" oder "apikey" werden zusätzlich immer verworfen.
ATTR_ALLOW = {"category", "files", "grabs", "season", "episode", "tvdbid", "imdbid", "tmdbid", "tvmazeid",
              "rageid", "traktid", "tvairdate", "language", "subs", "password", "poster", "group", "genre",
              "year", "video", "audio", "resolution", "framerate", "team", "imdbtitle", "imdbyear"}
RES_RE = re.compile(r"(?<![a-z0-9])(2160p|1080[pi]|720p|576p|480p)(?![a-z0-9])", re.I)
KEY_RE = re.compile(r"^(.*?)[ ._\-\[(]+(s\d{1,2}e\d{1,3}|s\d{1,2}(?!\d)|(?:19|20)\d{2})(?![0-9])", re.I)

_cool = {}               # Upstream-Name -> Unix-Zeit, bis wann pausiert (nach 429)
_cool_lock = threading.Lock()


def upstreams():
    out = []
    for i, part in enumerate(re.split(r"[;\n]+", config.PROXY_UPSTREAMS)):
        part = part.strip()
        if not part:
            continue
        bits = [b.strip() for b in part.split("|")]
        if len(bits) != 3 or not bits[1].startswith(("http://", "https://")):
            log.warning("PROXY_UPSTREAMS: Eintrag %d ungültig (erwartet name|https://url|key) – ignoriert", i + 1)
            continue
        name = re.sub(r"[^A-Za-z0-9_-]", "", bits[0]) or f"up{i + 1}"
        out.append({"name": name, "url": bits[1].rstrip("/").removesuffix("/api"), "key": bits[2]})
    return out


def language(title):
    if DE_RE.search(title):
        return "de"
    if FOREIGN_RE.search(title):
        return "foreign"
    if MULTI_RE.search(title):
        return "multi"
    return "unknown"


def title_key(title):
    """(Titel-Kern, Auflösung) für den Cap: Name bis inkl. SxxEyy bzw. Jahr."""
    m = KEY_RE.search(title)
    base = normalize.compact(m.group(1)) + m.group(2).lower() if m else normalize.compact(title)
    r = RES_RE.search(title)
    return base, (r.group(1).lower().replace("1080i", "1080p") if r else "sd")


# ---------- Upstreams ----------

def _parse_rss(data):
    """Newznab-RSS -> Liste von Treffern. Fehlerantwort (<error>) -> ValueError."""
    root = ET.fromstring(data)
    if root.tag == "error":
        raise ValueError(f"Newznab-Fehler {root.get('code')}: {root.get('description', '')[:80]}")
    items = []
    for it in root.iter("item"):
        title = (it.findtext("title") or "").strip()
        if not title:
            continue
        attrs = [(a.get("name"), a.get("value")) for a in it.findall(f"{{{NS}}}attr")]
        ad = {}
        for n, v in attrs:
            ad.setdefault(n, v)
        enc = it.find("enclosure")
        link = it.findtext("link") or (enc.get("url") if enc is not None else "") or ""
        guid = (it.findtext("guid") or "").strip()
        uid = parse_qs(urlparse(link).query).get("id", [None])[0] or guid.rstrip("/").rsplit("/", 1)[-1]
        size = ad.get("size") or (enc.get("length") if enc is not None else 0) or 0
        try:
            pub = int(email.utils.parsedate_to_datetime(it.findtext("pubDate") or "").timestamp())
        except Exception:
            pub = 0
        safe = [(n, v) for n, v in attrs
                if n in ATTR_ALLOW and v is not None and "://" not in v and "apikey" not in v.lower()]
        items.append({"title": title, "uid": uid, "size": int(size or 0), "pub": pub,
                      "attrs": safe,
                      "category": it.findtext("category") or ""})
    return items


def _fetch(up, params):
    """-> (name, treffer | None, fehlertext | None). Fehler legen nie den ganzen Proxy lahm."""
    name = up["name"]
    with _cool_lock:
        if _cool.get(name, 0) > time.time():
            return name, None, "pausiert nach 429"
    q = {k: v for k, v in params.items() if k in PASS and v not in (None, "")}
    q["apikey"] = up["key"]
    q.setdefault("extended", "1")
    url = f"{up['url']}/api?{urlencode(q)}"
    try:
        req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/xml"})
        with urllib.request.urlopen(req, timeout=config.PROXY_TIMEOUT) as r:
            data = r.read(8_000_000)
        return name, _parse_rss(data), None
    except urllib.error.HTTPError as e:
        if e.code == 429:
            with _cool_lock:
                _cool[name] = time.time() + 60
        return name, None, f"HTTP {e.code}"
    except Exception as e:  # Timeout, DNS, kaputtes XML, Newznab-Fehler
        return name, None, (str(e)[:80] if isinstance(e, ValueError) else type(e).__name__)


def _own(params):
    """Eigene DB als Quelle (gleiche Logik wie die API inkl. TMDB-Auflösung)."""
    t = params.get("t", "search")
    rows, _total, _off = api.search(params, tv=(t == "tvsearch"), movie=(t == "movie"))
    out = []
    for r in rows:
        cat = r["category"]
        parent = cat - cat % 1000
        attrs = [("category", str(parent))] + ([("category", str(cat))] if cat != parent else [])
        attrs += [("files", str(r["files"])), ("grabs", "0"), ("poster", r["poster"] or ""), ("group", r["grp"])]
        if r["season"] is not None:
            attrs.append(("season", f"S{r['season']:02d}"))
        if r["episode"] is not None:
            attrs.append(("episode", f"E{r['episode']:02d}"))
        audio, subs = normalize.languages(r["title"])
        if audio:
            attrs.append(("language", ",".join(audio)))
        if subs:
            attrs.append(("subs", ",".join(subs)))
        out.append({"title": r["title"], "uid": str(r["id"]), "size": r["size"], "pub": r["posted"] or 0,
                    "attrs": attrs, "category": normalize.CATEGORY_NAMES.get(cat, "Other"),
                    "complete": r["complete"]})
    return out


def gather(params):
    """-> (treffer, übersprungen). Treffer tragen 'src' und 'lang'."""
    ups = upstreams()
    jobs = [(u["name"], (lambda u=u: _fetch(u, params))) for u in ups]
    if config.PROXY_SELF:
        jobs.append(("self", lambda: ("self", _own(params), None)))
    results, skipped = {}, []
    with ThreadPoolExecutor(max(1, len(jobs))) as ex:
        futs = {ex.submit(fn): name for name, fn in jobs}
        for f, name in futs.items():
            try:
                n, items, err = f.result()
            except Exception as e:
                n, items, err = name, None, type(e).__name__
            if err:
                skipped.append(f"{n}:{err}")
                log.warning("Upstream %s übersprungen: %s", n, err)
            else:
                results[n] = items
    order = [u["name"] for u in ups] + (["self"] if config.PROXY_SELF else [])
    merged = []
    for src in order:
        for it in results.get(src, []):
            it["src"] = src
            it["lang"] = language(it["title"])
            merged.append(it)
    return merged, skipped


def select(items, limit):
    """Filter -> Dedup -> Rang -> Cap."""
    keep = [i for i in items if i["lang"] in ("de", "multi") or (i["lang"] == "unknown" and config.PROXY_KEEP_UNKNOWN)]
    # Duplikate (gleicher Release-Name = dieselben Usenet-Posts): Reihenfolge der Quellen = Priorität.
    # Ausnahme: das eigene Release gewinnt, wenn es vollständig genug ist (PROXY_PREFER_SELF) –
    # dann zählt der Abruf nicht gegen die Tageslimits der Bezahl-Indexer.
    best, order = {}, []
    for i in keep:
        k = normalize.compact(i["title"])
        if k not in best:
            best[k] = i
            order.append(k)
        elif (i["src"] == "self" and best[k]["src"] != "self" and config.PROXY_PREFER_SELF
              and (i.get("complete") or 0) >= config.PROXY_SELF_MIN_COMPLETE):
            best[k] = i
    uniq = [best[k] for k in order]
    uniq.sort(key=lambda i: (RANK[i["lang"]], -i["pub"]))
    per, out = {}, []
    for i in uniq:
        k = title_key(i["title"])
        if per.get(k, 0) < config.PROXY_MAX_PER_TITLE:
            per[k] = per.get(k, 0) + 1
            out.append(i)
    return out[:limit]


# ---------- Antworten ----------

def _gid(src, uid):
    return f"{src}.{base64.urlsafe_b64encode(str(uid).encode()).decode().rstrip('=')}"


def _ungid(gid):
    src, _, b = gid.partition(".")
    try:
        return src, base64.urlsafe_b64decode(b + "=" * (-len(b) % 4)).decode()
    except Exception:
        return None, None


def rss(items, offset, base, apikey):
    x, xa = api.x, api.xa
    out = []
    for i in items:
        qs = {"t": "get", "id": _gid(i["src"], i["uid"])}
        if apikey:
            qs["apikey"] = apikey
        link = f"{base}/api?{urlencode(qs)}"
        attrs = list(i["attrs"]) + [("size", str(i["size"])), ("usenetdate", email.utils.formatdate(i["pub"], usegmt=True)),
                                    ("indexer", i["src"])]
        attr_xml = "".join(f"<newznab:attr name={xa(n)} value={xa(v)}/>" for n, v in attrs if n and v is not None)
        out.append(
            "<item>"
            f"<title>{x(i['title'])}</title>"
            f'<guid isPermaLink="false">{x(qs["id"])}</guid>'
            f"<link>{x(link)}</link>"
            f"<pubDate>{email.utils.formatdate(i['pub'], usegmt=True)}</pubDate>"
            f"<category>{x(i.get('category') or '')}</category>"
            f'<enclosure url={xa(link)} length="{i["size"]}" type="application/x-nzb"/>'
            f"{attr_xml}</item>")
    # xmlns:newznab genau EINMAL (doppelte Deklaration bricht manche Clients)
    return ('<?xml version="1.0" encoding="UTF-8"?>\n'
            '<rss version="2.0" xmlns:atom="http://www.w3.org/2005/Atom" xmlns:newznab="' + NS + '">'
            "<channel><title>Deutsch-Index (Proxy)</title><description>Deutsch-Index (Proxy)</description>"
            f"<link>{x(base)}</link>"
            f'<newznab:response offset="{offset}" total="{offset + len(items)}"/>'
            + "".join(out) + "</channel></rss>\n")


def caps_xml():
    cats = []
    for b, name in ((2000, "Movies"), (5000, "TV")):
        subs = "".join(f'<subcat id="{b + o}" name="{n}"/>' for o, n in ((30, "SD"), (40, "HD"), (45, "UHD")))
        cats.append(f'<category id="{b}" name="{name}">{subs}</category>')
    return ('<?xml version="1.0" encoding="UTF-8"?>\n<caps>'
            '<server version="1.0" title="Deutsch-Index (Proxy)"/>'
            f'<limits max="{config.MAX_RESULTS}" default="{config.MAX_RESULTS}"/>'
            '<registration available="no" open="no"/><searching>'
            '<search available="yes" supportedParams="q"/>'
            '<tv-search available="yes" supportedParams="q,season,ep,tvdbid,imdbid,tmdbid"/>'
            '<movie-search available="yes" supportedParams="q,imdbid,tmdbid,year"/>'
            '<audio-search available="no" supportedParams=""/><book-search available="no" supportedParams=""/>'
            f"</searching><categories>{''.join(cats)}</categories></caps>\n")


def get_nzb(gid):
    """-> (bytes, dateiname) | (None, fehler)."""
    src, uid = _ungid(gid)
    if src is None:
        return None, "ungültige id"
    if src == "self":
        body, title = api.nzb_xml(int(uid)) if uid.isdigit() else (None, None)
        return (body.encode(), title) if body else (None, "nicht gefunden")
    up = next((u for u in upstreams() if u["name"] == src), None)
    if not up:
        return None, "Upstream unbekannt"
    url = f"{up['url']}/api?{urlencode({'t': 'get', 'id': uid, 'apikey': up['key']})}"
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}),
                                    timeout=max(config.PROXY_TIMEOUT, 30)) as r:
            data = r.read(50_000_000)
            cd = r.headers.get("Content-Disposition", "")
    except urllib.error.HTTPError as e:
        return None, f"{src}: HTTP {e.code}"
    except Exception as e:
        return None, f"{src}: {type(e).__name__}"
    if data.lstrip()[:6] == b"<error":
        return None, f"{src}: Newznab-Fehler"
    m = re.search(r'filename\*?=(?:UTF-8\'\')?"?([^";]+)', cd)
    return data, urllib.parse.unquote(m.group(1)) if m else f"{src}-{uid}"


class Handler(BaseHTTPRequestHandler):
    server_version = "DeutschIndexProxy/1.0"

    def log_message(self, fmt, *args):  # Query-Strings enthalten den Client-Key -> nur Pfad + t
        pass

    def send(self, body, ctype="application/xml; charset=utf-8", status=200, headers=None):
        data = body if isinstance(body, bytes) else body.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    def do_HEAD(self):
        self.do_GET()

    def do_GET(self):
        url = urlparse(self.path)
        if url.path == "/health":
            return self.send("ok\n", "text/plain")
        if url.path.rstrip("/") not in ("", "/api", "/api/api"):
            return self.send("not found\n", "text/plain", 404)
        p = {k: v[0] for k, v in parse_qs(url.query).items()}
        t = p.get("t", "").lower()
        if t == "caps":
            return self.send(caps_xml())
        key = config.PROXY_API_KEY or config.API_KEY
        apikey = p.get("apikey", "")
        if key and apikey != key:
            return self.send(api.error_xml(100, "Incorrect user credentials"))
        base = config.PROXY_PUBLIC_URL or f"http://{self.headers.get('Host', f'localhost:{config.LISTEN_PORT}')}"
        try:
            if t in ("search", "tvsearch", "movie"):
                t0 = time.time()
                p["t"] = t
                items, skipped = gather(p)
                limit = min(api._int(p.get("limit")) or config.MAX_RESULTS, config.MAX_RESULTS)
                chosen = select(items, limit)
                log.info("t=%s: %d Treffer aus %d Rohtreffern in %.1fs%s", t, len(chosen), len(items),
                         time.time() - t0, f" (übersprungen: {', '.join(skipped)})" if skipped else "")
                hdr = {"X-Proxy-Skipped": ", ".join(skipped)} if skipped else None
                return self.send(rss(chosen, max(api._int(p.get("offset")) or 0, 0), base, apikey), headers=hdr)
            if t in ("get", "getnzb"):
                data, info = get_nzb(p.get("id", ""))
                if data is None:
                    log.warning("t=get fehlgeschlagen: %s", info)
                    return self.send(api.error_xml(300, f"No such item ({info})"))
                fname = re.sub(r'[\\/:*?"<>|]+', "_", info)
                fname = fname if fname.lower().endswith(".nzb") else fname + ".nzb"
                return self.send(data, "application/x-nzb; charset=utf-8",
                                 headers={"Content-Disposition": f"attachment; filename*=UTF-8''{quote(fname)}"})
            if not t:
                return self.send(api.error_xml(200, "Missing parameter (t)"))
            return self.send(api.error_xml(202, f"No such function ({t})"))
        except Exception as e:
            log.exception("Proxy-Fehler bei t=%s", t)
            return self.send(api.error_xml(900, f"Server error: {type(e).__name__}"), status=500)


def main():
    config.setup_logging()
    c = db.connect()  # Schema/Migration einmal beim Start (eigene DB als Quelle)
    db.reparse(c)
    c.close()
    ups = upstreams()
    log.info("Proxy: %d Upstreams (%s)%s", len(ups), ", ".join(u["name"] for u in ups) or "–",
             " + eigene DB" if config.PROXY_SELF else "")
    srv = ThreadingHTTPServer((config.API_HOST, config.LISTEN_PORT), Handler)
    srv.daemon_threads = True
    srv.serve_forever()


if __name__ == "__main__":
    main()
