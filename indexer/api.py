"""Newznab-API (http.server): t=caps | search | tvsearch | movie | get/getnzb.

python -m indexer.api
"""
import email.utils
import logging
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, quote, urlencode, urlparse
from xml.sax.saxutils import escape, quoteattr

from . import config, db, normalize, tmdb

log = logging.getLogger("api")
_local = threading.local()
INVALID_XML = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\ud800-\udfff￾￿]")


def x(s):
    return escape(INVALID_XML.sub("", str(s)))


def xa(s):
    return quoteattr(INVALID_XML.sub("", str(s)))


def get_db():
    if not hasattr(_local, "db"):
        _local.db = db.connect(migrate=False)  # Anfrage: nie schreiben/migrieren (Sperren!)
    return _local.db


def error_xml(code, desc):
    return f'<?xml version="1.0" encoding="UTF-8"?>\n<error code="{code}" description={xa(desc)}/>\n'


def caps_xml():
    cats = []
    for base, name in ((2000, "Movies"), (5000, "TV")):
        subs = "".join(
            f'<subcat id="{base + o}" name="{n}"/>' for o, n in ((30, "SD"), (40, "HD"), (45, "UHD"))
        )
        cats.append(f'<category id="{base}" name="{name}">{subs}</category>')
    return (
        '<?xml version="1.0" encoding="UTF-8"?>\n<caps>'
        '<server version="1.0" title="Deutsch-Indexer"/>'
        f'<limits max="{config.MAX_RESULTS}" default="{config.MAX_RESULTS}"/>'
        '<registration available="no" open="no"/>'
        "<searching>"
        '<search available="yes" supportedParams="q"/>'
        + ('<tv-search available="yes" supportedParams="q,season,ep,tvdbid,imdbid,tmdbid"/>'
           '<movie-search available="yes" supportedParams="q,imdbid,tmdbid,year"/>'
           if config.TMDB_API_KEY else
           '<tv-search available="yes" supportedParams="q,season,ep"/>'
           '<movie-search available="yes" supportedParams="q,year"/>') +
        '<audio-search available="no" supportedParams=""/>'
        '<book-search available="no" supportedParams=""/>'
        "</searching>"
        f"<categories>{''.join(cats)}</categories>"
        "</caps>\n"
    )


def _int(v):
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def _text_filter(q):
    """Query → [(spalte, LIKE-Muster)]. Tokens sind nach compact() nur a-z0-9."""
    out = []
    for tok in re.split(r"[^\w]+", q):
        tok = normalize.compact(tok)
        if not tok:
            continue
        if len(tok) >= 4:
            # langes Token: Substring im kompakten Titel ("film" findet "Filme")
            out.append(("title_compact", f"%{tok}%"))
        else:
            # kurzes Token (<= 3): nur Wortanfang via title_words ("ray" findet nicht "bluray")
            out.append(("title_words", f"%|{tok}%"))
    return out


def _text_clause(q, use_fts):
    """Eine Suchalternative -> (SQL, args) mit UND über alle Tokens; (None, []) ohne Tokens."""
    parts, args, match = [], [], []
    for col, pat in _text_filter(q):
        core = pat.strip("%")
        if use_fts and len(core) >= 3:
            # Trigram-Phrase = exakt dieselbe Substring-Semantik wie LIKE '%core%',
            # aber direkt aus dem Index (ohne Nachprüfung in releases)
            match.append(f'{col} : "{core}"')
        else:
            # < 3 Zeichen kann Trigram nicht indizieren (oder kein FTS): klassisches LIKE
            parts.append(f"{col} LIKE ?")
            args.append(pat)
    if match:
        parts.append("id IN (SELECT rowid FROM releases_fts WHERE releases_fts MATCH ?)")
        args.append(" AND ".join(match))
    return ("(" + " AND ".join(parts) + ")", args) if parts else (None, [])


ID_PARAMS = ("imdbid", "tmdbid", "tvdbid")
YEAR_TAIL = re.compile(r"[\s._-](?:19|20)\d{2}$")
# t=search mit Folge am Ende (AIOStreams "Forced Query": "emily in paris S06E10" / "… S06")
SXE_TAIL = re.compile(r"[\s._-]+s(\d{1,2})(?:[\s._-]?e(\d{1,3}))?$", re.I)
DATE_EP = re.compile(r"^(\d{1,2})/(\d{1,2})$")  # Datums-Serien: season=YYYY&ep=MM/DD


def search(params, tv=False, movie=False, _strict_year=True):
    where, args = [], []
    params = dict(params)
    q = params.get("q", "").strip()
    conn = get_db()
    limit = min(_int(params.get("limit")) or config.MAX_RESULTS, config.MAX_RESULTS)
    offset = max(_int(params.get("offset")) or 0, 0)
    year = _int(params.get("year"))
    if movie and year and q and not YEAR_TAIL.search(q):
        q = f"{q} {year}"  # year-Parameter wie "Titel Jahr" behandeln
    tv_like = tv
    if not tv and not movie and q:
        m = SXE_TAIL.search(q)
        if m and m.start() > 0:  # "titel S06E10" -> Serie mit Staffel/Folge-Filter
            q = q[:m.start()].strip()
            params.setdefault("season", m.group(1))
            if m.group(2):
                params.setdefault("ep", m.group(2))
            tv_like = True
    # Suchalternativen: q und – bei ID-Suche – deutscher + Originaltitel von TMDB (ODER-verknüpft)
    alts = [q] if q else []
    year_applied = False
    if (tv or movie) and any(params.get(k, "").strip() for k in ID_PARAMS):
        res = tmdb.resolve(conn, "tv" if tv else "movie", params)
        if res:
            titles = res["titles"]
            if movie and _strict_year and (res.get("year") or year):
                # Film per ID: mit Jahr, damit ein Remake gleichen Namens nicht mitkommt
                # (findet das nichts, unten ein zweiter Versuch ohne Jahr)
                y = res.get("year") or year
                titles = [t if YEAR_TAIL.search(t) else f"{t} {y}" for t in titles]
                year_applied = True
            seen = {normalize.compact(a) for a in alts}
            alts += [t for t in titles if normalize.compact(t) not in seen]
        elif not q:
            # nur eine ID, kein Titel und keine Auflösung: lieber nichts als die neuesten 100
            log.info("ID-Suche ohne Titel nicht auflösbar (%s) – keine Treffer",
                     ",".join(k for k in ID_PARAMS if params.get(k)))
            return [], 0, offset
    elif q and (tv_like or movie or YEAR_TAIL.search(q)):
        # nur Freitext (z. B. AIOStreams "revenge 2026"): englischen/Originaltitel über TMDB in
        # den deutschen Titel übersetzen; t=search nur mit Jahr am Ende -> als Film
        kind = "tv" if tv_like else "movie"
        seen = {normalize.compact(a) for a in alts}
        for t in tmdb.query_titles(conn, kind, q):
            if normalize.compact(t) not in seen:
                seen.add(normalize.compact(t))
                alts.append(t)
    elif q:
        # allgemeine Suche ohne Jahr/Folge: nur übersetzen, wenn der Titel bei TMDB EINDEUTIG ist
        _kind, titles = tmdb.unique_titles(conn, q)
        seen = {normalize.compact(a) for a in alts}
        for t in titles:
            if normalize.compact(t) not in seen:
                seen.add(normalize.compact(t))
                alts.append(t)
    # Schreibvarianten: Umlaute ohne e ("Konig"), "&" / "und" / "and"
    expanded, seen = [], set()
    for a in alts:
        for v in normalize.title_variants(a):
            if normalize.compact(v) not in seen:
                seen.add(normalize.compact(v))
                expanded.append(v)
    alts = expanded
    use_fts = db.has_fts(conn)
    clauses = []
    for a in alts:
        sql, a_args = _text_clause(a, use_fts)
        if sql:
            clauses.append(sql)
            args += a_args
    if clauses:
        where.append("(" + " OR ".join(clauses) + ")")
    date_ep = DATE_EP.match(str(params.get("ep", "")).strip()) if tv_like else None
    if date_ep and (_int(params.get("season")) or 0) >= 1900:
        # Datums-Serie (Talkshow, Nachrichten): "Show.2026.12.24…" statt Staffel/Folge
        d = f"{_int(params['season']):04d}{int(date_ep.group(1)):02d}{int(date_ep.group(2)):02d}"
        where.append("title_compact LIKE ?")
        args.append(f"%{d}%")
    elif tv_like:
        season, ep = _int(params.get("season")), _int(params.get("ep"))
        if season is not None:
            if ep is not None and clauses:
                # Titel ist bekannt: auch Folgen ohne Staffelangabe (Doku-Reihen "Titel.E03") zählen
                where.append("(season=? OR season IS NULL)")
            else:
                where.append("season=?")
            args.append(season)
        if ep is not None:
            # Mehrfachfolgen (S01E01-E03) decken alle Folgen im Bereich ab
            where.append("episode <= ? AND COALESCE(episode_end, episode) >= ?")
            args += [ep, ep]
        if season is None and ep is None and not alts:
            where.append("category BETWEEN 5000 AND 5999")
    cats = [c for c in (_int(c) for c in params.get("cat", "").split(",")) if c]
    if cats:
        ors = []
        for c in cats:
            if c % 1000 == 0:
                ors.append("category BETWEEN ? AND ?")
                args += [c, c + 999]
            else:
                ors.append("category=?")
                args.append(c)
        where.append("(" + " OR ".join(ors) + ")")
    # Bruchstücke ausblenden (NZB würde beim Download scheitern).
    # Unbenannte (obfuskierte) Pseudos sind hier unsichtbar, bis die Deobfuskation sie benennt.
    where.append(db.VISIBLE_SQL)
    args += db.visible_args()
    maxage = _int(params.get("maxage"))
    if maxage:
        where.append("posted >= ?")
        args.append(int(time.time()) - maxage * 86400)
    sql_where = " WHERE " + " AND ".join(where) if where else ""
    total = conn.execute(f"SELECT COUNT(*) FROM releases{sql_where}", args).fetchone()[0]
    if not total and year_applied:
        return search(params, tv=tv, movie=movie, _strict_year=False)
    rows = conn.execute(
        f"SELECT * FROM releases{sql_where} ORDER BY posted DESC LIMIT ? OFFSET ?", args + [limit, offset]
    ).fetchall()
    return rows, total, offset


def rss_xml(rows, total, offset, base, apikey):
    items = []
    for r in rows:
        qs = {"t": "get", "id": r["id"]}
        if apikey:
            qs["apikey"] = apikey
        link = f"{base}/api?{urlencode(qs)}"
        cat = r["category"]
        parent = cat - cat % 1000
        attrs = [("category", parent)] + ([("category", cat)] if cat != parent else [])
        attrs += [("size", r["size"]), ("files", r["files"]), ("grabs", 0), ("poster", r["poster"] or ""),
                  ("group", r["grp"]), ("usenetdate", email.utils.formatdate(r["posted"], usegmt=True))]
        if r["season"] is not None:
            attrs.append(("season", f"S{r['season']:02d}"))
        if r["episode"] is not None:
            attrs.append(("episode", f"E{r['episode']:02d}"))
        audio, subs = normalize.languages(r["title"])
        if audio:
            attrs.append(("language", ",".join(audio)))
        if subs:
            attrs.append(("subs", ",".join(subs)))
        attr_xml = "".join(f"<newznab:attr name={xa(n)} value={xa(v)}/>" for n, v in attrs)
        items.append(
            "<item>"
            f"<title>{x(r['title'])}</title>"
            f'<guid isPermaLink="false">{r["id"]}</guid>'
            f"<link>{x(link)}</link>"
            f"<pubDate>{email.utils.formatdate(r['posted'], usegmt=True)}</pubDate>"
            f"<category>{x(normalize.CATEGORY_NAMES.get(cat, 'Other'))}</category>"
            f'<enclosure url={xa(link)} length="{r["size"]}" type="application/x-nzb"/>'
            f"{attr_xml}</item>"
        )
    return (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<rss version="2.0" xmlns:atom="http://www.w3.org/2005/Atom" '
        'xmlns:newznab="http://www.newznab.com/DTD/2010/feeds/attributes/">'
        "<channel><title>Deutsch-Indexer</title><description>Deutsch-Indexer</description>"
        f"<link>{x(base)}</link>"
        f'<newznab:response offset="{offset}" total="{total}"/>'
        + "".join(items)
        + "</channel></rss>\n"
    )


def nzb_xml(rid):
    conn = get_db()
    rel = conn.execute("SELECT * FROM releases WHERE id=?", (rid,)).fetchone()
    if not rel:
        return None, None
    files = {}
    for a in conn.execute(
        "SELECT * FROM articles WHERE release_id=? ORDER BY file_key, part", (rid,)
    ):
        f = files.setdefault(a["file_key"], {"total": a["total"], "posted": a["posted"], "groups": set(), "segs": {}})
        f["groups"].add(a["grp"])
        f["posted"] = min(f["posted"], a["posted"])
        f["total"] = max(f["total"], a["total"])
        f["segs"].setdefault(a["part"], (a["bytes"], a["message_id"]))
    out = [
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<!DOCTYPE nzb PUBLIC "-//newzBin//DTD NZB 1.1//EN" "http://www.newzbin.com/DTD/nzb/nzb-1.1.dtd">\n'
        '<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">\n'
        f'<head><meta type="name">{x(rel["title"])}</meta></head>\n'
    ]
    for key, f in files.items():
        subject = f"{key} (1/{f['total']})" if f["total"] > 1 else key
        out.append(f'<file poster={xa(rel["poster"] or "")} date="{f["posted"]}" subject={xa(subject)}>\n<groups>')
        out.extend(f"<group>{x(g)}</group>" for g in sorted(f["groups"]))
        out.append("</groups>\n<segments>\n")
        out.extend(
            f'<segment bytes="{b}" number="{n}">{x(m)}</segment>\n' for n, (b, m) in sorted(f["segs"].items())
        )
        out.append("</segments>\n</file>\n")
    out.append("</nzb>\n")
    return "".join(out), rel["title"]


class Handler(BaseHTTPRequestHandler):
    server_version = "DeutschIndexer/1.0"

    def log_message(self, fmt, *args):
        log.info("%s %s", self.address_string(), fmt % args)

    def send(self, body, ctype="application/xml; charset=utf-8", status=200, headers=None):
        data = body.encode("utf-8")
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
        apikey = p.get("apikey", "")
        if config.API_KEY and apikey != config.API_KEY:
            return self.send(error_xml(100, "Incorrect user credentials"))
        base = config.PUBLIC_URL or f"http://{self.headers.get('Host', f'localhost:{config.LISTEN_PORT}')}"
        try:
            if t == "search":
                return self.send(rss_xml(*search(p), base, apikey))
            if t == "movie":
                return self.send(rss_xml(*search(p, movie=True), base, apikey))
            if t == "tvsearch":
                return self.send(rss_xml(*search(p, tv=True), base, apikey))
            if t in ("get", "getnzb"):
                rid = _int(p.get("id"))
                if rid is None:
                    return self.send(error_xml(200, "Missing parameter (id)"))
                body, title = nzb_xml(rid)
                if body is None:
                    return self.send(error_xml(300, "No such item"))
                fname = re.sub(r'[\\/:*?"<>|]+', "_", title) + ".nzb"
                return self.send(
                    body, "application/x-nzb; charset=utf-8",
                    headers={"Content-Disposition": f"attachment; filename*=UTF-8''{quote(fname)}"},
                )
            if not t:
                return self.send(error_xml(200, "Missing parameter (t)"))
            return self.send(error_xml(202, f"No such function ({t})"))
        except Exception as e:
            log.exception("Fehler bei %s", self.path)
            return self.send(error_xml(900, f"Server error: {e}"), status=500)


def main():
    config.setup_logging()
    c = db.connect()  # Schema/Migration einmal beim Start
    db.reparse(c)
    c.close()
    srv = ThreadingHTTPServer((config.API_HOST, config.LISTEN_PORT), Handler)
    srv.daemon_threads = True
    log.info("Newznab-API auf %s:%d", config.API_HOST, config.LISTEN_PORT)
    srv.serve_forever()


if __name__ == "__main__":
    main()
