"""TMDB: externe IDs (imdbid/tvdbid/tmdbid) -> Titel für die Suche. Nur stdlib, mit Cache.

Liefert den deutschen Titel (TMDB_LANGUAGE, Standard de-DE – so heißen deutsche Releases
meist) und den Originaltitel. Ohne TMDB_API_KEY oder bei Fehlern: None (die API liefert
dann bei reiner ID-Suche keine Treffer statt der neuesten 100).

Auth: v4-Lese-Token ("eyJ…") als Bearer-Header, sonst v3-Key als api_key-Parameter.
Der Key wird nie geloggt.
"""
import json
import logging
import os
import re
import sqlite3
import time
import urllib.error
import urllib.parse
import urllib.request

from . import config

log = logging.getLogger("tmdb")
BASE = os.environ.get("TMDB_BASE", "https://api.themoviedb.org/3")  # für Tests überschreibbar
NEG_TTL = 86400  # Fehlschläge/keine Treffer: 1 Tag merken


def _get(path, params):
    key = config.TMDB_API_KEY
    if not key:
        return None
    params = dict(params)
    headers = {"Accept": "application/json", "User-Agent": "deutsch-indexer/1.0"}
    if key.startswith("eyJ"):
        headers["Authorization"] = f"Bearer {key}"
    else:
        params["api_key"] = key
    url = f"{BASE}{path}?{urllib.parse.urlencode(params)}"
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=6) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        log.warning("TMDB %s: HTTP %s", path, e.code)  # ohne URL (könnte den Key enthalten)
    except Exception as e:
        log.warning("TMDB %s: %s", path, type(e).__name__)
    return None


def _norm_imdb(v):
    v = str(v).strip()
    if not v:
        return None
    digits = re.sub(r"\D", "", v)
    return f"tt{int(digits):07d}" if digits else None


def _titles(obj, kind):
    if not obj:
        return None
    if kind == "movie":
        names = (obj.get("title"), obj.get("original_title"))
        date = obj.get("release_date") or ""
    else:
        names = (obj.get("name"), obj.get("original_name"))
        date = obj.get("first_air_date") or ""
    out = []
    for n in names:
        if n and n.strip() and n.strip().lower() not in (x.lower() for x in out):
            out.append(n.strip())
    year = int(date[:4]) if date[:4].isdigit() else None
    return {"titles": out, "year": year, "id": obj.get("id")} if out else None


def _with_alternatives(res, kind):
    """Alternative Titel (z. B. "Drei Engel für Charlie" neben "3 Engel für Charlie") aus den
    Ländern TMDB_ALT_COUNTRIES ergänzen – höchstens TMDB_MAX_TITLES insgesamt."""
    if not res or not res.get("id") or not config.TMDB_ALT_COUNTRIES:
        return res
    alt = _get(f"/{'movie' if kind == 'movie' else 'tv'}/{int(res['id'])}/alternative_titles", {}) or {}
    entries = alt.get("titles") or alt.get("results") or []
    order = {c: i for i, c in enumerate(config.TMDB_ALT_COUNTRIES)}
    entries = sorted((e for e in entries if e.get("iso_3166_1") in order and (e.get("title") or "").strip()),
                     key=lambda e: order[e["iso_3166_1"]])
    seen = {re.sub(r"[^a-z0-9]", "", t.lower()) for t in res["titles"]}
    for e in entries:
        if len(res["titles"]) >= config.TMDB_MAX_TITLES:
            break
        t = e["title"].strip()
        key = re.sub(r"[^a-z0-9]", "", t.lower())
        if key and key not in seen:
            seen.add(key)
            res["titles"].append(t)
    return res


def _lookup(kind, imdbid=None, tvdbid=None, tmdbid=None):
    lang = {"language": config.TMDB_LANGUAGE}
    if tmdbid:
        return _with_alternatives(_titles(_get(f"/{'movie' if kind == 'movie' else 'tv'}/{int(tmdbid)}", lang), kind), kind)
    if imdbid:
        res = _get(f"/find/{imdbid}", {**lang, "external_source": "imdb_id"})
    elif tvdbid:
        res = _get(f"/find/{int(tvdbid)}", {**lang, "external_source": "tvdb_id"})
    else:
        return None
    if not res:
        return None
    hits = res.get("movie_results" if kind == "movie" else "tv_results") or []
    return _with_alternatives(_titles(hits[0], kind), kind) if hits else None


def resolve(conn, kind, params):
    """kind: 'movie' | 'tv'. params: Newznab-Parameter. -> {"titles": [...], "year": …} | None.
    None auch, wenn keine ID übergeben wurde."""
    ids = {}
    if params.get("tmdbid", "").strip().isdigit():
        ids["tmdbid"] = params["tmdbid"].strip()
    elif params.get("imdbid", "").strip():
        imdb = _norm_imdb(params["imdbid"])
        if imdb:
            ids["imdbid"] = imdb
    elif kind == "tv" and params.get("tvdbid", "").strip().isdigit():
        ids["tvdbid"] = params["tvdbid"].strip()
    if not ids:
        return None
    (src, val), = ids.items()
    k = f"v2:{kind}:{src}:{val}"  # v2 = mit alternativen Titeln (ältere Einträge ohne werden neu geholt)
    row = conn.execute("SELECT v, fetched FROM tmdb_cache WHERE k=?", (k,)).fetchone()
    now = int(time.time())
    if row:
        v = json.loads(row[0])
        ttl = config.TMDB_CACHE_DAYS * 86400 if v else NEG_TTL
        if now - row[1] < ttl:
            return v or None
    if not config.TMDB_API_KEY:
        return None
    v = _lookup(kind, **ids)
    _cache_put(conn, k, v or {})
    return v


# ---------- Freitext -> deutsche Titel (Clients, die nur den Titel schicken) ----------

YEAR_RE = re.compile(r"^(.*?)[\s._-]+((?:19|20)\d{2})$")


def _compact(s):
    from .normalize import compact
    return compact(s or "")


def _cache_get(conn, k):
    row = conn.execute("SELECT v, fetched FROM tmdb_cache WHERE k=?", (k,)).fetchone()
    if not row:
        return None
    v = json.loads(row[0])
    ttl = config.TMDB_CACHE_DAYS * 86400 if v else NEG_TTL
    return v if time.time() - row[1] < ttl else None


def _cache_put(conn, k, v):
    """Cache schreiben – über eine EIGENE Verbindung mit kurzer Wartezeit: hält gerade ein
    Backfill die Schreibsperre, wird lieber nicht gecacht, als die Suche warten zu lassen."""
    try:
        path = conn.execute("PRAGMA database_list").fetchone()[2]
        w = sqlite3.connect(path, timeout=0.3)
        try:
            w.execute("INSERT INTO tmdb_cache(k, v, fetched) VALUES(?,?,?) "
                      "ON CONFLICT(k) DO UPDATE SET v=excluded.v, fetched=excluded.fetched",
                      (k, json.dumps(v), int(time.time())))
            w.commit()
        finally:
            w.close()
    except Exception as e:  # Cache ist nur Optimierung
        log.debug("tmdb_cache nicht geschrieben: %s", e)


def query_titles(conn, kind, q):
    """Freitext (z. B. AIOStreams: "revenge 2026") -> zusätzliche Suchalternativen.

    Sucht bei TMDB (en-US) nach genau diesem Titel – nur Treffer, deren englischer Titel
    oder Originaltitel EXAKT passt (und bei Filmen das Jahr ±1), höchstens 2 – und liefert
    deren deutsche Titel samt Varianten; bei Filmen mit Jahr ("Süße Rache 2026"). Leer ohne
    TMDB-Key, ohne passenden Treffer oder bei Fehlern."""
    q = (q or "").strip()
    if not config.TMDB_API_KEY or not q:
        return []
    m = YEAR_RE.match(q)
    title, year = (m.group(1).strip(), int(m.group(2))) if m else (q, None)
    want = _compact(title)
    if len(want) < 2:
        return []
    ids = _exact_ids(conn, kind, title, year)
    if ids is None:
        return []
    out = []
    for tid in ids[:2]:
        res = resolve(conn, kind, {"tmdbid": str(tid)})
        for t in (res or {}).get("titles", []):
            out.append(f"{t} {year}" if (year and kind == "movie") else t)
    return out


def unique_titles(conn, q):
    """Allgemeine Suche (t=search) OHNE Jahr: nur übersetzen, wenn TMDB genau EIN Werk
    (Film oder Serie) mit exakt diesem englischen/Originaltitel kennt. -> (kind, titel) | (None, [])"""
    q = (q or "").strip()
    if not config.TMDB_API_KEY or len(_compact(q)) < 2:
        return None, []
    hits = []
    for kind in ("movie", "tv"):
        ids = _exact_ids(conn, kind, q, None)
        if ids is None:
            return None, []  # TMDB-Fehler: lieber nichts als halb
        hits += [(kind, i) for i in ids]
        if len(hits) > 1:
            return None, []  # mehrdeutig ("Revenge"): nicht raten
    if len(hits) != 1:
        return None, []
    kind, tid = hits[0]
    res = resolve(conn, kind, {"tmdbid": str(tid)})
    return kind, list((res or {}).get("titles", []))


def _exact_ids(conn, kind, title, year):
    """TMDB-IDs (höchstens 10), deren englischer oder Originaltitel EXAKT `title` ist –
    bei Filmen mit Jahr ±1. None bei TMDB-Fehler. Gecacht."""
    want = _compact(title)
    k = f"v3:q:{kind}:{want}:{year or ''}"
    ids = _cache_get(conn, k)
    if ids is None:
        ids = []
        # en-US: englischer Titel ("revenge"); de-DE: deutscher Titel ("Der König der Löwen"
        # soll auch "The.Lion.King.1994.German…" finden). Verglichen wird immer EXAKT.
        for lang in ("en-US", "de-DE"):
            params = {"query": title, "language": lang, "include_adult": "false"}
            if year:
                params["year" if kind == "movie" else "first_air_date_year"] = str(year)
            res = _get(f"/search/{'movie' if kind == 'movie' else 'tv'}", params)
            if res is None:
                return None  # Fehler: nicht cachen, beim nächsten Mal erneut versuchen
            for r in (res.get("results") or [])[:10]:
                names = ((r.get("title"), r.get("original_title")) if kind == "movie"
                         else (r.get("name"), r.get("original_name")))
                if not any(_compact(n) == want for n in names if n):
                    continue
                date = r.get("release_date" if kind == "movie" else "first_air_date") or ""
                if kind == "movie" and year and date[:4].isdigit() and abs(int(date[:4]) - year) > 1:
                    continue
                if r["id"] not in ids:
                    ids.append(r["id"])
        _cache_put(conn, k, ids)
    return ids
