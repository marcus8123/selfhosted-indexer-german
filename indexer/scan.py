"""Scan: NNTP (GROUP + XOVER-Blöcke) -> Normalisierung -> Deutsch-Filter -> SQLite.

python -m indexer.scan [--group alt.binaries.x] [--backfill N]
"""
import argparse
import email.utils
import logging
import queue
import sqlite3
import threading
import time
import zlib
from concurrent.futures import ThreadPoolExecutor

from . import config, db, normalize
from .nntp import NNTPError, connect_server

log = logging.getLogger("scan")
MAX_RETRIES = 3


def _retry_sleep(seconds):
    """Pause zwischen Verbindungsversuchen (eigene Funktion, damit Tests sie gezielt abschalten)."""
    time.sleep(seconds)


DB_LOCK_RETRIES = 20  # Versuche je Block bei "database is locked" (Backfill schreibt parallel)


def db_locked(e):
    msg = str(e).lower()
    return isinstance(e, sqlite3.OperationalError) and ("locked" in msg or "busy" in msg)

# Ø Bytes pro Segment je Gruppe (gleitender Durchschnitt); Schätzung, wenn XOVER
# das Bytes-Feld nicht liefert. Startwert: 400 KB, wie für Usenet-Segmente üblich.
_SEG_AVG = {}


def _est_size(db, rid):
    row = db.execute(
        "SELECT a.grp, AVG(a.bytes) FROM articles a WHERE a.release_id=? AND a.bytes>0", (rid,)
    ).fetchone()
    grp, avg = row[0], row[1]
    if avg:
        _SEG_AVG[grp] = avg  # Gruppen-Durchschnitt für künftige Schätzungen merken
        seg = avg
    else:
        seg = _SEG_AVG.get(grp, 400_000)
    expected = db.execute("SELECT MAX(parts_expected, 1) FROM releases WHERE id=?", (rid,)).fetchone()[0]
    return int(seg * expected)



class ServerUnavailable(Exception):
    pass


def _looks_like_binary(p, size):
    """Obfuskierter Post, der wie Binärdaten aussieht (Segmentzähler, yEnc, Große)."""
    fk = p["file_key"] or ""
    return (p["total"] > 1 or p["file_total"] > 1 or size >= 100_000
            or "yenc" in fk.lower() or normalize.EXT_RE.search(fk) is not None)


def _parse_date(s):
    """Unix-Zeit oder None (unlesbar). Fallback macht process() aus dem Block."""
    try:
        return int(email.utils.parsedate_to_datetime(s).timestamp())
    except Exception:
        return None


def _block_dates(rows):
    """Datum je Zeile; unlesbare bekommen das Datum des nächsten lesbaren Nachbarn im Block
    (Artikelnummern steigen mit der Einlieferung), notfalls den Median, sonst jetzt."""
    ds = [_parse_date(r[3]) for r in rows]
    if None not in ds:
        return ds
    known = sorted(d for d in ds if d is not None)
    median = known[len(known) // 2] if known else int(time.time())
    prev = [None] * len(ds)
    nxt = [None] * len(ds)
    last = None
    for i, d in enumerate(ds):
        last = d if d is not None else last
        prev[i] = last
    last = None
    for i in range(len(ds) - 1, -1, -1):
        last = ds[i] if ds[i] is not None else last
        nxt[i] = last
    return [d if d is not None else (prev[i] if prev[i] is not None else
                                     (nxt[i] if nxt[i] is not None else median))
            for i, d in enumerate(ds)]


class Scanner:
    def __init__(self, conn, nntp):
        self.db = conn
        self.nntp = nntp
        self.cache = {}

    def _release_id(self, title, poster, grp, msgid, posted):
        tc = normalize.compact(title)
        rkey = f"{tc}|{poster.lower()}"
        rid = self.cache.get(rkey)
        if rid:
            return rid
        season, episode, episode_end = normalize.episode_info(title)
        cat = normalize.category(title, season, episode)
        words = normalize.title_words(title)
        # ON CONFLICT: dasselbe Release kann parallel aus einer Cross-Post-Gruppe kommen
        self.db.execute(
            "INSERT INTO releases(rkey,title,title_compact,title_words,grp,category,season,episode,episode_end,"
            "parse_v,poster,first_msgid,posted,added) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(rkey) DO NOTHING",
            (rkey, title, tc, words, grp, cat, season, episode, episode_end, db.PARSE_V, poster, msgid, posted,
             int(time.time())),
        )
        rid = self.db.execute("SELECT id FROM releases WHERE rkey=?", (rkey,)).fetchone()[0]
        if len(self.cache) > 200000:
            self.cache.clear()
        self.cache[rkey] = rid
        return rid

    def process(self, grp, rows):
        """Verarbeitet einen XOVER-Block. Gibt (treffer, neue_artikel) zurück."""
        hits = new = 0
        touched = {}
        obf = grp in config.OBFUSKATE_GROUPS
        # Pseudos älter als die TTL würde der Aufräumjob sofort löschen -> gar nicht erst anlegen
        obf_cutoff = int(time.time()) - config.OBFUSKATE_TTL_DAYS * 86400
        dates = _block_dates(rows)
        for (_num, subject, poster, date, msgid, size), posted in zip(rows, dates):
            p = normalize.parse_subject(subject)
            title = p["title"]
            has_title = bool(title) and not normalize.is_junk(title)
            if has_title:
                if not normalize.is_german(title, p["filename"]):
                    continue
            elif not (obf and posted >= obf_cutoff and _looks_like_binary(p, size)):
                # ohne Titel: nur in Deobfuskat-Gruppen (und nur frisch) als unbenanntes Pseudo
                continue
            hits += 1
            msgid = msgid.strip("<>")
            rid = self._release_id(title, poster.strip(), grp, msgid, posted)
            cur = self.db.execute(
                "INSERT OR IGNORE INTO articles(release_id,message_id,grp,file_key,part,total,bytes,posted)"
                " VALUES(?,?,?,?,?,?,?,?)",
                (rid, msgid, grp, p["file_key"], p["part"], p["total"], size, posted),
            )
            if cur.rowcount:
                new += 1
                touched[rid] = max(touched.get(rid, 0), p["file_total"])
        for rid, file_total in touched.items():
            self.db.execute(
                """UPDATE releases SET
                     size  =(SELECT COALESCE(SUM(bytes),0) FROM articles WHERE release_id=:id),
                     parts =(SELECT COUNT(*) FROM (SELECT DISTINCT file_key, part FROM articles WHERE release_id=:id)),
                     files =(SELECT COUNT(DISTINCT file_key) FROM articles WHERE release_id=:id),
                     parts_expected=(SELECT COALESCE(SUM(t),0) FROM
                                     (SELECT MAX(total) t FROM articles WHERE release_id=:id GROUP BY file_key)),
                     files_expected=MAX(files_expected, :ft),
                     posted=(SELECT MIN(posted) FROM articles WHERE release_id=:id)
                   WHERE id=:id""",
                {"id": rid, "ft": file_total},
            )
            # Vollständigkeit = Segmente der gesehenen Dateien × Anteil gesehener Dateien
            self.db.execute(
                """UPDATE releases SET complete =
                     (CAST(parts AS REAL) / MAX(parts_expected, 1)) *
                     (CASE WHEN files_expected > 0 THEN MIN(1.0, CAST(files AS REAL) / files_expected) ELSE 1.0 END)
                   WHERE id=?""",
                (rid,),
            )
            # XOVER ohne Bytes-Feld (size=0): hochrechnen aus der Ø-Segmentgröße der Gruppe.
            # Ohne das wäre ein vollständiges Release unsichtbar (size-Filter in der API).
            self.db.execute(
                """UPDATE releases SET size = MAX(size, :est) WHERE id=:id AND size=0""",
                {"id": rid, "est": _est_size(self.db, rid)},
            )
        return hits, new

    def scan_group(self, grp, backfill=None):
        backfill = config.BACKFILL_ARTICLES if backfill is None else backfill
        try:
            count, first, last = self.nntp.group(grp)
        except NNTPError as e:
            log.warning("%s: GROUP fehlgeschlagen (%s) – übersprungen", grp, e.line)
            return
        row = self.db.execute("SELECT last_article FROM state WHERE grp=?", (grp,)).fetchone()
        if row:
            start = row[0] + 1
        else:
            start = max(first, last - backfill + 1)
            log.info("%s: Erstscan, Backfill %d Artikel", grp, last - start + 1)
        start = max(start, first)
        end = last
        if config.MAX_ARTICLES_PER_RUN:
            end = min(end, start + config.MAX_ARTICLES_PER_RUN - 1)
        if start > end:
            log.info("%s: nichts Neues (last=%d)", grp, last)
            return
        log.info("%s: scanne %d..%d (%d Artikel)", grp, start, end, end - start + 1)
        total_hits = total_new = 0
        t0 = time.time()
        while start <= end:
            stop = min(start + config.XOVER_BLOCK - 1, end)
            rows = self.nntp.xover(start, stop)
            # Schreib-Lock nur für die (kurze) Verarbeitung, nicht während XOVER.
            # Gesperrte DB (paralleler Backfill) -> denselben Block nach kurzer Pause erneut.
            for attempt in range(1, DB_LOCK_RETRIES + 1):
                try:
                    self.db.execute("BEGIN IMMEDIATE")
                    try:
                        hits, new = self.process(grp, rows)
                        self.db.execute(
                            "INSERT INTO state(grp,last_article,updated) VALUES(?,?,?)"
                            " ON CONFLICT(grp) DO UPDATE SET last_article=excluded.last_article,"
                            " updated=excluded.updated",
                            (grp, stop, int(time.time())),
                        )
                        self.db.execute("COMMIT")
                    except BaseException:
                        self.db.execute("ROLLBACK")
                        self.cache.clear()  # IDs aus der zurückgerollten Transaktion sind ungültig
                        raise
                    break
                except sqlite3.OperationalError as e:
                    if not db_locked(e) or attempt == DB_LOCK_RETRIES:
                        raise
                    log.warning("%s: DB gesperrt (Versuch %d/%d) – Block %d-%d gleich nochmal",
                                grp, attempt, DB_LOCK_RETRIES, start, stop)
                    _retry_sleep(min(5 * attempt, 30))
            total_hits += hits
            total_new += new
            log.info("%s: %d-%d  xover=%d  deutsch=%d  neu=%d", grp, start, stop, len(rows), hits, new)
            start = stop + 1
        log.info("%s: fertig in %.0fs – %d Treffer, %d neue Artikel", grp, time.time() - t0, total_hits, total_new)


def connect_to(srv):
    """Verbindung zu GENAU diesem Server (mit Retries), ohne Failover.

    Für alles, was mit Artikelnummern arbeitet (Scan, Backfill): die Nummern gelten nur
    auf diesem Server. Ein Wechsel auf einen anderen Provider würde fremde Nummern in
    state/bf_done schreiben.
    """
    from .nntp import connect_server

    if not srv:
        raise ServerUnavailable("Kein NNTP-Server konfiguriert")
    last = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            return connect_server(srv, gzip=True)
        except (OSError, NNTPError) as e:
            last = e
            log.error("%s (%s) fehlgeschlagen (%d/%d): %s", srv["host"], srv["name"], attempt, MAX_RETRIES, e)
            if attempt < MAX_RETRIES:
                _retry_sleep(5 * attempt)
    raise ServerUnavailable(f"{srv['host']} ({srv['name']}) nicht erreichbar – letzter Fehler: {last}")


def _connect():
    """Verbindung mit Retries und Failover über alle Server.

    NUR für Message-ID-basierte Befehle (BODY/HEAD/STAT <msgid>), die auf jedem Provider
    gleich sind – nie für Artikelnummern (dafür connect_to()).
    """
    from .nntp import connect_server

    srvs = config.servers()
    if not srvs:
        raise ServerUnavailable("Kein NNTP-Server konfiguriert")
    last = None
    for srv in srvs:
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                return connect_server(srv, gzip=True)
            except (OSError, NNTPError) as e:
                last = e
                log.error("%s (%s) fehlgeschlagen (%d/%d): %s", srv["host"], srv["name"],
                          attempt, MAX_RETRIES, e)
                if attempt < MAX_RETRIES:
                    _retry_sleep(5 * attempt)
    raise ServerUnavailable(f"Kein NNTP-Server erreichbar – letzter Fehler: {last}")


def _worker(todo, backfill, stop):
    """Ein Worker = eine NNTP- + eine DB-Verbindung; arbeitet Gruppen aus der Queue ab."""
    conn = db.connect(autocommit=True)
    nntp = None
    srv = config.primary()  # state.last_article sind Nummern des Primärservers
    try:
        while not stop.is_set():
            try:
                grp = todo.get_nowait()
            except queue.Empty:
                return
            for attempt in range(1, MAX_RETRIES + 1):
                try:
                    if nntp is None:
                        nntp = connect_to(srv)
                    Scanner(conn, nntp).scan_group(grp, backfill)
                    break
                except (OSError, ConnectionError, NNTPError, zlib.error) as e:
                    # Fortschritt ist pro Block committed -> nach Reconnect geht's am State weiter
                    log.error("%s: Fehler (Versuch %d/%d): %s – reconnect", grp, attempt, MAX_RETRIES, e)
                    if nntp:
                        nntp.quit()
                    nntp = connect_to(srv)
    except ServerUnavailable:
        stop.set()
        raise
    finally:
        if nntp:
            nntp.quit()
        conn.close()


def run(groups=None, backfill=None):
    db.connect().close()  # Schema sicherstellen
    groups = groups or config.groups()
    todo = queue.Queue()
    for g in groups:
        todo.put(g)
    stop = threading.Event()
    workers = max(1, min(config.SCAN_CONNECTIONS, len(groups)))
    log.info("Scan: %d Gruppen, %d parallele Verbindungen", len(groups), workers)
    with ThreadPoolExecutor(workers, thread_name_prefix="scan") as ex:
        futures = [ex.submit(_worker, todo, backfill, stop) for _ in range(workers)]
    for f in futures:
        if isinstance(f.exception(), ServerUnavailable):
            raise f.exception()
        if f.exception():
            log.error("Worker-Fehler: %r", f.exception())
    conn = db.connect()
    n = conn.execute("SELECT COUNT(*) FROM releases").fetchone()[0]
    log.info("Scan abgeschlossen – %d Releases in der DB", n)
    conn.close()


def main():
    config.setup_logging()
    ap = argparse.ArgumentParser(description="Usenet-Scan (inkrementell)")
    ap.add_argument("--group", action="append", help="nur diese Gruppe(n)")
    ap.add_argument("--backfill", type=int, help="Artikel rückwärts beim Erstscan")
    a = ap.parse_args()
    try:
        run(a.group, a.backfill)
    except ServerUnavailable as e:
        log.error("%s", e)
        raise SystemExit(1)


if __name__ == "__main__":
    main()
