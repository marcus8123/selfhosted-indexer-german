"""Tiefer Backfill: Artikel VOR dem bisherigen Scanfenster nachträglich einsammeln.

- Pro Gruppe Binärsuche nach der Artikelnummer, die N Tage zurück liegt
- Bereich [dort .. state.last_article] wird geblockt gescannt; state bleibt unberührt
- Restart-sicher: verarbeitete Blöcke stehen in bf_done und werden übersprungen
- Nimmt denselben Lock wie nightly: der 03:00-Lauf springt über, solange der Backfill läuft

Mehrere Server (wie Atlas): jede Gruppe läuft auf GENAU einem Server, jeder Server mit
eigenem Fortschritt. Artikelnummern sind je Provider verschieden – sie werden nie gemischt.
Der Primärserver behält das alte bf_done-Format "<gruppe>:<pos>", weitere Server
"<host:port>|<gruppe>:<pos>". Übergänge zwischen Servern laufen über das Posting-Datum
(mit Überlappung); Duplikate fallen über articles.message_id UNIQUE weg.

python -m indexer.backfill --days 28 [--group alt.binaries.hdtv.german] [--workers 6] [--split] [--reset]
python -m indexer.backfill --deep-portion 200000
"""
import argparse
import bisect
import email.utils
import fcntl
import logging
import os
import queue
import shutil
import signal
import sqlite3
import threading
import time
import zlib
from concurrent.futures import ThreadPoolExecutor

from . import config, db
from .nntp import NNTPError
from .scan import DB_LOCK_RETRIES, MAX_RETRIES, Scanner, ServerUnavailable, connect_to, db_locked

log = logging.getLogger("backfill")
CHUNK = 250_000  # Artikel pro Aufgabe; innerhalb davon Blöcke à XOVER_BLOCK
# Gesetzt durch SIGTERM (docker stop, Abbrechen im Dashboard): Worker hören nach dem
# aktuellen Block auf, der Lauf wird als "abgebrochen" eingetragen.
STOP = threading.Event()


def _on_sigterm(signum, frame):
    log.warning("Stopp-Signal erhalten – beende nach dem aktuellen Block (Fortschritt bleibt erhalten)")
    STOP.set()


def bf_state(op, **kw):
    """Fortschritt für die Statusseite: Tabelle bf_state (eine Zeile pro Lauf)."""
    conn = kw.pop("conn", None)
    own = conn is None
    conn = conn or db.connect()
    now = int(time.time())
    try:
        if op == "start":
            conn.execute("DELETE FROM bf_state")
            conn.execute("INSERT INTO bf_state(id,total,done,started,updated) VALUES(1,?,0,?,?)",
                         (kw["total"], now, now))
            conn.execute("DELETE FROM bf_progress")
            for key, (name, total) in (kw.get("per_srv") or {}).items():
                conn.execute("INSERT INTO bf_progress(srv,name,total,started,updated) VALUES(?,?,?,?,?)",
                             (key, name, total, now, now))
        elif op == "done":
            conn.execute(
                "UPDATE bf_state SET done=done+?, releases_found=releases_found+?, "
                "articles_new=articles_new+?, updated=? WHERE id=1",
                (kw["artikel"], kw.get("hits", 0), kw.get("neu", 0), now))
            if kw.get("srv"):
                conn.execute("UPDATE bf_progress SET done=done+?, hits=hits+?, articles_new=articles_new+?, "
                             "updated=? WHERE srv=?",
                             (kw["artikel"], kw.get("hits", 0), kw.get("neu", 0), now, kw["srv"]))
        elif op == "delete":
            conn.execute("DELETE FROM bf_state")
            conn.execute("DELETE FROM bf_progress")
    finally:
        conn.commit()
        if own:
            conn.close()


# ---------- Server-Zuordnung ----------

def bf_key(srv, grp, pos):
    return f"{grp}:{pos}" if srv["primary"] else f"{srv['key']}|{grp}:{pos}"


def _bf_prefix(srv, grp):
    return f"{grp}:" if srv["primary"] else f"{srv['key']}|{grp}:"


def assign(groups, servers=None):
    """Gruppe -> Server. Stabil: Position in der sortierten Gruppenliste, reihum über die
    Server, gewichtet nach Verbindungen. Ohne DEEP_SPLIT oder mit einem Server: alles primär."""
    servers = servers or config.servers()
    if not config.DEEP_SPLIT or len(servers) < 2:
        return {g: servers[0] for g in groups}
    base = min(s["connections"] for s in servers) or 1
    slots = []
    for s in servers:
        slots += [s] * max(1, round(s["connections"] / base))
    return {g: slots[i % len(slots)] for i, g in enumerate(sorted(groups))}


# ---------- Datum <-> Artikelnummer ----------

def _parse_date(s):
    try:
        return email.utils.parsedate_to_datetime(s).timestamp()
    except Exception:
        return None


def _date_at(nntp, num):
    """Ältestes Posting-Datum ab Artikelnummer num; None, wenn der Bereich leer ist."""
    for w in (100, 400, 1600, 6400):
        rows = nntp.xover(num, num + w)
        ds = [d for d in (_parse_date(r[3]) for r in rows) if d]
        if ds:
            return min(ds)
        num += w  # Lücke (entfernte Artikel) -> weiter hinten probieren
    return None


def article_at_time(nntp, first, last, cutoff):
    """Kleinste Artikelnummer, ab der Posts neuer/gleich `cutoff` (Unix-Zeit) sind (Binärsuche).

    Datum steigt mit der Artikelnummer (Posting-Reihenfolge). _date_at liefert das
    älteste Datum ab einer Nummer; Lücken (entfernte Artikel) gelten als "alt".
    None = die Gruppe hat nichts so Neues.
    """
    newest = _date_at(nntp, last)
    if newest is None or newest < cutoff:
        return None
    oldest = _date_at(nntp, first)
    if oldest is not None and oldest >= cutoff:
        return first  # kompletter Artikelbestand ist jünger als die Grenze
    lo, hi = first, last  # Invariante: date(lo) < cutoff <= date(hi)
    while hi - lo > 1:
        mid = (lo + hi) // 2
        dm = _date_at(nntp, mid)
        if dm is None or dm < cutoff:
            lo = mid + 1
        else:
            hi = mid
    return hi


def article_at_days_ago(nntp, first, last, days):
    return article_at_time(nntp, first, last, time.time() - days * 86400)


# ---------- Worker ----------

def done_intervals(conn, srv, grp):
    """Erledigte Bereiche [a, b] (sortiert, verschmolzen) dieser Gruppe auf srv.

    Jede bf_done-Marke steht für einen vollen Block [pos, pos+XOVER_BLOCK-1] – auch alte,
    nicht ausgerichtete Marken (vor dem 26.12. hingen die Blockgrenzen am Planstart, der
    sich bei jedem Neustart verschob; deshalb Abdeckung statt exaktem Schlüsselvergleich)."""
    pre = _bf_prefix(srv, grp)
    starts = sorted(int(k[len(pre):]) for k, in conn.execute(
        "SELECT k FROM bf_done WHERE substr(k,1,?)=?", (len(pre), pre)))
    out = []
    for s in starts:
        e = s + config.XOVER_BLOCK - 1
        if out and s <= out[-1][1] + 1:
            out[-1][1] = max(out[-1][1], e)
        else:
            out.append([s, e])
    return out


def covered(intervals, a, b):
    """Liegt [a, b] vollständig in den erledigten Bereichen?"""
    i = bisect.bisect_right(intervals, [a, float("inf")]) - 1
    return i >= 0 and intervals[i][0] <= a and intervals[i][1] >= b


def uncovered(intervals, a, b):
    """Teilbereiche von [a, b], die noch nicht erledigt sind."""
    out, pos = [], a
    for s, e in intervals:
        if e < pos:
            continue
        if s > b:
            break
        if s > pos:
            out.append((pos, min(s - 1, b)))
        pos = max(pos, e + 1)
        if pos > b:
            break
    if pos <= b:
        out.append((pos, b))
    return out


# Robustheit (26.12.2026): DB-Sperren zählen nicht als Fehlversuch, Verbindungsabbrüche bekommen
# wachsende Pausen, ein gescheiterter Abschnitt beendet den Worker nicht, und am Ende gibt es
# einen zweiten Durchgang für alles Gescheiterte/Liegengebliebene.
NET_BACKOFF = (5, 15, 30)            # Pausen (s) nach Netzwerkfehlern, je Versuch
RETRY_PASS_PAUSE = config._int("BACKFILL_RETRY_PAUSE", 30)  # Pause vor dem zweiten Durchgang


def _pause(seconds):
    """Unterbrechbare Pause (Stopp-Signal beendet sie sofort); in Tests ersetzbar."""
    STOP.wait(seconds)


def _locked(e):
    return db_locked(e)


def _store_block(conn, scanner, srv, grp, pos, rows, tag):
    """Block in EINER Transaktion speichern; bei belegter DB warten und erneut versuchen,
    ohne die Netzwerk-Versuche zu verbrauchen."""
    for n in range(1, DB_LOCK_RETRIES + 1):
        try:
            conn.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as e:
            if not _locked(e) or STOP.is_set():
                raise
            log.warning("%s %s: DB belegt (%s) – Block %d erneut in %d s (%d/%d)", tag, grp, e, pos,
                        min(5 * n, 30), n, DB_LOCK_RETRIES)
            _pause(min(5 * n, 30))
            continue
        try:
            hits, new = scanner.process(grp, rows)
            conn.execute("INSERT OR IGNORE INTO bf_done(k) VALUES(?)", (bf_key(srv, grp, pos),))
            conn.execute("COMMIT")
            return hits, new
        except sqlite3.OperationalError as e:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.OperationalError:
                pass
            scanner.cache.clear()
            if not _locked(e) or STOP.is_set():
                raise
            log.warning("%s %s: DB belegt beim Schreiben – Block %d erneut (%d/%d)", tag, grp, pos, n, DB_LOCK_RETRIES)
            _pause(min(5 * n, 30))
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.OperationalError:
                pass
            scanner.cache.clear()
            raise
    raise sqlite3.OperationalError(f"database is locked (Block {pos}, {DB_LOCK_RETRIES} Versuche)")


def _scan_task(conn, nntp, srv, grp, start, end, tag):
    """Eine Aufgabe (grp, start, end) abarbeiten. Erledigte Blöcke werden übersprungen –
    ein erneuter Versuch derselben Aufgabe macht also dort weiter, wo der letzte aufhörte."""
    xb = config.XOVER_BLOCK
    nntp.group(grp)
    scanner = Scanner(conn, nntp)
    done = done_intervals(conn, srv, grp)
    pos = start - start % xb
    while pos <= end:
        if STOP.is_set():
            return False
        block_end = pos + xb - 1
        counted = min(block_end, end) - max(pos, start) + 1  # Anteil an dieser Aufgabe
        if not covered(done, pos, block_end):
            rows = nntp.xover(pos, block_end)
            hits, new = _store_block(conn, scanner, srv, grp, pos, rows, tag)
            log.info("%s %s: %d-%d xover=%d deutsch=%d neu=%d", tag, grp, pos, block_end, len(rows), hits, new)
            bf_state("done", conn=conn, artikel=counted, hits=hits, neu=new, srv=srv["key"])
        else:
            bf_state("done", conn=conn, artikel=counted, srv=srv["key"])  # Restart: trotzdem zählen
        pos = block_end + 1
    return True


def _worker(srv, todo, stop, failed):
    """Arbeitet Aufgaben (grp, start, end) für GENAU einen Server ab; Reconnect nur dorthin.

    Blöcke liegen auf festen Grenzen (Vielfache von XOVER_BLOCK), damit ein Neustart mit
    verschobenem Planstart dieselben Marken wiederfindet. Eine Aufgabe, die nach
    MAX_RETRIES Netzwerkfehlern scheitert, kommt nach `failed` – der Worker macht mit der
    nächsten weiter. Nur wenn der Server gar nicht erreichbar ist, hört der Worker auf."""
    conn = db.connect(autocommit=True)
    nntp = None
    tag = f"{threading.current_thread().name}@{srv['name']}"
    try:
        while not stop.is_set():
            try:
                task = todo.get_nowait()
            except queue.Empty:
                return
            grp, start, end = task
            ok = False
            for attempt in range(1, MAX_RETRIES + 1):
                try:
                    if nntp is None:
                        nntp = connect_to(srv)
                    ok = _scan_task(conn, nntp, srv, grp, start, end, tag)
                    break
                except ServerUnavailable as e:
                    log.error("%s: %s – Aufgabe %s %d-%d zurückgestellt, Worker endet", tag, e, grp, start, end)
                    failed.append((srv, grp, start, end))
                    return
                except (OSError, ConnectionError, NNTPError, zlib.error, sqlite3.OperationalError) as e:
                    wait = NET_BACKOFF[min(attempt, len(NET_BACKOFF)) - 1]
                    log.error("%s %s: Fehler (Versuch %d/%d): %s – neu verbinden in %d s", tag, grp,
                              attempt, MAX_RETRIES, e, wait)
                    if nntp:
                        nntp.quit()
                        nntp = None  # gleicher Server beim nächsten Versuch, nie Failover (Nummern!)
                    if attempt < MAX_RETRIES and not stop.is_set():
                        _pause(wait)
            if not ok and not stop.is_set():
                log.error("%s %s %d-%d: nach %d Versuchen zurückgestellt – zweiter Durchgang am Ende",
                          tag, grp, start, end, MAX_RETRIES)
                failed.append((srv, grp, start, end))
    finally:
        if nntp:
            nntp.quit()
        conn.close()


def _run_pool(tasks, workers_for, prefix):
    """-> (offene Aufgaben, Worker-Absturz?). Offen = gescheitert oder nie abgeholt."""
    by_srv = {}
    for srv, grp, s, e in tasks:
        by_srv.setdefault(srv["key"], (srv, queue.Queue()))[1].put((grp, s, e))
    plan = [(srv, q, max(1, min(workers_for(srv), q.qsize()))) for srv, q in by_srv.values()]
    failed, futures = [], []
    with ThreadPoolExecutor(sum(n for _, _, n in plan), thread_name_prefix=prefix) as ex:
        for srv, q, n in plan:
            log.info("%s: %d Aufgaben, %d Verbindungen", srv["name"], q.qsize(), n)
            futures += [ex.submit(_worker, srv, q, STOP, failed) for _ in range(n)]
    crashed = False
    for f in futures:
        if f.exception():
            crashed = True
            log.error("Worker abgestürzt: %r", f.exception())
    for srv, q, _n in plan:  # nie abgeholt (z. B. alle Worker eines Servers beendet)
        while True:
            try:
                grp, s, e = q.get_nowait()
            except queue.Empty:
                break
            failed.append((srv, grp, s, e))
    return failed, crashed


def _execute(tasks, workers_for, prefix):
    """tasks: Liste (srv, grp, start, end). Ein Worker-Pool je Server, alle parallel; danach
    ein zweiter Durchgang für Gescheitertes. Rückgabe: True, wenn am Ende nichts offen ist."""
    failed, crashed = _run_pool(tasks, workers_for, prefix)
    if failed and not STOP.is_set():
        log.warning("%d Abschnitt(e) offen – zweiter Durchgang in %d s", len(failed), RETRY_PASS_PAUSE)
        _pause(RETRY_PASS_PAUSE)
        if not STOP.is_set():
            failed, crashed2 = _run_pool(failed, workers_for, prefix + "2")
            crashed = crashed or crashed2
    for srv, grp, s, e in failed:
        log.error("bleibt offen: %s %s %d-%d (Neustart setzt dort fort)", srv["name"], grp, s, e)
    return not failed and not crashed


def _chunks(srv, grp, lo, hi):
    out, pos = [], lo
    while pos <= hi:
        out.append((srv, grp, pos, min(pos + CHUNK - 1, hi)))
        pos += CHUNK
    return out


def _primary_upper(conn, grp):
    row = conn.execute("SELECT last_article FROM state WHERE grp=?", (grp,)).fetchone()
    return row[0] if row else None


def _map_article(nntp_by_key, src, dst, grp, article):
    """Nummer auf dst zum Posting-Datum von `article` auf src – etwas NEUER angesetzt
    (SPLIT_OVERLAP_SECS), damit sich die Bereiche überlappen statt eine Lücke zu lassen."""
    sn = nntp_by_key[src["key"]]
    sn.group(grp)
    ts = _date_at(sn, article)
    if ts is None:
        return None
    dn = nntp_by_key[dst["key"]]
    _c, first, last = dn.group(grp)
    return article_at_time(dn, first, last, ts + config.SPLIT_OVERLAP_SECS) or last


def _on_other_server(nntp_by_key, srv, grp, p_article):
    return _map_article(nntp_by_key, config.primary(), srv, grp, p_article)


def _group_floor(conn, srv, grp, conns):
    """(aktueller Boden, erste Artikelnummer) einer Gruppe auf srv – oder None, wenn srv
    nicht verbunden ist bzw. der Übergang vom Primärserver nicht bestimmt werden kann."""
    if srv["key"] not in conns:
        return None
    cur = _floor(conn, srv, grp)
    if cur is None:
        if srv["primary"]:
            cur = _primary_upper(conn, grp)  # erstes Mal: direkt unter dem Live-Stand (wie bisher)
        else:
            p = config.primary()
            if p["key"] not in conns:
                log.warning("%s: Primärserver fehlt für den Übergang – übersprungen", grp)
                return None
            p_floor = _floor(conn, p, grp) or _primary_upper(conn, grp)
            cur = _on_other_server(conns, srv, grp, p_floor)
            if cur is None:
                return None
            log.info("%s @%s: erster Tiefen-Lauf auf diesem Server ab Artikel %d "
                     "(Datum des primären Stands + %d s Überlappung)",
                     grp, srv["name"], cur, config.SPLIT_OVERLAP_SECS)
    _count, first, _last = conns[srv["key"]].group(grp)
    return cur, first


# ---------- Einmal-Backfill (N Tage) ----------

def _fmt_day(ts):
    return time.strftime("%Y-%m-%d %H:%M", time.localtime(ts)) if ts else "?"


def _split_by_time(conns, conn, grp, p_start, p_upper, sec, share=None):
    """Offenen Rest von [p_start, p_upper] (Primärnummern) nach ZEIT teilen, wie Atlas:
    der ältere Teil läuft auf `sec`, umgerechnet über das Posting-Datum; der neuere Teil
    bleibt primär. Anteil des Zweitservers: `share` (0..1, z. B. 1.0 = alles Offene, wenn er
    viel schneller ist), sonst nach Verbindungen. Rückgabe (primär_tasks, sek_tasks, sek_lo)
    oder None, wenn sich ein Split nicht lohnt oder die Retention fehlt."""
    p = config.primary()
    rest = uncovered(done_intervals(conn, p, grp), p_start, p_upper)
    total = sum(b - a + 1 for a, b in rest)
    if not rest or (share is None and total < 2 * CHUNK):
        return None
    frac = share if share is not None else sec["connections"] / (sec["connections"] + p["connections"])
    target, acc, split_at = total * min(max(frac, 0.0), 1.0), 0, rest[-1][1]
    for a, b in rest:
        if acc + (b - a + 1) >= target:
            split_at = a + int(target - acc)
            break
        acc += b - a + 1
    split_at = min(split_at, p_upper)  # bei share=1.0 sonst eins hinter dem letzten Artikel
    pn, sn = conns[p["key"]], conns[sec["key"]]
    pn.group(grp)
    d0, d_split = _date_at(pn, p_start), _date_at(pn, split_at)
    _c, s_first, s_last = sn.group(grp)
    s_oldest = _date_at(sn, s_first)
    if None in (d0, d_split, s_oldest) or s_oldest > d0:
        log.info("%s: %s hat nicht genug Retention (ab %s) – bleibt primär", grp, sec["name"], _fmt_day(s_oldest))
        return None
    s_lo = article_at_time(sn, s_first, s_last, d0)
    s_hi = article_at_time(sn, s_first, s_last, d_split + config.SPLIT_OVERLAP_SECS) or s_last
    if s_lo is None or s_hi <= s_lo:
        return None
    p_tasks = []
    for a, b in uncovered(done_intervals(conn, p, grp), split_at, p_upper):
        p_tasks += _chunks(p, grp, a, b)
    log.info("%s: zeitlich geteilt bei %s – %s %d..%d (älterer Teil), %s %d..%d (neuerer Teil, nur Offenes)",
             grp, _fmt_day(d_split), sec["name"], s_lo, s_hi, p["name"], split_at, p_upper)
    return p_tasks, _chunks(sec, grp, s_lo, s_hi), s_lo


NET_ERRORS = (OSError, ConnectionError, zlib.error)  # Verbindungsabbrüche (nicht: NNTP-Antworten wie 411)


def _reconnect(conns):
    """Alle Planungs-Verbindungen neu aufbauen (gleiche Server). ServerUnavailable geht nach oben."""
    by_key = {s["key"]: s for s in config.servers()}
    for k in list(conns):
        try:
            conns[k].quit()
        except Exception:
            pass
        conns[k] = connect_to(by_key[k])


def _with_retries(what, conns, fn):
    """fn() bei Verbindungsabbrüchen bis MAX_RETRIES-mal wiederholen – mit neuen Verbindungen und
    wachsenden Pausen. -> Ergebnis von fn() oder ServerUnavailable (dann: diese Gruppe überspringen)."""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            return fn()
        except NET_ERRORS as e:
            wait = NET_BACKOFF[min(attempt, len(NET_BACKOFF)) - 1]
            log.error("Planung %s: Verbindungsfehler (Versuch %d/%d): %s – neu verbinden in %d s",
                      what, attempt, MAX_RETRIES, e, wait)
            if attempt == MAX_RETRIES or STOP.is_set():
                break
            _pause(wait)
            _reconnect(conns)
    raise ServerUnavailable(f"Planung {what}: nach {MAX_RETRIES} Versuchen aufgegeben")


def _plan_group(nntp_by_key, conn, grp, days, srv, split, share, secondaries):
    """-> (tasks, floor | None). Verbindungsfehler gehen nach oben (dort: Wiederholung)."""
    nntp = nntp_by_key[srv["key"]]
    upper = _primary_upper(conn, grp)
    if upper is None:
        log.warning("%s: noch nie gescannt – erst normal scannen", grp)
        return [], None
    try:
        if not srv["primary"]:
            upper = _on_other_server(nntp_by_key, srv, grp, upper)
        _count, first, last = nntp.group(grp)
    except NNTPError as e:
        log.warning("%s: GROUP fehlgeschlagen (%s) – übersprungen", grp, e.line)
        return [], None
    start = article_at_days_ago(nntp, first, last, days)
    if start is None or upper is None:
        log.info("%s: in den letzten %d Tagen keine Artikel", grp, days)
        return [], None
    if start >= upper:
        log.info("%s: letzte %d Tage schon abgedeckt (Fenster reicht bis Artikel %d)", grp, days, upper)
        return [], None
    d = _date_at(nntp, start)
    log.info("%s @%s: Backfill %d..%d = %s Artikel (zurück bis %s)", grp, srv["name"], start, upper,
             f"{upper - start + 1:,}", _fmt_day(d))
    if split and srv["primary"] and secondaries:
        try:
            res = _split_by_time(nntp_by_key, conn, grp, start, upper, secondaries[0], share)
        except NNTPError as e:  # Verbindungsabbrüche NICHT hier schlucken -> Wiederholung oben
            log.warning("%s: zeitlicher Split fehlgeschlagen (%s) – bleibt primär", grp, e)
            res = None
        if res:
            p_tasks, s_tasks, s_lo = res
            return p_tasks + s_tasks, (secondaries[0]["key"], grp, s_lo)
    return _chunks(srv, grp, start, upper), None


def _plan(nntp_by_key, conn, groups, days, mapping, split=False, share=None):
    """-> (tasks, floors, gescheiterte_gruppen). floors: [(srv_key, grp, lo)] für deep_floor."""
    tasks, floors, failed = [], [], []
    bf_state("delete")
    secondaries = [s for s in config.servers() if not s["primary"] and s["key"] in nntp_by_key]
    for grp in groups:
        try:
            t, floor = _with_retries(grp, nntp_by_key, lambda: _plan_group(
                nntp_by_key, conn, grp, days, mapping[grp], split, share, secondaries))
        except ServerUnavailable as e:
            log.error("%s – Gruppe wird in diesem Lauf übersprungen", e)
            failed.append(grp)
            continue
        tasks += t
        if floor:
            floors.append(floor)
    return tasks, floors, failed


def run(days=28, groups=None, workers=None, reset=False, chunk=None, split=False, share=None):
    free = shutil.disk_usage(os.path.dirname(config.DB_PATH) or ".").free
    if free < 1e9:
        raise SystemExit(f"Zu wenig Speicher: {free / 1e9:.1f} GB frei – Abbruch")
    if free < 5e9:
        log.warning("Nur %.1f GB frei – die DB wächst während des Backfills", free / 1e9)
    if chunk:
        global CHUNK
        CHUNK = chunk
    STOP.clear()
    conn = db.connect()
    groups = groups or config.groups()
    primary = config.primary()
    # Standard: nur primär. --split teilt jede Gruppe ZEITLICH zwischen Primär- und
    # Zweitserver (älterer Teil -> Zweitserver), wenn dessen Retention reicht.
    mapping = {g: primary for g in groups}
    needed = {s["key"]: s for s in (config.servers() if split else [primary])}
    lock_path = os.path.join(os.path.dirname(config.DB_PATH) or ".", "nightly.lock")
    with open(lock_path, "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)  # nightly (LOCK_NB) springt solange über
        if reset:
            with conn:
                conn.execute("DELETE FROM bf_done")
        conns = {}
        try:
            for k, s in needed.items():
                try:
                    conns[k] = connect_to(s)
                except ServerUnavailable as e:
                    if s["primary"]:
                        raise
                    log.error("%s – Backfill läuft ohne diesen Server", e)
            tasks, floors, plan_failed = _plan(conns, conn, groups, days, mapping, split=split, share=share)
        finally:
            for n in conns.values():
                n.quit()
        if not tasks:
            log.info("Nichts zu backfillen")
            conn.close()
            if plan_failed:
                raise ServerUnavailable(f"Planung gescheitert für: {', '.join(plan_failed)}")
            return
        with conn:
            for key, grp, lo in floors:
                conn.execute("INSERT INTO deep_floor(srv,grp,floor) VALUES(?,?,?) "
                             "ON CONFLICT(srv,grp) DO UPDATE SET floor=MIN(floor, excluded.floor)", (key, grp, lo))
        total = sum(e - s + 1 for _, _, s, e in tasks)
        per_srv = {}
        for srv, _g, s, e in tasks:
            name, t = per_srv.get(srv["key"], (srv["name"], 0))
            per_srv[srv["key"]] = (name, t + e - s + 1)
        log.info("Backfill: %d Aufgaben, %s Artikel (%s)", len(tasks), f"{total:,}",
                 ", ".join(f"{n}: {t:,}" for n, t in per_srv.values()))
        bf_state("start", total=total, per_srv=per_srv)
        t0 = time.time()
        run_id = db.run_start("backfill", close_stale=True)  # unter der Sperre: Altes ist sicher tot
        ok = _execute(tasks, lambda s: (workers or s["connections"]) if s["primary"] else s["connections"], "bf")
        if STOP.is_set():
            db.run_end(run_id, False, "abgebrochen (Stopp-Signal) – Neustart setzt fort")
            bf_state("delete")
            raise SystemExit(143)
        info = f"{total:,} Artikel, {len(per_srv)} Server"
        if plan_failed:
            info += f"; nicht geplant: {', '.join(plan_failed)}"
        ok = ok and not plan_failed
        db.run_end(run_id, ok, info)
        if not ok:
            raise ServerUnavailable("Backfill unvollständig (Abschnitte offen oder Gruppen nicht geplant) – Neustart setzt fort")
        n = conn.execute("SELECT COUNT(*), MIN(posted) FROM releases").fetchone()
        log.info("Backfill fertig in %.1f h – %d Releases, ältestes vom %s",
                 (time.time() - t0) / 3600, n[0],
                 time.strftime("%Y-%m-%d", time.localtime(n[1])) if n[1] else "?")
        bf_state("delete")
    conn.close()


# ---------- Nacht-Portion (Dynamic-Modus) ----------

def _floor(conn, srv, grp):
    """Tiefster bisher geplanter/gescannter Punkt dieser Gruppe auf srv (None = noch nie)."""
    row = conn.execute("SELECT floor FROM deep_floor WHERE srv=? AND grp=?", (srv["key"], grp)).fetchone()
    pre = _bf_prefix(srv, grp)
    old = conn.execute("SELECT MIN(CAST(substr(k, ?) AS INTEGER)) FROM bf_done WHERE substr(k,1,?)=?",
                       (len(pre) + 1, len(pre), pre)).fetchone()[0]
    vals = [v for v in (row[0] if row else None, old) if v is not None]
    return min(vals) if vals else None


def deep_night_portion(portion=None, hold_lock=True):
    """Dynamic-Modus (à la Atlas): pro Nacht N Artikel tiefer zurückgehen.

    Jede Gruppe läuft auf ihrem Server (assign()), alle Server parallel. Erweitert das
    älteste gescannte Fenster je Gruppe und Server schrittweise bis zum Gruppenanfang.
    Unfertige Portionen früherer Nächte werden zuerst nachgeholt (bf_done überspringt
    erledigte Blöcke), damit keine Lücken bleiben. state bleibt unberührt.
    """
    portion = portion or config.BACKFILL_PER_NIGHT
    if not portion:
        return
    conn = db.connect()
    groups = config.groups()
    mapping = assign(groups)
    servers = config.servers()
    pkey = config.primary()["key"]
    lock_path = os.path.join(os.path.dirname(config.DB_PATH) or ".", "nightly.lock")
    with open(lock_path, "w") as lock:
        if hold_lock:  # aus dem Nacht-Lauf: der hält nightly.lock schon selbst
            fcntl.flock(lock, fcntl.LOCK_EX)
        conns = {}
        for s in servers:
            try:
                conns[s["key"]] = connect_to(s)
            except ServerUnavailable as e:
                log.error("Deep-Portion: %s – dessen Gruppen werden heute übersprungen", e)
        tasks, plans = [], []
        try:
            for lo, hi, srv_key, grp in conn.execute(
                    "SELECT lo, hi, srv, grp FROM deep_plan WHERE done=0").fetchall():
                srv = next((s for s in servers if s["key"] == srv_key), None)
                if srv and srv_key in conns:
                    tasks += _chunks(srv, grp, lo, hi)
                    log.info("%s @%s: unfertige Portion %d..%d wird nachgeholt", grp, srv["name"], lo, hi)
            for grp in groups:
                if _primary_upper(conn, grp) is None:
                    continue  # nie gescannt -> normaler Scan ist zuständig
                srv = mapping[grp]
                try:
                    got = _group_floor(conn, srv, grp, conns)
                    if got and got[0] <= got[1] and not srv["primary"] and pkey in conns:
                        # Zweitserver am Gruppenanfang (kürzere Retention): auf dem Primärserver
                        # weiter – ab dem Datum, bis zu dem der Zweitserver gekommen ist
                        sec_first = got[1]
                        srv = config.primary()
                        got = _group_floor(conn, srv, grp, conns)
                        has_row = conn.execute("SELECT 1 FROM deep_floor WHERE srv=? AND grp=?",
                                               (srv["key"], grp)).fetchone()
                        if got and not has_row:
                            mapped = _map_article(conns, mapping[grp], srv, grp, sec_first)
                            if mapped is not None and mapped < got[0]:
                                log.info("%s: %s am Gruppenanfang – weiter auf %s ab Artikel %d",
                                         grp, mapping[grp]["name"], srv["name"], mapped)
                                got = (mapped, got[1])
                except (NNTPError, OSError) as e:
                    log.warning("%s: Planung fehlgeschlagen (%s)", grp, e)
                    continue
                if not got:
                    continue
                cur_floor, first = got
                if cur_floor <= first:
                    log.info("%s @%s: am Gruppenanfang angekommen", grp, srv["name"])
                    continue
                start = max(first, cur_floor - portion)
                log.info("%s @%s: Nacht-Portion %d Artikel tiefer (ab %d)", grp, srv["name"],
                         cur_floor - start, start)
                tasks += _chunks(srv, grp, start, cur_floor - 1)
                plans.append((srv["key"], grp, start, cur_floor - 1))
        finally:
            for n in conns.values():
                n.quit()
        if not tasks:
            log.info("Deep-Portion: nichts zu tun")
            conn.close()
            return
        with conn:  # Plan + neuer Boden VOR dem Scan festhalten (Abbruch -> nächste Nacht nachholen)
            for key, grp, lo, hi in plans:
                conn.execute("INSERT INTO deep_plan(srv,grp,lo,hi,created,done) VALUES(?,?,?,?,?,0)",
                             (key, grp, lo, hi, int(time.time())))
                conn.execute("INSERT INTO deep_floor(srv,grp,floor) VALUES(?,?,?) "
                             "ON CONFLICT(srv,grp) DO UPDATE SET floor=MIN(floor, excluded.floor)",
                             (key, grp, lo))
        total = sum(e - s + 1 for _, _, s, e in tasks)
        per_srv = {}
        for srv, _g, s, e in tasks:
            name, t = per_srv.get(srv["key"], (srv["name"], 0))
            per_srv[srv["key"]] = (name, t + e - s + 1)
        log.info("Deep-Portion: %d Aufgaben, %s Artikel (%s)", len(tasks), f"{total:,}",
                 ", ".join(f"{n}: {t:,}" for n, t in per_srv.values()))
        bf_state("start", total=total, per_srv=per_srv)
        ok = _execute(tasks, lambda s: s["connections"], "deep")
        if ok:
            with conn:
                conn.execute("UPDATE deep_plan SET done=1 WHERE done=0 AND srv IN (%s)"
                             % ",".join("?" * len(conns)), list(conns))
        bf_state("delete")
    n = conn.execute("SELECT COUNT(*) FROM releases").fetchone()[0]
    log.info("Deep-Portion fertig – %d Releases in der DB", n)
    conn.close()


def main():
    config.setup_logging()
    signal.signal(signal.SIGTERM, _on_sigterm)
    ap = argparse.ArgumentParser(description="Tiefer Backfill vor dem Scanfenster")
    ap.add_argument("--days", type=int, default=28, help="wie weit zurück (Tage)")
    ap.add_argument("--deep-portion", type=int, help="nur Nacht-Portion: N Artikel tiefer je Gruppe")
    ap.add_argument("--group", action="append", help="nur diese Gruppe(n)")
    ap.add_argument("--workers", type=int, help="parallele Verbindungen (primär)")
    ap.add_argument("--split", action="store_true",
                    help="jede Gruppe zeitlich zwischen Primär- und Zweitserver teilen")
    ap.add_argument("--share", type=float,
                    help="mit --split: Anteil des Zweitservers am Offenen (0..1, 1.0 = alles); "
                         "Standard nach Verbindungen")
    ap.add_argument("--reset", action="store_true", help="Block-Marker löschen (kompletter Neustart)")
    a = ap.parse_args()
    try:
        if a.deep_portion:
            deep_night_portion(a.deep_portion)
        else:
            run(days=a.days, groups=a.group, workers=a.workers, reset=a.reset, split=a.split, share=a.share)
    except ServerUnavailable as e:
        log.error("%s", e)
        raise SystemExit(1)


if __name__ == "__main__":
    main()
