"""Verfügbarkeitsprüfung: sind die Artikel abrufbarer Releases noch beim Provider?

Takedowns löschen oft nur einzelne Segmente mitten in einem Release; der Prune prüft nur das
erste. Hier werden je Release AVAIL_SAMPLES Segmente über die Dateien verteilt (ohne
par2/nfo/sfv) per STAT <message-id> geprüft – zuerst auf dem Primärserver, fehlende zusätzlich
auf allen weiteren (Message-IDs sind überall gleich). Fehlen mindestens AVAIL_HIDE_MISSING
Stichproben auf ALLEN Servern, blendet die API das Release aus (db.VISIBLE_SQL); gelöscht wird
nichts. Erneute Prüfung nach AVAIL_RECHECK_DAYS. Läuft im Nacht-Lauf nach dem Prune.

python -m indexer.avail [--all]
"""
import argparse
import logging
import re
import time

from . import config, db
from .nntp import NNTPError, connect_server

log = logging.getLogger("avail")
SKIP_RE = re.compile(r"\.(?:par2|nfo|sfv|nzb|jpg|png|txt)\b", re.I)
PRESENT = (223, 220, 221)


def samples(conn, rid, k=None):
    """k Message-IDs, gleichmäßig über die (sortierten) Segmente der Nutzdateien verteilt."""
    k = k or config.AVAIL_SAMPLES
    arts = conn.execute("SELECT message_id, file_key FROM articles WHERE release_id=? ORDER BY file_key, part",
                        (rid,)).fetchall()
    data = [a for a in arts if not SKIP_RE.search(a[1] or "")] or arts
    if not data:
        return []
    n = min(k, len(data))
    idx = sorted({round(i * (len(data) - 1) / max(n - 1, 1)) for i in range(n)})
    return [data[i][0] for i in idx]


class Checker:
    """STAT über alle Server, Verbindungen werden wiederverwendet und bei Fehlern neu aufgebaut."""

    def __init__(self):
        self.servers = config.servers()
        self.conns = {}

    def _stat(self, srv, mid):
        for attempt in range(2):
            try:
                n = self.conns.get(srv["key"])
                if n is None:
                    n = self.conns[srv["key"]] = connect_server(srv)
                n._send(f"STAT <{mid.strip('<>')}>")
                code, _line = n._resp()
                return code
            except (OSError, ConnectionError, NNTPError) as e:
                log.warning("%s: STAT fehlgeschlagen (%s) – neu verbinden", srv["name"], e)
                old = self.conns.pop(srv["key"], None)
                if old:
                    old.quit()
        return None  # unbekannt: zählt NICHT als fehlend

    def missing_everywhere(self, mid):
        """True = auf allen Servern weg, False = irgendwo da, None = nicht feststellbar."""
        unknown = False
        for srv in self.servers:
            code = self._stat(srv, mid)
            if code in PRESENT:
                return False
            if code is None:
                unknown = True
        return None if unknown else True

    def close(self):
        for n in self.conns.values():
            n.quit()
        self.conns.clear()


def run(check_all=False, max_seconds=None):
    """Prüft fällige, sonst sichtbare Releases. -> (geprüft, ausgeblendet)"""
    max_seconds = config.AVAIL_MAX_SECONDS if max_seconds is None else max_seconds
    conn = db.connect()
    now = int(time.time())
    due = now - config.AVAIL_RECHECK_DAYS * 86400
    # Kandidaten: sichtbar ohne Rücksicht auf eine frühere Prüfung (die wird ja erneuert)
    base = "complete >= ? AND (size >= ? OR size = 0) AND title != ''"
    args = db.visible_args()[:2]
    where = base if check_all else base + " AND (avail_checked IS NULL OR avail_checked < ?)"
    rows = conn.execute(f"SELECT id, title FROM releases WHERE {where} ORDER BY avail_checked IS NOT NULL, "
                        "avail_checked, posted DESC", args + ([] if check_all else [due])).fetchall()
    if not rows:
        log.info("Verfügbarkeit: nichts fällig")
        conn.close()
        return 0, 0
    log.info("Verfügbarkeit: %d Releases zu prüfen (%d Stichproben je Release)", len(rows), config.AVAIL_SAMPLES)
    chk = Checker()
    t0, checked, hidden = time.time(), 0, 0
    try:
        for rid, title in rows:
            if time.time() - t0 > max_seconds:
                log.info("Verfügbarkeit: Zeitbudget erreicht – Rest beim nächsten Lauf")
                break
            mids = samples(conn, rid)
            verdicts = [chk.missing_everywhere(m) for m in mids]
            if any(v is None for v in verdicts) and not any(verdicts):
                continue  # Server nicht erreichbar: lieber gar kein Urteil
            miss = sum(1 for v in verdicts if v)
            with conn:
                conn.execute("UPDATE releases SET avail_checked=?, avail_samples=?, avail_missing=? WHERE id=?",
                             (int(time.time()), len(mids), miss, rid))
            checked += 1
            if miss >= config.AVAIL_HIDE_MISSING:
                hidden += 1
                log.info("Verfügbarkeit: %s – %d/%d Stichproben weg → ausgeblendet", title[:70], miss, len(mids))
    finally:
        chk.close()
        conn.close()
    log.info("Verfügbarkeit: %d geprüft in %.0f s, %d ausgeblendet", checked, time.time() - t0, hidden)
    return checked, hidden


def main():
    config.setup_logging()
    ap = argparse.ArgumentParser(description="Verfügbarkeitsprüfung per STAT-Stichproben")
    ap.add_argument("--all", action="store_true", help="alle sichtbaren Releases sofort prüfen")
    a = ap.parse_args()
    run(check_all=a.all)


if __name__ == "__main__":
    main()
