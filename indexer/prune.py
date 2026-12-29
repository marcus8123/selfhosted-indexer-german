"""Prune: HEAD auf first_msgid jedes Releases älter als N Stunden. 430 -> löschen.

python -m indexer.prune
"""
import logging
import time

from . import config, db
from .nntp import NNTPError, connect_server

log = logging.getLogger("prune")
GONE = (430,)
ALIVE = (220, 221, 223)


def run():
    conn = db.connect()
    cutoff = int(time.time()) - config.PRUNE_MIN_AGE_HOURS * 3600
    rows = conn.execute(
        "SELECT id, title, first_msgid FROM releases WHERE posted < ? ORDER BY posted ASC", (cutoff,)
    ).fetchall()
    log.info("Prune: prüfe %d Releases (%s, älter als %dh)", len(rows), config.PRUNE_COMMAND, config.PRUNE_MIN_AGE_HOURS)
    servers = []
    for srv in config.servers():
        servers.append(srv)
    conns = [None] * len(servers)
    deleted = alive = errors = 0

    def check(i, msgid):
        """HEAD/STAT auf Server i; verbindet bei Bedarf neu. Rückgabe: True=weg(430), False=da."""
        nonlocal errors
        for attempt in range(3):
            try:
                if conns[i] is None:
                    conns[i] = connect_server(servers[i])
                return conns[i].check(msgid, config.PRUNE_COMMAND) in GONE
            except (OSError, ConnectionError, NNTPError) as e:
                errors += 1
                log.warning("%s: Fehler bei %s: %s – reconnect", servers[i]["host"], msgid, e)
                if conns[i]:
                    conns[i].quit()
                conns[i] = None
                time.sleep(3)
        # Konnte nicht geprüft werden -> sicherheitshalber "da" (nicht löschen)
        return False

    i = 0
    for rid, title, msgid in rows:
        # weg nur, wenn der Artikel auf ALLEN Servern weg ist (Retention/Takedown kann abweichen)
        gone = all(check(si, msgid) for si in range(len(servers)))
        if gone:
            with conn:
                conn.execute("DELETE FROM articles WHERE release_id=?", (rid,))
                conn.execute("DELETE FROM releases WHERE id=?", (rid,))
            deleted += 1
            log.debug("gelöscht: %s", title)
        else:
            alive += 1
            conn.execute("UPDATE releases SET checked=? WHERE id=?", (int(time.time()), rid))
        i += 1
        if i % 1000 == 0:
            conn.commit()
            log.info("Prune: %d/%d – %d gelöscht", i, len(rows), deleted)
    conn.commit()
    for c in conns:
        if c:
            c.quit()
    log.info("Prune fertig: %d noch da, %d gelöscht, %d Fehler", alive, deleted, errors)
    conn.close()


def main():
    config.setup_logging()
    run()


if __name__ == "__main__":
    main()
