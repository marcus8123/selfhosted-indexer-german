"""Nightly: Scan → Deobfuskation → Tiefen-Portion → Prune → Verfügbarkeit.
Jeder Lauf wird in `runs` protokolliert (Dashboard).

Zwei Sperren:
- scan.lock    – nur ein Nacht-Lauf gleichzeitig.
- nightly.lock – „schwere“ Arbeit: Backfill, Tiefen-Portion, Prune, Reset. Ein Backfill hält sie
                 oft stundenlang.
Der Scan neuer Releases fügt nur hinzu und läuft daher auch während eines Backfills. Alles,
was Releases löscht oder umbenennt (Deobfuskation, Prune, Verfügbarkeit) oder bf_done
braucht (Tiefe), wartet auf nightly.lock – höchstens NIGHTLY_WAIT_HOURS.

python -m indexer.nightly
"""
import fcntl
import logging
import os
import sys
import time

from . import avail, backfill, config, db, deobfuskate, prune, scan

log = logging.getLogger("nightly")

WAIT_POLL = 60  # s zwischen zwei Blicken auf die Backfill-Sperre


def _lock_path(name):
    return os.path.join(os.path.dirname(config.DB_PATH) or ".", name)


def _try_lock(f):
    try:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return True
    except BlockingIOError:
        return False


def _sleep(seconds):
    """Eigene Funktion, damit Tests das Warten abkürzen können."""
    time.sleep(seconds)


def run():
    with open(_lock_path("scan.lock"), "w") as scan_lock:
        if not _try_lock(scan_lock):
            log.warning("Nightly läuft bereits – Abbruch")
            rid = db.run_start("nightly")
            db.run_end(rid, False, "übersprungen: ein anderer Nacht-Lauf läuft noch")
            return 1
        t0 = time.time()
        run_id = db.run_start("nightly", close_stale=True)  # scan.lock gehalten: alte Nacht-Läufe sind tot
        try:
            rc, info = _steps()
        except Exception as e:
            db.run_end(run_id, False, f"Abbruch: {e}")
            raise
        db.run_end(run_id, rc == 0, f"{info} ({(time.time() - t0) / 60:.0f} min)")
        log.info("=== Nightly fertig in %.0f min ===", (time.time() - t0) / 60)
        return rc


def _steps():
    """Die Schritte des Nacht-Laufs. -> (Rückgabecode, Kurzinfo fürs Dashboard)"""
    log.info("=== Nightly: Scan ===")
    try:
        scan.run()
    except scan.ServerUnavailable as e:
        log.error("%s – Rest wird übersprungen", e)
        return 1, f"Scan fehlgeschlagen: {e}"
    with open(_lock_path("nightly.lock"), "w") as heavy:
        waited = 0.0
        if not _try_lock(heavy):
            log.info("Backfill läuft – Scan ist erledigt, der Rest wartet auf dessen Ende "
                     "(höchstens %.0f h)", config.NIGHTLY_WAIT_HOURS)
            deadline = time.time() + config.NIGHTLY_WAIT_HOURS * 3600
            t_wait = time.time()
            while not _try_lock(heavy):
                if time.time() >= deadline:
                    log.warning("Backfill läuft noch – Deobfuskation, Tiefe, Prune, Verfügbarkeit "
                                "heute übersprungen (nächste Nacht)")
                    return 0, "Scan ok; Rest übersprungen, Backfill lief die ganze Wartezeit"
                _sleep(WAIT_POLL)
            waited = time.time() - t_wait
            log.info("Backfill fertig nach %.0f min Wartezeit – weiter", waited / 60)
        rc, info = _heavy_steps()
        if waited:
            info = f"{info}; {waited / 60:.0f} min auf Backfill gewartet"
        return rc, info


def _heavy_steps():
    problems = []
    log.info("=== Nightly: Deobfuskation (PAR2/NFO) ===")
    try:
        deobfuskate.run()
    except Exception:
        log.exception("Deobfuskation fehlgeschlagen – weiter")
        problems.append("Deobfuskation")
    log.info("=== Nightly: Deep-Portion ===")
    try:
        backfill.deep_night_portion(hold_lock=False)  # nightly.lock halten wir schon
    except Exception:
        log.exception("Deep-Portion fehlgeschlagen")
        problems.append("Tiefen-Portion")
    log.info("=== Nightly: Prune ===")
    prune.run()
    log.info("=== Nightly: Verfügbarkeit (STAT-Stichproben) ===")
    try:
        c = db.connect()
        db.reparse(c)  # Titel, die Prozesse mit älterem Code angelegt haben
        c.close()
        avail.run()
    except Exception:
        log.exception("Verfügbarkeitsprüfung fehlgeschlagen")
        problems.append("Verfügbarkeit")
    return (1, "Fehler in: " + ", ".join(problems)) if problems else (0, "Scan, Deobfuskation, Tiefe, Prune, Verfügbarkeit ok")


def main():
    config.setup_logging()
    sys.exit(run())


if __name__ == "__main__":
    main()
