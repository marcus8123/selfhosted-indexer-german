"""Aufträge aus dem Dashboard (Backfill erweitern), ausgeführt vom Scheduler.

Das Dashboard schreibt nur einen geprüften Auftrag in die Tabelle `jobs`; der Scheduler
(läuft dauerhaft) holt ihn ab und startet `python -m indexer.backfill …` als Unterprozess.
Kein Docker-Zugriff nötig. Hält ein anderer Backfill oder der Nacht-Lauf die Sperre,
bleibt der Auftrag "wartet". Abbrechen: Status "abbrechen" -> SIGTERM an den Prozess
(Fortschritt liegt blockweise in bf_done, ein Neustart setzt fort).

Parameter (geprüft): server (Name aus config.servers(), z. B. "sekundär"), days (1..730),
groups (Teilmenge der konfigurierten Gruppen), connections (1..MAX_CONNECTIONS).
Zweitserver: --split --share 1.0 (übernimmt alles Offene im Zeitraum, umgerechnet übers
Datum); Primärserver: nur primär.
"""
import fcntl
import json
import logging
import os
import signal
import subprocess
import sys
import time

from . import config, db

log = logging.getLogger("jobs")
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MAX_DAYS = 730
MAX_CONNECTIONS = 30


def validate(p):
    servers = {s["name"]: s for s in config.servers()}
    srv = servers.get(str(p.get("server", "")))
    if not srv:
        raise ValueError("unbekannter Server")
    try:
        days = int(p.get("days"))
    except (TypeError, ValueError):
        raise ValueError("Tage fehlen")
    if not 1 <= days <= MAX_DAYS:
        raise ValueError(f"Tage müssen zwischen 1 und {MAX_DAYS} liegen")
    allowed = config.groups()
    groups = [g for g in (p.get("groups") or []) if g in allowed]
    if not groups:
        raise ValueError("keine gültige Gruppe gewählt")
    conns = p.get("connections")
    conns = srv["connections"] if conns in (None, "") else int(conns)
    if not 1 <= conns <= MAX_CONNECTIONS:
        raise ValueError(f"Verbindungen müssen zwischen 1 und {MAX_CONNECTIONS} liegen")
    return {"server": srv["name"], "days": days, "groups": groups, "connections": conns}


def request(params):
    v = validate(params)
    c = db.connect()
    try:
        cur = c.execute("INSERT INTO jobs(kind, params, requested, status) VALUES('backfill', ?, ?, 'wartet')",
                        (json.dumps(v), int(time.time())))
        c.commit()
        log.info("Auftrag %d: Backfill %s, %d Tage, %d Gruppen, %d Verbindungen", cur.lastrowid,
                 v["server"], v["days"], len(v["groups"]), v["connections"])
        return cur.lastrowid
    finally:
        c.close()


def cancel(job_id):
    c = db.connect()
    try:
        c.execute("UPDATE jobs SET status='abgebrochen', finished=?, info='vor dem Start abgebrochen' "
                  "WHERE id=? AND status='wartet'", (int(time.time()), job_id))
        c.execute("UPDATE jobs SET status='abbrechen' WHERE id=? AND status='läuft'", (job_id,))
        c.commit()
    finally:
        c.close()


def command(v):
    srv = next(s for s in config.servers() if s["name"] == v["server"])
    cmd = [sys.executable, "-m", "indexer.backfill", "--days", str(v["days"])]
    env = dict(os.environ)
    if srv["primary"]:
        cmd += ["--workers", str(v["connections"])]
    else:
        cmd += ["--split", "--share", "1.0"]
        env["NNTP2_CONNECTIONS"] = str(v["connections"])
    for g in v["groups"]:
        cmd += ["--group", g]
    return cmd, env


def _lock_busy():
    path = os.path.join(os.path.dirname(config.DB_PATH) or ".", "nightly.lock")
    with open(path, "w") as f:
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        fcntl.flock(f, fcntl.LOCK_UN)
    return False


def run_next(poll=5):
    """Ältesten wartenden Auftrag ausführen (blockiert bis zum Ende). -> Job-ID oder None."""
    c = db.connect()
    try:
        row = c.execute("SELECT id, params FROM jobs WHERE status='wartet' ORDER BY id LIMIT 1").fetchone()
        if not row:
            return None
        jid, params = row[0], json.loads(row[1])
        if _lock_busy():
            c.execute("UPDATE jobs SET info='wartet: Sperre belegt (anderer Backfill oder Nacht-Lauf)' WHERE id=?", (jid,))
            c.commit()
            return None
        cmd, env = command(params)
        c.execute("UPDATE jobs SET status='läuft', started=?, info=? WHERE id=?",
                  (int(time.time()), " ".join(cmd[3:]), jid))
        c.commit()
        log.info("Auftrag %d startet: %s", jid, " ".join(cmd[2:]))
        proc = subprocess.Popen(cmd, cwd=ROOT, env=env)
        cancelled = False
        while proc.poll() is None:
            time.sleep(poll)
            st = c.execute("SELECT status FROM jobs WHERE id=?", (jid,)).fetchone()
            if st and st[0] == "abbrechen" and not cancelled:
                log.info("Auftrag %d: Abbruch angefordert – SIGTERM", jid)
                proc.send_signal(signal.SIGTERM)
                cancelled = True
        rc = proc.returncode
        status = "abgebrochen" if cancelled else ("fertig" if rc == 0 else "fehler")
        info = "abgebrochen – Neustart setzt fort" if cancelled else ("ok" if rc == 0 else f"Rückgabecode {rc} – Log des Schedulers prüfen")
        c.execute("UPDATE jobs SET status=?, finished=?, info=? WHERE id=?", (status, int(time.time()), info, jid))
        c.commit()
        log.info("Auftrag %d: %s (%s)", jid, status, info)
        return jid
    finally:
        c.close()


def loop(stop=None, interval=15):
    """Endlosschleife für den Scheduler-Thread."""
    c = db.connect()
    # Aufträge, die beim letzten Neustart des Schedulers mitten im Lauf waren -> erneut einreihen
    c.execute("UPDATE jobs SET status='wartet', info='nach Neustart des Schedulers erneut eingereiht' "
              "WHERE status='läuft'")
    c.execute("UPDATE jobs SET status='abgebrochen', finished=?, info='abgebrochen (Scheduler-Neustart)' "
              "WHERE status='abbrechen'", (int(time.time()),))
    c.commit()
    c.close()
    while not (stop and stop.is_set()):
        try:
            run_next()
        except Exception:
            log.exception("Auftrags-Schleife")
        time.sleep(interval)
