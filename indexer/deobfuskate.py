"""Deobfuskation: PAR2/NFO-Bodies laden und echte Release-Namen gewinnen.

Viele Posts tragen verschleierte Hash-Namen. Der Scan legt sie als unbenannte
Pseudo-Releases ab (title='', nur in OBFUSKATE_GROUPS). Die Basis-PAR2 enthält
im Klartext die Dateiliste (PAR2-Pakete "PAR 2.0\\0FileDescription"), im NFO
steht meist der echte Titel. Dieser Lauf löst die Namen auf:

  PAR2 (kleinste zuerst) -> Dateinamen -> größte Videodatei = Titel
  Fallback NFO -> Titelzeile
  deutsch?     -> Release befördern (Titel/Kategorie aktualisieren)
  nicht deutsch oder klar erkennbar fremdsprachig -> Release löschen
  unauflösbar  -> stehen lassen; TTL-Aufräumjob entfernt alte Pseudos

Zusätzlich: --probe misst ohne DB-Änderung, wie viele aktuelle obfuskierte
Posts überhaupt auflösbar sind (Entscheidungsgrundlage).

PAR2-Paketaufbau (Spec): Magic(8) Length(8) MD5(16) Type(16) Body.
FileDesc-Body: FileMD5(16) MD5-16k(16) Size(8) Name(NUL-terminiert)
=> Name beginnt bei Offset 48+40=88.

python -m indexer.deobfuskate [--limit N] [--group g] | --probe
"""
import argparse
import logging
import re
import struct
import time

from . import config, db, normalize
from .nntp import NNTPError
from .scan import _connect

log = logging.getLogger("deobfuskate")

PACKET_MAGIC = b"PAR2\0PKT"
FILEDESC_MAGIC = b"PAR 2.0\0FileDesc"
VIDEO_RE = re.compile(r"\.(?:mkv|mp4|avi|m2ts|ts|mpg|mpeg|iso|vob|mov|wmv)$", re.I)
SUBTITLE_RE = re.compile(r"\.(?:srt|sub|idx|ass|ssa)$", re.I)
PAR2_RE = re.compile(r"\.par2", re.I)
VOL_RE = re.compile(r"\.vol", re.I)
NFO_RE = re.compile(r"\.nfo", re.I)


# ---------- Decoder ----------

def ydecode(lines):
    """yEnc-Body (Byte-Zeilen) decodieren."""
    out = bytearray()
    for line in lines:
        if line.startswith((b"=ybegin", b"=ypart", b"=yend")):
            continue
        esc = False
        for c in line:
            if esc:
                v = (c - 64) & 0xFF
                out.append(v)
                esc = False
            elif c == 0x3D:  # '='
                esc = True
            else:
                out.append((c - 42) & 0xFF)
    return bytes(out)


# PAR2-Paketaufbau (Spec, an echten Paketen verifiziert):
#   Magic(8) Length(8) PacketMD5(16) RecoverySetID(16) | Typ(16) ab Offset 48 | Body ab 64
# FileDesc-Body: FileMD5(16) Hash16k(16) FileLength(8) -> Name NUL-terminiert ab Offset 104
_PKT_TYPE_OFF = 48
_NAME_OFF = 104


def par2_filenames(data):
    """Dateinamen aus PAR2-FileDescription-Paketen (eigener Parser)."""
    names = []
    i, n = 0, len(data)
    while i + _NAME_OFF <= n:
        j = data.find(PACKET_MAGIC, i)
        if j < 0 or j + _NAME_OFF > n:
            break
        ln = struct.unpack("<Q", data[j + 8:j + 16])[0]
        if ln < _NAME_OFF or j + ln > n:
            i = j + 8
            continue
        if data[j + _PKT_TYPE_OFF:j + _PKT_TYPE_OFF + 16] == FILEDESC_MAGIC:
            raw = data[j + _NAME_OFF:j + ln].split(b"\x00", 1)[0]
            if raw:
                try:
                    names.append(raw.decode("utf-8"))
                except UnicodeDecodeError:
                    names.append(raw.decode("latin-1"))
        i = j + ln
    return names


def nfo_title(body):
    """Release-Namen aus einem NFO-Text raten."""
    text = body.decode("utf-8", "replace")
    lines = [l.strip(" |\\/*-_.+~#\t") for l in text.splitlines()[:60]]
    # bevorzugt: zeilenweise German-Release-Name (Punkte/Bindestriche + Deutsch-Marker)
    for l in lines:
        if 8 <= len(l) <= 300 and re.search(r"[.\-_ ]", l) and normalize.is_german(l) \
                and not l.lower().startswith(("http", "www")):
            return l[:200]
    best = ""
    for l in lines:
        if len(l) > len(best) and re.search(r"[A-Za-zÄÖÜäöüß]{3}", l) \
                and not l.lower().startswith(("http", "www")):
            best = l
    return best[:200]


def clean_release_name(name):
    """Aus einem Dateinamen einen Release-Titel machen."""
    name = (name or "").strip().strip('"')
    if not name:
        return ""
    name = normalize._clean(normalize._strip_ext(name))
    if len(name) < 4 or normalize.is_junk(name):
        return ""
    return name


# ---------- NNTP ----------

def _fetch(nntp, msgid):
    """BODY laden und yEnc-decoden; None wenn Artikel weg."""
    nntp._send(f"BODY <{msgid.strip('<>')}>")
    code, line = nntp._resp()
    if code != 222:
        return None
    return ydecode(list(nntp._multiline(line)))


def _title_from_par2(nntp, candidates):
    # Segment 1 (part=1) zuerst: mehrteilige PAR2s beginnen nur dort mit dem Paketanfang
    for msgid, _grp, sz, _part in sorted(candidates, key=lambda x: (x[3] != 1, x[2] or 0))[:2]:
        data = _fetch(nntp, msgid)
        if not data:
            continue
        names = par2_filenames(data)
        if not names:
            continue
        videos = [n for n in names if VIDEO_RE.search(n)]
        pool = videos or [n for n in names if not SUBTITLE_RE.search(n)] or names
        t = clean_release_name(max(pool, key=len))
        if t:
            return t
    return ""


def _title_from_nfo(nntp, candidates):
    for msgid, _grp in candidates[:1]:
        data = _fetch(nntp, msgid)
        if not data:
            continue
        t = clean_release_name(nfo_title(data))
        if t:
            return t
    return ""


# ---------- Hauptlauf ----------

def run(limit=None, group=None):
    conn = db.connect()
    _ttl_cleanup(conn)  # zuerst: abgelaufene Pseudos gar nicht erst laden/anfragen
    where = ["r.title = ''"]
    args = []
    if group:
        where.append("r.grp = ?")
        args.append(group)
    rows = conn.execute(
        "SELECT r.id, a.message_id, a.grp, a.file_key, a.bytes, a.part"
        " FROM releases r JOIN articles a ON a.release_id = r.id"
        " WHERE " + " AND ".join(where) + " ORDER BY r.id DESC, a.bytes ASC", args
    ).fetchall()
    by_rel = {}
    for r in rows:
        d = by_rel.setdefault(r["id"], {"par2": [], "nfo": []})
        fk = r["file_key"] or ""
        if PAR2_RE.search(fk) and not VOL_RE.search(fk):
            d["par2"].append((r["message_id"], r["grp"], r["bytes"], r["part"]))
        elif NFO_RE.search(fk):
            d["nfo"].append((r["message_id"], r["grp"]))
    if limit:
        keep = list(by_rel)[:limit]
        by_rel = {k: by_rel[k] for k in keep}
    n_rels = len(by_rel)
    log.info("Deobfuskation: %d unbenannte Releases", n_rels)
    if not n_rels:
        _ttl_cleanup(conn)
        conn.close()
        return
    nntp = _connect()
    renamed = deleted = unresolved = 0
    try:
        for rid, d in by_rel.items():
            try:
                new_title = _title_from_par2(nntp, d["par2"]) if d["par2"] else ""
                if not new_title and d["nfo"]:
                    new_title = _title_from_nfo(nntp, d["nfo"])
            except (OSError, ConnectionError, NNTPError) as e:
                log.warning("Verbindungsfehler (%s) – reconnect", e)
                nntp.quit()
                nntp = _connect()
                continue
            if new_title:
                if normalize.is_german(new_title):
                    season, episode, episode_end = normalize.episode_info(new_title)
                    cat = normalize.category(new_title, season, episode)
                    with conn:
                        conn.execute(
                            "UPDATE releases SET title=?, title_compact=?, title_words=?,"
                            " category=?, season=?, episode=?, episode_end=?, parse_v=? WHERE id=?",
                            (new_title, normalize.compact(new_title), normalize.title_words(new_title),
                             cat, season, episode, episode_end, db.PARSE_V, rid))
                    renamed += 1
                    log.info("Release %d -> %s", rid, new_title)
                else:
                    # aufgelöst, aber nicht deutsch -> Publisher-Müll, weg damit
                    with conn:
                        conn.execute("DELETE FROM releases WHERE id=?", (rid,))
                    deleted += 1
            else:
                unresolved += 1
            done = renamed + deleted + unresolved
            if done % 50 == 0:
                log.info("Deobfuskation: %d/%d (benannt %d, gelöscht %d)", done, n_rels, renamed, deleted)
    finally:
        nntp.quit()
    _ttl_cleanup(conn)
    conn.close()
    log.info("Deobfuskation fertig: %d benannt, %d gelöscht, %d unauflösbar", renamed, deleted, unresolved)


def _ttl_cleanup(conn):
    """Alte unbenannte Pseudos entfernen (DB begrenzen)."""
    cutoff = int(time.time()) - config.OBFUSKATE_TTL_DAYS * 86400
    with conn:
        n = conn.execute("SELECT COUNT(*) FROM releases WHERE title='' AND posted < ?", (cutoff,)).fetchone()[0]
        if n:
            conn.execute("DELETE FROM releases WHERE title='' AND posted < ?", (cutoff,))
            log.info("TTL-Aufräumjob: %d alte unbenannte Releases gelöscht", n)


# ---------- Probe (ohne DB-Änderung) ----------

def probe(groups=None, window=10000, limit=50):
    """Wie viele aktuelle obfuskierte Posts sind per PAR2/NFO auflösbar?"""
    groups = groups or list(config.OBFUSKATE_GROUPS)
    nntp = _connect()
    try:
        for g in groups:
            try:
                _count, first, last = nntp.group(g)
            except NNTPError as e:
                log.warning("%s: GROUP fehlgeschlagen (%s)", g, e.line)
                continue
            rows = nntp.xover(max(first, last - window + 1), last)
            cands = []
            clear = 0
            for _num, subj, _frm, _date, mid, size in rows:
                p = normalize.parse_subject(subj)
                if p["title"] and not normalize.is_junk(p["title"]):
                    clear += 1
                    continue
                fk = p["file_key"] or ""
                if NFO_RE.search(fk):
                    cands.append(("nfo", mid, size, p["part"]))
                elif PAR2_RE.search(fk) and not VOL_RE.search(fk):
                    cands.append(("par2", mid, size, p["part"]))
            resolved = german = 0
            beispiele = []
            for kind, mid, _sz, _part in sorted(cands, key=lambda x: (x[3] != 1, x[2] or 0))[:limit]:
                data = _fetch(nntp, mid)
                if not data:
                    continue
                t = ""
                if kind == "par2":
                    names = par2_filenames(data)
                    if names:
                        videos = [n for n in names if VIDEO_RE.search(n)]
                        pool = videos or names
                        t = clean_release_name(max(pool, key=len))
                else:
                    t = clean_release_name(nfo_title(data))
                if not t:
                    continue
                resolved += 1
                if normalize.is_german(t):
                    german += 1
                    beispiele.append(t[:70])
            log.info(
                "PROBE %s: %d Artikel, klar=%d, obfuskierte Kandidaten=%d, "
                "probiert<=%d, aufgelöst=%d, davon deutsch=%d",
                g, len(rows), clear, len(cands), limit, resolved, german)
            for b in beispiele[:5]:
                log.info("   dt. Beispiel: %s", b)
    finally:
        nntp.quit()


def main():
    config.setup_logging()
    ap = argparse.ArgumentParser(description="PAR2/NFO-Deobfuskation")
    ap.add_argument("--limit", type=int, help="max. Releases pro Lauf")
    ap.add_argument("--group", action="append")
    ap.add_argument("--probe", action="store_true", help="nur messen, nichts ändern")
    ap.add_argument("--window", type=int, default=10000, help="Probe: Artikel je Gruppe")
    a = ap.parse_args()
    if a.probe:
        probe(window=a.window, groups=a.group)
    else:
        run(limit=a.limit, group=a.group[0] if a.group else None)


if __name__ == "__main__":
    main()
