"""Prüft die konfigurierten Gruppen beim Provider (GROUP) und schlägt bei 411
per LIST ACTIVE Alternativen vor (z. B. a.b.h.german -> alt.binaries.h*.german).

python -m indexer.groups              # konfigurierte Gruppen prüfen
python -m indexer.groups a.b.d.pw     # einzelne (abgekürzte) Namen auflösen
"""
import sys

from . import config
from .nntp import NNTPError, connect_from_config


def list_active(nntp, pattern):
    nntp._send(f"LIST ACTIVE {pattern}")
    code, line = nntp._resp()
    if code != 215:
        return []
    out = []
    for raw in nntp._multiline():
        p = raw.decode("utf-8", "replace").split()
        if len(p) >= 3:
            out.append((p[0], max(0, int(p[1]) - int(p[2]))))
    return sorted(out, key=lambda x: -x[1])


def wildcard(name):
    parts = name.split(".")
    head = parts[:2] if parts[:2] == ["alt", "binaries"] else []
    rest = parts[len(head):]
    return ".".join(head + [p if len(p) > 3 else p + "*" for p in rest])


def main():
    config.setup_logging()
    names = [config.expand_group(n) for n in sys.argv[1:]] or config.groups()
    nntp = connect_from_config()
    ok = 0
    for g in names:
        try:
            count, first, last = nntp.group(g)
            print(f"OK    {g:<40} {last - first + 1:>15,} Artikel")
            ok += 1
        except NNTPError as e:
            print(f"FEHLT {g:<40} ({e.line.strip()})")
            for name, n in list_active(nntp, wildcard(g))[:5]:
                print(f"      -> meintest du {name} ({n:,} Artikel)?")
    print(f"\n{ok}/{len(names)} Gruppen vorhanden")
    nntp.quit()


if __name__ == "__main__":
    main()
