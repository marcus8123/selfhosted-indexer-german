"""Konfiguration ausschließlich über Umgebungsvariablen."""
import logging
import os


def _int(name, default):
    v = os.environ.get(name, "").strip()
    return int(v) if v else default


def _bool(name, default):
    v = os.environ.get(name, "").strip().lower()
    if not v:
        return default
    return v in ("1", "true", "yes", "on")


NNTP_HOST = os.environ.get("NNTP_HOST", "")
NNTP_PORT = _int("NNTP_PORT", 563)
NNTP_USER = os.environ.get("NNTP_USER", "")
NNTP_PASS = os.environ.get("NNTP_PASS", "")
NNTP_SSL = _bool("NNTP_SSL", True)
NNTP_VERIFY = _bool("NNTP_VERIFY", True)
NNTP_TIMEOUT = _int("NNTP_TIMEOUT", 120)
NNTP_GZIP = _bool("NNTP_GZIP", True)  # XFEATURE COMPRESS GZIP, falls der Server es kann

# Zweit-Server (optional, zweiter Provider): eigene Gruppen/Zeitabschnitte im Backfill,
# Prune löscht erst, wenn der Artikel ÜBERALL weg ist (Retention/Takedown kann abweichen)
NNTP2_HOST = os.environ.get("NNTP2_HOST", "")
NNTP2_PORT = _int("NNTP2_PORT", 563)
NNTP2_USER = os.environ.get("NNTP2_USER", "")
NNTP2_PASS = os.environ.get("NNTP2_PASS", "")
NNTP2_SSL = _bool("NNTP2_SSL", True)


SCAN_CONNECTIONS = _int("SCAN_CONNECTIONS", 6)  # parallele Verbindungen je Server
NNTP2_CONNECTIONS = _int("NNTP2_CONNECTIONS", SCAN_CONNECTIONS)
# Tiefen-Backfill auf alle Server verteilen (je Gruppe genau ein Server, wie Atlas)
DEEP_SPLIT = _bool("DEEP_SPLIT", True)
# Überlappung beim Übergang einer Gruppe auf einen anderen Server (Datum ist Poster-gesetzt)
SPLIT_OVERLAP_SECS = _int("SPLIT_OVERLAP_SECS", 3600)


def servers():
    """Liste der konfigurierten NNTP-Server (Primärer zuerst).

    `key` trennt den Fortschritt je Server: Artikelnummern sind pro Provider verschieden
    und dürfen NIE zwischen Servern gemischt werden.
    """
    out = []
    if NNTP_HOST:
        out.append(dict(host=NNTP_HOST, port=NNTP_PORT, user=NNTP_USER, password=NNTP_PASS,
                        ssl=NNTP_SSL, name="primär", key=f"{NNTP_HOST}:{NNTP_PORT}",
                        connections=SCAN_CONNECTIONS, primary=True))
    if NNTP2_HOST:
        out.append(dict(host=NNTP2_HOST, port=NNTP2_PORT, user=NNTP2_USER, password=NNTP2_PASS,
                        ssl=NNTP2_SSL, name="sekundär", key=f"{NNTP2_HOST}:{NNTP2_PORT}",
                        connections=NNTP2_CONNECTIONS, primary=False))
    return out


def primary():
    s = servers()
    return s[0] if s else None


# Aggregator-Proxy (indexer.proxy): Upstreams "name|https://basis-url|apikey", getrennt durch ";"
PROXY_UPSTREAMS = os.environ.get("PROXY_UPSTREAMS", "")
PROXY_API_KEY = os.environ.get("PROXY_API_KEY", "").strip()  # leer = API_KEY des Indexers
PROXY_TIMEOUT = _int("PROXY_TIMEOUT", 12)                       # Sekunden je Upstream
PROXY_MAX_PER_TITLE = _int("PROXY_MAX_PER_TITLE", 2)            # Cap je Titel + Auflösung
PROXY_KEEP_UNKNOWN = _bool("PROXY_KEEP_UNKNOWN", False)         # Releases ohne Sprachangabe behalten
PROXY_SELF = _bool("PROXY_SELF", True)                          # eigene DB als Quelle einbinden
PROXY_PREFER_SELF = _bool("PROXY_PREFER_SELF", True)            # bei gleichem Namen: eigenes Release vorziehen …
PROXY_SELF_MIN_COMPLETE = _int("PROXY_SELF_MIN_COMPLETE_PCT", 100) / 100  # … wenn mindestens so vollständig
PROXY_PUBLIC_URL = os.environ.get("PROXY_PUBLIC_URL", "").rstrip("/")

# Verfügbarkeitsprüfung im Nacht-Lauf: STAT auf Stichproben-Segmente, alle Server (Message-IDs)
AVAIL_SAMPLES = _int("AVAIL_SAMPLES", 5)              # Stichproben je Release (über die Dateien verteilt)
AVAIL_HIDE_MISSING = _int("AVAIL_HIDE_MISSING", 2)    # ab so vielen fehlenden Stichproben ausblenden
AVAIL_RECHECK_DAYS = _int("AVAIL_RECHECK_DAYS", 3)    # erneut prüfen nach X Tagen
AVAIL_MAX_SECONDS = _int("AVAIL_MAX_SECONDS", 900)    # Zeitbudget je Nacht-Lauf

# TMDB (ID-Suche: imdbid/tvdbid/tmdbid -> deutscher + Originaltitel). v3-Key oder v4-Token.
TMDB_ALT_COUNTRIES = tuple(c.strip().upper() for c in os.environ.get("TMDB_ALT_COUNTRIES", "DE,AT,CH,US,GB").split(",") if c.strip())
TMDB_MAX_TITLES = _int("TMDB_MAX_TITLES", 8)          # deutsch + original + alternative zusammen
TMDB_API_KEY = os.environ.get("TMDB_API_KEY", "").strip()
TMDB_LANGUAGE = os.environ.get("TMDB_LANGUAGE", "de-DE")
TMDB_CACHE_DAYS = _int("TMDB_CACHE_DAYS", 30)

DB_PATH = os.environ.get("DB_PATH", "/data/indexer.db")
GROUPS_FILE = os.environ.get("GROUPS_FILE", "groups.txt")
GROUPS = os.environ.get("GROUPS", "")  # optional: kommagetrennt, überschreibt GROUPS_FILE

XOVER_BLOCK = _int("XOVER_BLOCK", 10000)
BACKFILL_ARTICLES = _int("BACKFILL_ARTICLES", 500000)  # Erstscan: so viele Artikel rückwärts pro Gruppe
BACKFILL_PER_NIGHT = _int("BACKFILL_PER_NIGHT", 0)  # Dynamic-Modus: pro Nacht N Artikel tiefer (0 = aus)

# Deobfuskation (PAR2/NFO): obfuskierte Posts als unbenannte Pseudos indizieren
# Default nur tv.german: laut PAR2-Probe (Dez. 2026) greift die Deobfuskation nur dort (~9 %);
# hdtv.german erzeugte im Backfill ~24.000 Pseudos = 81 % aller Segmente ohne einen Treffer.
# Leer (auch "${OBFUSKATE_GROUPS:-}" aus dem Stack) = Default; "none" = keine Pseudos.
_obf = os.environ.get("OBFUSKATE_GROUPS", "").strip() or "alt.binaries.tv.german"
OBFUSKATE_GROUPS = () if _obf.lower() == "none" else tuple(
    ("alt.binaries." + g.strip()[4:]) if g.strip().startswith("a.b.") else g.strip()
    for g in _obf.split(",") if g.strip())
OBFUSKATE_TTL_DAYS = _int("OBFUSKATE_TTL_DAYS", 3)  # unbenannte Pseudos nach X Tagen löschen
MAX_ARTICLES_PER_RUN = _int("MAX_ARTICLES_PER_RUN", 0)  # 0 = unbegrenzt

PRUNE_MIN_AGE_HOURS = _int("PRUNE_MIN_AGE_HOURS", 24)
PRUNE_COMMAND = os.environ.get("PRUNE_COMMAND", "HEAD").upper()  # HEAD oder STAT

API_HOST = os.environ.get("API_HOST", "0.0.0.0")
LISTEN_PORT = _int("LISTEN_PORT", 8080)
API_KEY = os.environ.get("API_KEY", "")
PUBLIC_URL = os.environ.get("PUBLIC_URL", "").rstrip("/")
MAX_RESULTS = 100
MIN_COMPLETE = _int("MIN_COMPLETE_PCT", 90) / 100  # nur Releases ab x % Vollständigkeit ausliefern
MIN_SIZE_MB = _int("MIN_SIZE_MB", 50)

NIGHTLY_AT = os.environ.get("NIGHTLY_AT", "03:00")
# Läuft beim Nacht-Lauf ein Backfill: neue Releases werden trotzdem gescannt; der Rest
# (Deobfuskation, Tiefe, Prune, Verfügbarkeit) wartet bis zu so viele Stunden auf dessen Ende.
NIGHTLY_WAIT_HOURS = float(os.environ.get("NIGHTLY_WAIT_HOURS", "12"))
TZ = os.environ.get("TZ", "Europe/Berlin")
RUN_ON_START = _bool("RUN_ON_START", False)


def expand_group(name):
    """a.b.xyz -> alt.binaries.xyz"""
    name = name.strip()
    return "alt.binaries." + name[4:] if name.startswith("a.b.") else name


def groups():
    if GROUPS.strip():
        raw = GROUPS.replace("\n", ",").split(",")
    else:
        with open(GROUPS_FILE, encoding="utf-8") as f:
            raw = [line.split("#", 1)[0] for line in f]
    out = []
    for g in raw:
        g = expand_group(g)
        if g and g not in out:
            out.append(g)
    return out


def setup_logging():
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
    )
