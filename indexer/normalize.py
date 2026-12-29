"""Subject -> sauberer Release-Titel, Deutsch-Filter, Junk-Filter, Kategorie."""
import re

# Segment-Marker am Ende: "... yEnc (1/47)" oder "[1/47]"
SEGMENT_RE = re.compile(r"[\(\[]\s*(\d{1,6})\s*/\s*(\d{1,6})\s*[\)\]]\s*$")
# Nackte Größen am Ende: "734003200", "1.2 GB", "700 MB", "12345 bytes"
TRAIL_SIZE_RE = re.compile(r"\s+\d+(?:[.,]\d+)?\s*(?:[KMGT]i?B|bytes?)\s*$", re.I)
TRAIL_NUM_RE = re.compile(r"(?<=[\)\]\"])\s*\d+\s*$|(?<=yEnc)\s+\d+\s*$", re.I)
YENC_RE = re.compile(r"\byEnc\b", re.I)
QUOTED_RE = re.compile(r"\"([^\"]+)\"")

# Thunder-News / Sponsor- / Werbe-Prefixe
SPAM_RES = [
    re.compile(r"<{1,2}[^<>]{0,100}>{1,2}"),                              # <<www.thunder-news.org>>  <Sponsored by X>
    re.compile(r">[^<>\s]{0,60}\.(?:org|com|net|to|info|biz|cc)<", re.I),  # >ghost-of-usenet.org<
    re.compile(r"\[?\(?(?:www\.)?thunder-?news(?:\.org)?\)?\]?", re.I),
    re.compile(r"\b(?:presented|sponsored|powered|brought)\s+by\s+\S+", re.I),
    re.compile(r"\[[^\]]*@\s*EFNet[^\]]*\]", re.I),                        # [#a.b.teevee@EFNet]
    re.compile(r"\[\s*(?:FULL|PRiVATE|REPOST|RE-?UP|PART\s*\d+(?:\s*of\s*\d+)?)\s*\]", re.I),
    re.compile(r"\[\s*\d+\s*\]"),                                         # [123456]
]
FILE_COUNTER_RES = [
    re.compile(r"[\[\(]\s*\d+\s*(?:/|of)\s*\d+\s*[\]\)]", re.I),          # [01/50] (01 of 50)
    re.compile(r"\bFile\s+\d+\s+of\s+\d+\b", re.I),
]
BRACKET_RE = re.compile(r"\[\s*([^\[\]]+?)\s*\]")
FILE_TOTAL_RE = re.compile(r"[\[\(]\s*\d+\s*(?:/|of)\s*(\d+)\s*[\]\)]", re.I)
# Werbung/Board-Namen, die nie ein Release-Titel sind
SPONSOR_RE = re.compile(r"www\.|https?://|usenet|\.(?:com|org|net|info|online|biz)\b|powered\s+by|sponsored", re.I)
WORD_RE = re.compile(r"[A-Za-zÄÖÜäöüß0-9]{2,}")

EXT_RE = re.compile(
    r"(?:\.vol\d+[+-]\d+)?\.(?:par2|rar|r\d{2,3}|\d{3}|7z|zip|nfo|sfv|nzb|srr|srs|jpe?g|png|txt|"
    r"mkv|mp4|avi|m2ts|ts|iso|mov|wmv|vob|idx|sub|srt)$|\.part\d+$",
    re.I,
)
SAMPLE_RE = re.compile(r"[.\-_ ](?:sample|proof)$", re.I)

GERMAN_RE = re.compile(r"(?<![a-z0-9])(?:german|deutsch|dual|dubbed|multi)(?![a-z0-9])", re.I)
JUNK_RE = re.compile(r"[A-Za-z0-9+/=]{16,}")

SEASON_RE = re.compile(r"(?<![a-z0-9])s(\d{1,2})(?:[ ._-]?e(\d{1,3}))?(?![0-9])", re.I)
STAFFEL_RE = re.compile(r"(?<![a-z0-9])staffel[ ._-]?(\d{1,2})(?![0-9])", re.I)
SXE_RE = re.compile(r"(?<![a-z0-9])s(\d{1,2})[ ._-]?e(\d{1,3})(?![0-9])", re.I)
# Fortsetzung nach S01E01: E02 / -E03 / -03 (nicht -720p)
SXE_MORE_RE = re.compile(r"(?:[ ._]?-[ ._]?|[ ._]?)e(\d{1,3})(?![0-9])|-(\d{1,3})(?![0-9p])", re.I)
# Folge ohne Staffel: Doku-Reihen "Titel.E03…", "Folge 12", "Episode 4"
E_ONLY_RE = re.compile(r"(?<![a-z0-9])(?:e|ep|folge|episode)[ ._-]?(\d{2,3})(?![a-z0-9])", re.I)
E_WORD_RE = re.compile(r"(?<![a-z0-9])(?:folge|episode)[ ._-]?(\d{1})(?![a-z0-9])", re.I)
UHD_RE = re.compile(r"(?<![a-z0-9])(?:2160p|4k|uhd)(?![a-z0-9])", re.I)
HD_RE = re.compile(r"(?<![a-z0-9])(?:1080[pi]|720p)(?![a-z0-9])", re.I)
SD_RE = re.compile(r"(?<![a-z0-9])(?:xvid|divx|dvdrip|480p|576p|sd)(?![a-z0-9])", re.I)

UMLAUTS = str.maketrans({"ä": "ae", "ö": "oe", "ü": "ue", "ß": "ss"})
NON_ALNUM = re.compile(r"[^a-z0-9]+")


def compact(s):
    """Kleinbuchstaben, Umlaute aufgelöst, alles außer a-z0-9 entfernt."""
    return NON_ALNUM.sub("", s.lower().translate(UMLAUTS))


def title_words(title):
    """Titel als '|wort1|wort2|...' (je Wort kompaktiert) – Basis für Wortgrenzen-Suche.

    'Der.Film.2023.German' -> '|der|film|2023|german|'. Ein Query-Token matcht dann
    per 'LIKE %|token%' nur am Wortanfang ("ray" findet NICHT "bluray").
    """
    return "|" + "|".join(compact(w) for w in re.split(r"[^\w]+", title) if w) + "|"


def _strip_ext(name):
    prev = None
    while prev != name:
        prev = name
        name = EXT_RE.sub("", name)
    return SAMPLE_RE.sub("", name)


def _clean(s):
    s = re.sub(r"\s+", " ", s)
    return s.strip(" -_:|.,;[](){}\"'")


def is_junk(title):
    """Base64-/Hash-Müll ohne jegliche Trenner."""
    if len(title) < 3:
        return True
    return bool(JUNK_RE.fullmatch(title))


def parse_subject(subject):
    """
    Zerlegt ein Usenet-Subject.
    Rückgabe: dict(title, filename, file_key, part, total) – title kann '' sein.
    """
    s = subject.strip()
    # 1. Größen am Ende
    s = TRAIL_SIZE_RE.sub("", s)
    s = TRAIL_NUM_RE.sub("", s)
    # 2. Segment-Marker
    part, total = 1, 1
    m = SEGMENT_RE.search(s)
    if m:
        part, total = int(m.group(1)), int(m.group(2))
        s = s[: m.start()].rstrip()
    file_key = s
    # 3. yEnc raus
    s = YENC_RE.sub("", s).strip()
    # 4. Dateiname in Anführungszeichen
    filename = ""
    quoted = QUOTED_RE.findall(s)
    if quoted:
        filename = quoted[-1].strip()
        prefix = s[: s.rfind('"' + quoted[-1])]
    else:
        prefix = s
    # 5. Spam/Prefixe/Zähler entfernen (Dateizähler [14/23] merken -> erwartete Dateien)
    fc = FILE_TOTAL_RE.search(prefix)
    file_total = int(fc.group(1)) if fc else 0
    for rx in SPAM_RES:
        prefix = rx.sub(" ", prefix)
    for rx in FILE_COUNTER_RES:
        prefix = rx.sub(" ", prefix)
    # 6. Kandidaten: [ Release.Name ] > lesbarer Dateiname > Rest-Prefix
    candidates = [b for b in BRACKET_RE.findall(prefix)
                  if "." in b and len(b) >= 8 and "@" not in b and not SPONSOR_RE.search(b)]
    rest = _clean(BRACKET_RE.sub(" ", prefix))
    # Ohne Quote: das ganze Subject ist evtl. ein Dateiname
    if not filename and rest and " " not in rest and EXT_RE.search(rest):
        filename, rest = rest, ""
    stem = _clean(_strip_ext(filename)) if filename else ""
    if candidates:
        title = max(candidates, key=len)
    elif "." in stem and release_like(stem):
        title = stem  # Dateiname ist am verlässlichsten (Prefixe sind oft Werbung)
    elif release_like(rest):
        title = rest
    else:
        title = stem if release_like(stem) else ""
    title = _clean(_strip_ext(_clean(title)))
    return {"title": title, "filename": filename, "file_key": file_key, "part": part, "total": total,
            "file_total": file_total}


def release_like(s):
    """Lesbarer Name mit >= 2 Wörtern, kein Hash, keine Werbung."""
    return bool(s) and len(s) >= 4 and not is_junk(s) and len(WORD_RE.findall(s)) >= 2 and not SPONSOR_RE.search(s)


def is_german(*texts):
    """Release (Titel oder Dateiname) trägt einen deutschen Sprach-Tag.

    Bewusst im GANZEN Namen gesucht, nicht erst nach Titel+Jahr: ältere Szene-Releases setzen
    die Sprache VOR das Jahr ("Cry.Wolf.German.2005.720p…") – gemessen 3,4 % des Bestands.
    Dafür rutscht ein Titel wie "The.Good.German.2006" durch (strukturell nicht unterscheidbar)."""
    return any(GERMAN_RE.search(t) for t in texts if t)


AUDIO_DE_RE = re.compile(r"(?<![a-z0-9])(?:german|deutsch|dubbed)(?![a-z0-9])", re.I)
# "German.Subbed", "german sub", "GER.SUBS", "Untertitel": deutsche Untertitel, NICHT deutsches Audio
SUBS_DE_RE = re.compile(r"(?<![a-z0-9])(?:german|deutsch|ger)[ ._-]?(?:sub(?:bed|s)?|untertitel)(?![a-z0-9])", re.I)
SUBBED_RE = re.compile(r"(?<![a-z0-9])(?:subbed|subs)(?![a-z0-9])", re.I)  # nicht "Sub" (Sub.Zero)
# eigener DL-Tag (Dual Language) – "WEB-DL"/"WEB.DL" ist eine Quelle, kein Sprach-Tag
DL_RE = re.compile(r"(?<![a-z0-9])(?<!web[ ._-])(?:dl|dual)(?![a-z0-9])", re.I)


def languages(title):
    """-> (audio, untertitel) als Listen von Sprachnamen für newznab:attr language/subs.
    Nur Belegtes: "German.Subbed" = Untertitel; DL = Deutsch + eine zweite Sprache, die wir
    nicht kennen (darum NICHT als Englisch ausgegeben); ohne Tag = unbekannt (leer)."""
    audio, subs = [], []
    subbed = SUBS_DE_RE.search(title) or (AUDIO_DE_RE.search(title) and SUBBED_RE.search(title))
    if subbed:
        subs.append("German")
        # "German.DL.Subbed": DL bzw. Dubbed belegen trotzdem deutsches Audio
        if DL_RE.search(title) or re.search(r"(?<![a-z0-9])dubbed(?![a-z0-9])", title, re.I):
            audio.append("German")
    elif AUDIO_DE_RE.search(title):
        audio.append("German")
    return audio, subs


_UML_PLAIN = str.maketrans({"ä": "a", "ö": "o", "ü": "u", "Ä": "A", "Ö": "O", "Ü": "U"})
_AND_RE = re.compile(r"\s*&\s*|(?<![a-z0-9])(?:und|and)(?![a-z0-9])", re.I)


def title_variants(t):
    """Suchvarianten eines Titels: "König der Löwen" findet auch "Konig.der.Lowen"
    (ä->ae macht compact() ohnehin); "Tom & Jerry" auch "Tom.und.Jerry"/"Tom.and.Jerry".
    Nie ae->ä zurückwandeln (sonst "Blue"->"Blü", "Michael"->"Michäl")."""
    out = [t]
    if re.search(r"[äöüÄÖÜ]", t):
        out.append(t.translate(_UML_PLAIN))
    for v in list(out):
        if _AND_RE.search(v):
            for w in (" und ", " and ", " "):
                out.append(_AND_RE.sub(w, v))
    seen, res = set(), []
    for v in out:
        k = re.sub(r"\s+", " ", v).strip().lower()
        if k and k not in seen:
            seen.add(k)
            res.append(re.sub(r"\s+", " ", v).strip())
    return res


def episode_info(title):
    """-> (staffel, folge, letzte_folge). Erkennt S01E02, Mehrfachfolgen (S01E01E02, S01E01-E03,
    S01E01-03), reine Staffeln (S01, Staffel 1) und Folgen ohne Staffel (E03, Folge 12)."""
    m = SXE_RE.search(title)
    if m:
        season, ep = int(m.group(1)), int(m.group(2))
        end, pos = ep, m.end()
        while True:
            more = SXE_MORE_RE.match(title, pos)
            if not more:
                break
            nxt = int(more.group(1) or more.group(2))
            if not (end < nxt <= end + 30):
                break
            end, pos = nxt, more.end()
        return season, ep, end
    m = SEASON_RE.search(title)
    if m:
        return int(m.group(1)), None, None
    m = STAFFEL_RE.search(title)
    if m:
        return int(m.group(1)), None, None
    m = E_ONLY_RE.search(title) or E_WORD_RE.search(title)
    if m:
        ep = int(m.group(1))
        return None, ep, ep
    return None, None, None


def season_episode(title):
    season, ep, _end = episode_info(title)
    return season, ep


def category(title, season=None, episode=None):
    base = 5000 if (season is not None or episode is not None) else 2000
    if UHD_RE.search(title):
        return base + 45
    if HD_RE.search(title):
        return base + 40
    if SD_RE.search(title):
        return base + 30
    return base


CATEGORY_NAMES = {
    2000: "Movies", 2030: "Movies > SD", 2040: "Movies > HD", 2045: "Movies > UHD",
    5000: "TV", 5030: "TV > SD", 5040: "TV > HD", 5045: "TV > UHD",
}
