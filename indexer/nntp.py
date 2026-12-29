"""Minimaler NNTP-Client (RFC 3977/4643) über ssl + socket."""
import logging
import socket
import ssl
import zlib

log = logging.getLogger("nntp")


class NNTPError(Exception):
    def __init__(self, code, line):
        super().__init__(line)
        self.code = code
        self.line = line


class NNTP:
    def __init__(self, host, port, user="", password="", use_ssl=True, verify=True, timeout=60):
        sock = socket.create_connection((host, port), timeout=timeout)
        if use_ssl:
            ctx = ssl.create_default_context()
            if not verify:
                ctx.check_hostname = False
                ctx.verify_mode = ssl.CERT_NONE
            sock = ctx.wrap_socket(sock, server_hostname=host)
        self.sock = sock
        self.f = sock.makefile("rb", buffering=1 << 20)
        code, line = self._resp()
        if code not in (200, 201):
            raise NNTPError(code, line)
        log.info("Verbunden mit %s:%d (%s)", host, port, line)
        if user:
            self._auth(user, password)
        self._over_cmd = "XOVER"
        self.gzip = False

    # --- Low level -----------------------------------------------------
    def _send(self, cmd):
        self.sock.sendall(cmd.encode("utf-8") + b"\r\n")

    def _readline(self):
        line = self.f.readline()
        if not line:
            raise ConnectionError("NNTP-Verbindung geschlossen")
        return line.rstrip(b"\r\n")

    def _resp(self):
        line = self._readline().decode("utf-8", "replace")
        try:
            return int(line[:3]), line
        except ValueError:
            raise NNTPError(0, line) from None

    def _multiline(self, resp_line=""):
        if "[COMPRESS=GZIP]" in resp_line:
            yield from self._multiline_gzip()
            return
        while True:
            line = self._readline()
            if line == b".":
                return
            if line.startswith(b".."):
                line = line[1:]
            yield line

    def _multiline_gzip(self):
        """XFEATURE COMPRESS GZIP TERMINATOR: ganzer Body inkl. '.\\r\\n' ist zlib-komprimiert."""
        d = zlib.decompressobj(zlib.MAX_WBITS | 32)
        data = bytearray()
        while not d.eof:
            chunk = self.f.read1(1 << 16)
            if not chunk:
                raise ConnectionError("NNTP-Verbindung geschlossen (gzip)")
            data += d.decompress(chunk)
        if d.unused_data.strip():
            log.warning("gzip: %d unerwartete Bytes nach Stream", len(d.unused_data))
        lines = bytes(data).split(b"\r\n")
        for line in lines:
            if line == b".":
                return
            if line.startswith(b".."):
                line = line[1:]
            yield line

    def enable_gzip(self):
        self._send("XFEATURE COMPRESS GZIP TERMINATOR")
        code, line = self._resp()
        self.gzip = code == 290
        log.debug("XFEATURE COMPRESS GZIP: %s", line)
        return self.gzip

    def _cmd(self, cmd, *ok):
        self._send(cmd)
        code, line = self._resp()
        if code not in ok:
            raise NNTPError(code, line)
        return code, line

    # --- Befehle -------------------------------------------------------
    def _auth(self, user, password):
        code, line = self._cmd(f"AUTHINFO USER {user}", 281, 381)
        if code == 381:
            code, line = self._cmd(f"AUTHINFO PASS {password}", 281)
        log.info("AUTH %d OK", code)

    def group(self, name):
        """-> (count, first, last)"""
        _, line = self._cmd(f"GROUP {name}", 211)
        parts = line.split()
        return int(parts[1]), int(parts[2]), int(parts[3])

    def xover(self, start, end):
        """Liefert Liste von (num, subject, from, date, msgid, bytes)."""
        self._send(f"{self._over_cmd} {start}-{end}")
        code, line = self._resp()
        if code in (500, 501) and self._over_cmd == "XOVER":
            self._over_cmd = "OVER"
            return self.xover(start, end)
        if code in (420, 423):  # keine Artikel im Bereich
            return []
        if code != 224:
            raise NNTPError(code, line)
        out = []
        for raw in self._multiline(line):
            try:
                text = raw.decode("utf-8")
            except UnicodeDecodeError:
                text = raw.decode("latin-1")
            f = text.split("\t")
            if len(f) < 7:
                continue
            try:
                num = int(f[0])
                size = int(f[6]) if f[6].strip().isdigit() else 0
            except ValueError:
                continue
            out.append((num, f[1], f[2], f[3], f[4].strip(), size))
        return out

    def check(self, msgid, command="HEAD"):
        """HEAD/STAT auf <msgid>. Gibt den Statuscode zurück (221/223 = da, 430 = weg)."""
        self._send(f"{command} <{msgid.strip('<>')}>")
        code, line = self._resp()
        if code == 221:  # HEAD liefert Header-Block -> konsumieren
            for _ in self._multiline(line):
                pass
        return code

    def quit(self):
        try:
            self._send("QUIT")
            self._resp()
        except Exception:
            pass
        try:
            self.sock.close()
        except Exception:
            pass


def connect_from_config(gzip=False):
    """Verbindung zum PRIMÄREN Server (wie bisher)."""
    return connect_server(
        dict(host=config.NNTP_HOST, port=config.NNTP_PORT, user=config.NNTP_USER,
             password=config.NNTP_PASS, ssl=config.NNTP_SSL),
        gzip=gzip,
    )


def connect_server(srv, gzip=False):
    """Verbindung zu einem konkreten Server-Dict aus config.servers()."""
    from . import config

    if not srv.get("host"):
        raise SystemExit("NNTP_HOST ist nicht gesetzt")
    n = NNTP(
        srv["host"],
        srv.get("port", 563),
        srv.get("user", ""),
        srv.get("password", ""),
        use_ssl=srv.get("ssl", True),
        verify=config.NNTP_VERIFY,
        timeout=config.NNTP_TIMEOUT,
    )
    if gzip and config.NNTP_GZIP:
        n.enable_gzip()
    return n
