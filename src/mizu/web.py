"""Allowlisted HTTPS retrieval with DNS pinning, byte bounds and provenance.

Search defaults to a small feed index. An operator-owned JSON stdin/stdout
program can supply a general search service without coupling the core to it.
"""
from __future__ import annotations

import http.client
import ipaddress
import json
import re
import socket
import ssl
import stat
import time
import urllib.parse
import xml.etree.ElementTree as ET
from collections.abc import Callable
from html.parser import HTMLParser
from pathlib import Path

from . import __version__
from .errors import ConfigError, Denied, LimitExceeded
from .fs import DIGEST, atomic_write, canonical, digest, loads_finite, now, read_json, safe_read, write_json
from .process import (
    ADAPTER_DIAGNOSTIC_BYTES_DEFAULT, Result, adapter_failure_diagnostic, run,
)

#: Retained search candidates across adapter and feeds. Matches the tool
#: page limit so explicit paging can walk everything the sources returned.
#: Byte protection stays with per-field bounds and the adapter stdout cap
#: (`[web] max_bytes`); this count never enlarges a prompt by itself
#: because `_op_search` pages through it.
SEARCH_RESULT_LIMIT = 1000
#: Policy-bounded protocol observation: at most 16 caller headers per probe.
PROBE_MAX_HEADERS = 16
#: Fixed header bounds (mechanism, not knobs): names 128, values 4096.
PROBE_HEADER_NAME_MAX = 128
PROBE_HEADER_VALUE_MAX = 4096
#: Response header bounds: at most 64 headers, names 256, values 8192.
PROBE_RESPONSE_HEADERS_MAX = 64
PROBE_RESPONSE_NAME_MAX = 256
PROBE_RESPONSE_VALUE_MAX = 8192
#: Media metadata bound shared by fetch and probe (characters).
RESPONSE_MEDIA_MAX = 256
#: Media types with a built-in text representation; others need a decoder.
BUILTIN_TEXT_MEDIA = frozenset({"application/xml", "application/json",
                                "application/atom+xml", "application/rss+xml"})
#: Cache receipt schema bound into static-cache policy fingerprints.
FETCH_CACHE_SCHEMA_VERSION = 3
#: Representation of the decoded text persisted beside a raw fetch body.
DECODED_REPRESENTATION = "decoded-fetch-text"
#: Worst-case UTF-8 expansion of replacement decoding: an invalid input byte
#: becomes U+FFFD, which re-encodes to three bytes. Decoder stdout is bounded
#: by ``max_bytes`` raw bytes, so its persisted text needs at most this
#: multiple of that bound; CRLF folding can only shrink it.
DECODED_REPLACEMENT_EXPANSION = 3
#: Exact retained run locators for cross-run fetch/probe replay, never prefixes.
RUN_ID = re.compile(r"[0-9a-f]{32}\Z")
SOURCE_SCOPE_MARKER = {"version": 1, "portable_run_sources": True}
#: Credential/framing headers never sent from role input (fixed mechanism).
PROBE_REFUSED_HEADERS = frozenset({
    "authorization", "proxy-authorization", "cookie", "cookie2",
    "host", "content-length", "transfer-encoding", "connection",
    "proxy-connection", "upgrade",
})


class Text(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self.skip = 0

    def handle_starttag(self, tag, attrs):
        if tag in ("script", "style", "noscript"):
            self.skip += 1
        elif tag in ("p", "div", "br", "li", "h1", "h2", "h3", "article"):
            self.parts.append("\n")

    def handle_endtag(self, tag):
        if tag in ("script", "style", "noscript") and self.skip:
            self.skip -= 1

    def handle_data(self, data):
        if not self.skip:
            self.parts.append(data)


Decoder = Callable[[list[str], bytes, dict], Result]


def decode_fetch(raw: bytes, media: str, settings: dict | None = None, *, decoder: Decoder | None = None) -> str:
    """Decode raw bytes once, under the web timeout and output bounds.

    A declared decoder receives the exact raw bytes on stdin and its stdout
    becomes the text. Without a declaration, UTF-8 replacement and HTML
    normalization stay unchanged. Fresh decoder fetches persist this text so
    replay verifies the artifact instead of running the decoder again.
    """
    command = ((settings or {}).get("decoders") or {}).get(media)
    if command:
        label = media[:RESPONSE_MEDIA_MAX]
        unavailable = f"Decoder isolation unavailable for {label} (requires pinned sandbox.image and network=none)"
        if decoder is None:
            raise Denied(unavailable)
        try:
            result = decoder(command, raw, settings)
        except (ConfigError, Denied, OSError, ValueError) as exc:
            raise Denied(unavailable) from exc
        # OCI uses exit 125 for runtime/setup failures.
        if result.exit_code == 125 or result.reason == "process_error":
            raise Denied(unavailable)
        if result.reason == "exited" and type(result.exit_code) is int and result.exit_code != 0:
            diagnostic = adapter_failure_diagnostic(
                result, source=f"web decoder for {label}",
                maximum_bytes=settings.get("diagnostic_bytes", ADAPTER_DIAGNOSTIC_BYTES_DEFAULT))
            raise Denied(f"Decoder for {label} refused{diagnostic}")
        if result.exit_code != 0 or result.reason != "exited":
            raise Denied(f"Decoder for {label} failed ({result.reason})")
        return result.stdout
    text = raw.decode("utf-8", "replace")
    if media == "text/html":
        parser = Text()
        parser.feed(text)
        parser.close()
        text = "".join(parser.parts)
    return text


def _read_body(response: http.client.HTTPResponse, limit: int, *, method: str,
               label: str) -> bytes:
    """Bound allocation and require complete framing before retaining a body."""
    try:
        raw = response.read(limit + 1)
    except (http.client.IncompleteRead, EOFError, ssl.SSLEOFError) as exc:
        raise Denied(f"{label} response body is incomplete") from exc
    if len(raw) > limit:
        raise Denied(f"{label} response exceeds byte limit")
    # The parser accounts for framing (including chunked precedence over
    # Content-Length). None means no expected length, not an incomplete body.
    bodyless = method == "HEAD" or 100 <= response.status < 200 or response.status in (204, 304)
    remaining = getattr(response, "length", None)
    if not bodyless and type(remaining) is int and remaining > 0:
        raise Denied(f"{label} response body is incomplete")
    return raw


def match_host(host: str, entries: list[str]) -> str | None:
    """Match one normalized host against exact, domain-suffix, and open entries.

    Entries are operator configuration: a plain entry (``example.com``)
    matches exactly; a leading-dot entry (``.example.com``) matches the
    base domain and its subdomains on a label boundary (``example.com``,
    ``www.example.com``) but never ``notexample.com`` or
    ``example.com.evil.test``; a single ``"*"`` entry allows any public
    HTTPS host (other protections — HTTPS-only, port 443, public-DNS
    refusal unless ``intranet``, redirect re-check, bounds, receipts —
    still apply, so open reach stays inside the same safe transport).
    Returns ``"exact"``/``"suffix"``/``"open"`` or ``None``. Malformed
    entries never match (fail closed); empty lists stay closed. This is
    the one shared destination check used by both ``fetch`` (``hosts``)
    and ``probe`` (``probe_hosts``); which list applies stays
    per-capability policy, and ``probe`` keeps its own method/header/body
    rules.
    """
    if not isinstance(host, str) or not host:
        return None
    host = host.lower().rstrip(".")
    if not host:
        return None
    exact: set[str] = set()
    suffixes: list[str] = []
    open_entry = False
    for entry in entries:
        if not isinstance(entry, str) or not entry:
            continue
        if entry == "*":
            open_entry = True
            continue
        normalized = entry.lower().rstrip(".")
        if normalized.startswith("."):
            base = normalized[1:]
            if (not base or base.startswith(".") or ".." in base
                    or any(c in base for c in (" ", "/", ":", "@", "?", "#"))):
                continue
            suffixes.append(base)
        else:
            exact.add(normalized)
    if host in exact:
        return "exact"
    for base in suffixes:
        if host == base or host.endswith("." + base):
            return "suffix"
    if open_entry:
        return "open"
    return None


def _parse_url(url: str) -> tuple[str, str]:
    if not isinstance(url, str) or len(url) > 4096 or any(ord(c) < 33 for c in url):
        raise Denied("Invalid URL")
    parsed = urllib.parse.urlsplit(url)
    try:
        port = parsed.port
    except ValueError as exc:
        raise Denied("Invalid port") from exc
    host = (parsed.hostname or "").lower().rstrip(".")
    if parsed.scheme != "https" or port not in (None, 443) or parsed.username or parsed.password:
        raise Denied("Only HTTPS without credentials, on port 443, is allowed")
    if not host:
        raise Denied("URL has no host")
    # Fragments are client-side only: strip them instead of refusing, so feed
    # links like /doc#section-3 stay fetchable. They never reach the wire.
    path = urllib.parse.urlunsplit(("", "", parsed.path or "/", parsed.query, ""))
    return host, path


def validate_url(url: str, hosts: list[str]) -> tuple[str, str]:
    host, path = _parse_url(url)
    if match_host(host, hosts) is None:
        raise Denied(f"Host is not allowlisted: {host}")
    return host, path


def decider_allows(settings: dict, *, url: str, host: str, role: str,
                   capability: str, hop: int, method: str = "") -> bool:
    """Ask the configured destination decider; fail closed on any fault.

    Schema: stdin ``{"url", "host", "role", "capability", "hop", "method"}``;
    stdout must be a JSON object with ``"allow"`` boolean. Bounds: deadline
    ``timeout_seconds``, payload ``max_bytes``. Trust: operator-owned argv,
    never model input. Failure: anything but explicit ``true`` denies; a
    normally exited nonzero command includes the configured bounded stderr
    tail, while a valid denial remains a plain fail-closed refusal.
    """
    command = settings.get("destination_command", [])
    if not command:
        return False
    try:
        payload = canonical({"url": url, "host": host, "role": role,
                             "capability": capability, "hop": hop, "method": method})
        result = run(list(command), timeout=settings["timeout_seconds"],
                     maximum=settings["max_bytes"], input_data=payload)
        if result.reason == "exited" and type(result.exit_code) is int and result.exit_code != 0:
            diagnostic = adapter_failure_diagnostic(
                result, source="web destination", maximum_bytes=settings.get(
                    "diagnostic_bytes", ADAPTER_DIAGNOSTIC_BYTES_DEFAULT))
            raise Denied(f"Destination decider refused: {host}{diagnostic}")
        if result.exit_code != 0 or result.reason != "exited":
            return False
        data = loads_finite(result.stdout)
        return isinstance(data, dict) and data.get("allow") is True
    except (OSError, ValueError):
        return False


def public_addresses(host: str, allow_private: bool = False) -> list[tuple]:
    addresses = socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)
    if not addresses:
        raise Denied("DNS returned no addresses")
    for _, _, _, _, address in addresses:
        ip = ipaddress.ip_address(address[0])
        # Loopback, link-local, multicast, unspecified and known transition
        # prefixes (mapped, 64:ff9b::/96, 64:ff9b:1::/48, 2002::/16) are never
        # dialable: they reach the host itself or nowhere meaningful.
        # Global unicast is always fine; RFC 1918/ULA private addresses need the
        # operator's explicit `intranet` choice. Arbitrary network-specific
        # translation prefixes cannot be recognized from syntax alone.
        if ip.is_multicast or ip.is_loopback or ip.is_link_local or ip.is_unspecified \
                or getattr(ip, "ipv4_mapped", None):
            raise Denied("DNS target is not a dialable address")
        if ip.version == 6 and (ip in ipaddress.ip_network("64:ff9b::/96") or
                               ip in ipaddress.ip_network("64:ff9b:1::/48") or
                               ip in ipaddress.ip_network("2002::/16")):
            raise Denied("Transition addresses are not supported")
        if not ip.is_global and not (allow_private and ip.is_private):
            raise Denied("DNS target is not a public unicast address")
    return addresses


class PinnedHTTPS(http.client.HTTPSConnection):
    def __init__(self, host: str, addresses: list[tuple], timeout: int):
        super().__init__(host, timeout=timeout, context=ssl.create_default_context())
        self.addresses = addresses

    def connect(self):
        last_error: OSError | None = None
        for family, socktype, protocol, _, address in self.addresses:
            raw = socket.socket(family, socktype, protocol)
            raw.settimeout(self.timeout)
            try:
                raw.connect(address)
                self.sock = self._context.wrap_socket(raw, server_hostname=self.host)
                return
            except OSError as exc:
                raw.close()
                last_error = exc
        raise last_error or OSError("No address could be reached")


def _feed_root(source: str):
    if "<!DOCTYPE" in source.upper() or "<!ENTITY" in source.upper():
        raise Denied("XML document type and entity declarations are refused")
    return ET.fromstring(source)


def _run_source_id(receipts: Path) -> str | None:
    receipts = Path(receipts)
    run_dir = receipts.parent
    if (receipts.name == "sources" and run_dir.parent.name in ("runs", "source-receipts")
            and RUN_ID.fullmatch(run_dir.name)):
        return run_dir.name
    return None


def _scope_for(receipts: Path) -> str:
    return digest(str(Path(receipts).resolve()).encode())


def portable_source_scope(root: Path) -> bool:
    """Whether a validated backup restore made run receipt scopes portable."""
    marker = Path(root) / "source-scope.json"
    try:
        marker.lstat()
    except FileNotFoundError:
        return False
    except OSError as exc:
        raise Denied("Cannot inspect restored source scope marker") from exc
    raw = safe_read(Path(root), "source-scope.json", 128)
    try:
        value = loads_finite(raw)
    except (ValueError, TypeError, UnicodeError) as exc:
        raise Denied("Invalid restored source scope marker") from exc
    if value != SOURCE_SCOPE_MARKER:
        raise Denied("Invalid restored source scope marker")
    return True


def _validation_scope_for(receipts: Path, *, portable: bool = False) -> str | None:
    run = _run_source_id(receipts)
    if run is not None:
        if portable:
            # The record ID binds its immutable scope; restore explicitly
            # preserves it while producer validation binds the exact run.
            return None
        root = Path(receipts).parent.parent.parent
        return _scope_for(root / "runs" / run / "sources")
    return _scope_for(receipts)



def _producer_of(record: dict) -> dict:
    producer = record.get("producer")
    if (isinstance(producer, dict) and isinstance(producer.get("role"), str) and producer["role"]
            and isinstance(producer.get("run"), str) and producer["run"]):
        return {"producer_role": producer["role"], "producer_run": producer["run"]}
    return {}


def _require_producer(record: dict, receipts: Path) -> None:
    """Require the single current receipt form: a valid producer stamp.

    Every fetch/probe/search record carries ``producer`` with a non-empty
    role and a run matching the source directory (``runs/<run>/sources``).
    Missing, malformed or mismatched stamps are
    denied for own and cross-run replay alike.
    """
    producer = record.get("producer")
    if (not isinstance(producer, dict)
            or not isinstance(producer.get("role"), str) or not producer["role"]
            or not isinstance(producer.get("run"), str) or not RUN_ID.fullmatch(producer["run"])):
        raise Denied("Receipt has no valid producer stamp")
    if producer["run"] != Path(receipts).parent.name:
        raise Denied("Receipt has no valid producer stamp")


def _with_producer(result: dict, record: dict) -> dict:
    for key, value in _producer_of(record).items():
        result.setdefault(key, value)
    return result


def validate_retained_record(record: dict, receipts: Path, scope: str | None,
                              identity: str, kind: str) -> dict:
    """Validate a bounded record, including portable archived receipt scope."""
    try:
        stored_scope = record.get("scope") if isinstance(record, dict) else None
        scope_matches = (stored_scope == scope if scope is not None else
                         isinstance(stored_scope, str) and DIGEST.fullmatch(stored_scope))
        if (not isinstance(identity, str) or not DIGEST.fullmatch(identity)
                or not isinstance(record, dict) or digest(canonical(record)) != identity
                or record.get("kind") != kind or not scope_matches
                or not isinstance(record.get("result"), dict)):
            raise ValueError("identity, scope or kind mismatch")
    except (ValueError, TypeError, RecursionError) as exc:
        raise Denied("Invalid or corrupt continuation record") from exc
    _require_producer(record, receipts)
    return record


def _source_record_limit(max_bytes: int) -> int:
    """Bound serialized body and metadata envelopes for one source record."""
    return 6 * max_bytes + 4 * 1024 * 1024


def _load_record(receipts: Path, scope: str | None, settings: dict, identity: str, kind: str) -> dict:
    if not isinstance(identity, str) or not DIGEST.fullmatch(identity):
        raise Denied("Invalid continuation ID")
    name = f"search-{identity}.json" if kind == "search" else f"{identity}/receipt.json"
    # Match the existing worker body/metadata envelopes, not unbounded JSON.
    maximum = (2 * 1024 * 1024 + 1024 if kind == "search" else
               _source_record_limit(settings["max_bytes"]))
    try:
        record = json.loads(safe_read(receipts, name, maximum))
    except (OSError, ValueError, TypeError) as exc:
        raise Denied("Invalid or corrupt continuation record") from exc
    return validate_retained_record(record, receipts, scope, identity, kind)


def _read_body_file(receipts: Path, settings: dict, identity: str, record: dict) -> bytes:
    metadata = record.get("body")
    if not isinstance(metadata, dict):
        raise Denied("Fetch receipt has no retained raw body")
    if (record["result"].get("raw_available") is not True
            or metadata.get("representation") != "raw-response-body"):
        raise Denied("Fetch receipt has no retained raw body")
    raw = safe_read(receipts, f"{identity}/payload/body", settings["max_bytes"])
    if (type(metadata.get("byte_length")) is not int
            or len(raw) != metadata["byte_length"] or digest(raw) != metadata.get("sha256")
            or metadata.get("sha256") != record["result"].get("sha256")):
        raise Denied("Retained raw body length or SHA-256 mismatch")
    return raw


def _read_decoded_file(receipts: Path, settings: dict, identity: str, record: dict) -> str:
    metadata = record.get("decoded")
    if metadata is None:
        raise Denied("Retained decoded text missing")
    if (not isinstance(metadata, dict)
            or metadata.get("representation") != DECODED_REPRESENTATION
            or type(metadata.get("byte_length")) is not int):
        raise Denied("Invalid retained decoded text metadata")
    raw = safe_read(receipts, f"{identity}/decoded",
                    DECODED_REPLACEMENT_EXPANSION * settings["max_bytes"])
    if len(raw) != metadata["byte_length"] or digest(raw) != metadata.get("sha256"):
        raise Denied("Retained decoded text length or SHA-256 mismatch")
    try:
        return raw.decode("utf-8", "surrogatepass")
    except UnicodeDecodeError as exc:
        raise Denied("Retained decoded text is not UTF-8") from exc


class Web:
    def __init__(self, settings: dict, cache: Path, receipts: Path, role: str = "", *, decoder: Decoder | None = None,
                 run: str = ""):
        self.settings, self.cache, self.receipts, self.role = settings, cache, receipts, role
        self.decoder = decoder
        self.run = run
        run_id = _run_source_id(receipts)
        self.portable_source_scopes = (
            portable_source_scope(Path(receipts).parent.parent.parent)
            if run_id is not None else False
        )

    def _scope(self) -> str:
        # Bind content-addressed records to this evidence area, not a shared cache.
        return _scope_for(self.receipts)

    def retain(self, kind: str, result: dict, raw: bytes | None = None) -> dict:
        """Publish one immutable, run-scoped result; raw records hold no text.

        A declared decoder's bounded output is a separate verified artifact.
        Every record carries a valid producer stamp (role plus the run
        component of its scope directory); missing or mismatched stamps are
        refused instead of retained.
        """
        if (not isinstance(self.role, str) or not self.role
                or not isinstance(self.run, str) or not RUN_ID.fullmatch(self.run)):
            raise Denied("Receipt has no valid producer stamp")
        if self.run != Path(self.receipts).parent.name:
            raise Denied("Receipt has no valid producer stamp")
        result = {k: v for k, v in result.items()
                  if k not in ("id", "receipt_id", "result_id", "producer_role", "producer_run")}
        stored = dict(result)
        if kind == "fetch":
            result["raw_available"] = stored["raw_available"] = raw is not None
        record = {"kind": kind, "scope": self._scope(), "result": stored,
                  "producer": {"role": self.role, "run": self.run}}
        decoded: bytes | None = None
        if raw is not None:
            if kind != "fetch" or len(raw) > self.settings["max_bytes"]:
                raise Denied("Invalid retained raw body")
            stored.pop("text", None)
            record["body"] = {"representation": "raw-response-body",
                              "byte_length": len(raw), "sha256": digest(raw)}
            if result.get("decoder"):
                # Only a declared decoder produces an artifact; HTML/plain
                # text keeps decoding its retained raw body on replay.
                text = result.get("text")
                if not isinstance(text, str):
                    raise Denied("Invalid retained decoded text")
                decoded = text.encode("utf-8", "surrogatepass")
                decoded_ceiling = DECODED_REPLACEMENT_EXPANSION * self.settings["max_bytes"]
                if len(decoded) > decoded_ceiling:
                    raise Denied("Invalid retained decoded text")
                record["decoded"] = {"representation": DECODED_REPRESENTATION,
                                     "byte_length": len(decoded), "sha256": digest(decoded)}
        identity = digest(canonical(record))
        if kind == "search":
            target = self.receipts / f"search-{identity}.json"
        else:
            target = self.receipts / identity / "receipt.json"
        if raw is not None:
            payload_dir = target.parent / "payload"
            atomic_write(payload_dir / "body", raw, exclusive=True, mode=0o444)
            if decoded is not None:
                # Beside receipt.json, outside the body-only experiment mount.
                atomic_write(target.parent / "decoded", decoded, exclusive=True)
            # The enclosing run directory remains private; expose only this
            # body-only mount root to the non-root experiment user.
            payload_dir.chmod(0o755)
            (payload_dir / "body").chmod(0o444)
        write_json(target, record, exclusive=True)
        if kind == "search":
            return {**_with_producer(result, record), "result_id": identity}
        return {**_with_producer(result, record), "id": identity, "receipt_id": identity}

    def _load(self, identity: str, kind: str) -> dict:
        return _load_record(self.receipts,
                            _validation_scope_for(self.receipts, portable=self.portable_source_scopes),
                            self.settings, identity, kind)

    def _body(self, identity: str, record: dict) -> bytes:
        return _read_body_file(self.receipts, self.settings, identity, record)

    def raw_source(self, identity: str) -> tuple[Path, dict]:
        """Verify exact bytes immediately before an experiment; never retrieve."""
        record = self._load(identity, "fetch")
        self._body(identity, record)
        return self.receipts / identity / "payload", {"receipt_id": identity, **record["body"]}

    def _finish(self, record: dict, receipts: Path, identity: str, kind: str) -> dict:
        result = _with_producer(dict(record["result"]), record)
        if "body" in record:
            raw = _read_body_file(receipts, self.settings, identity, record)
            if result.get("decoder"):
                # Decoder receipts must carry persisted decoded text (the
                # current writer always writes it when a decoder is present).
                # Never re-decode raw bytes with the recorded declaration.
                result["text"] = _read_decoded_file(receipts, self.settings, identity, record)
            else:
                media = result.get("content_type", "")
                # Plain/HTML receipts never ran a decoder: replay with no
                # decoder selectable for this media so a later declaration
                # cannot run. UTF-8/HTML decoding stays unchanged.
                replay_settings = {**self.settings, "decoders": {}}
                result["text"] = decode_fetch(raw, media, replay_settings, decoder=self.decoder)
        if kind == "search":
            return {**result, "result_id": identity}
        return {**result, "id": identity, "receipt_id": identity}

    def replay(self, identity: str, kind: str) -> dict:
        record = self._load(identity, kind)
        return self._finish(record, self.receipts, identity, kind)

    def replay_foreign(self, project_root: Path, run: str, identity: str, kind: str) -> dict:
        """Replay one exact receipt from another run of this project.

        Only an exact ``run``/``identity`` address resolves, rooted at this
        project's run sources or cited-source archive; there is no listing, search or
        traversal. Every record must carry a valid producer stamp matching
        its scope directory; anything else is denied for own and cross-run
        replay alike. Archived source records retain their content-addressed
        scope digest so backups remain replayable at a different project root.
        """
        if kind not in ("fetch", "probe"):
            raise Denied("Only fetch and probe receipts replay across runs")
        if (not isinstance(run, str) or not RUN_ID.fullmatch(run)
                or not isinstance(identity, str) or not DIGEST.fullmatch(identity)):
            raise Denied("Invalid cross-run receipt address")
        root = Path(project_root)
        archived_receipt = root / "source-receipts" / run / "sources" / identity
        cursor = root
        archived = True
        for part in ("source-receipts", run, "sources", identity):
            cursor = cursor / part
            try:
                info = cursor.lstat()
            except FileNotFoundError:
                archived = False
                break
            except OSError as exc:
                raise Denied("Cannot inspect archived receipt") from exc
            if (getattr(info, "st_file_attributes", 0) & 0x400
                    or not stat.S_ISDIR(info.st_mode)):
                raise Denied("Unsafe archived receipt path")
        receipts = archived_receipt.parent if archived else root / "runs" / run / "sources"
        record = _load_record(receipts,
                              _validation_scope_for(receipts, portable=portable_source_scope(root)),
                              self.settings, identity, kind)
        return self._finish(record, receipts, identity, kind)

    def check_url(self, url: str, capability: str, hop: int = 0, method: str = "") -> tuple[str, str]:
        """Gate one destination: static lists or the configured decider.

        Unset ``destination_command`` keeps today's behavior (exact,
        leading-dot, ``"*"`` entries from ``hosts``/``probe_hosts``).
        When set, the decider owns the destination decision authoritatively
        per request (URL, role, capability, redirect hop); static lists are
        then unused for the verdict. Transport protections (HTTPS-only,
        port 443, DNS pinning, bounds, receipts) always stay in mechanism.
        Unset, failing, timing-out or malformed decider output denies.
        """
        host, path = _parse_url(url)
        command = self.settings.get("destination_command", [])
        if command:
            if decider_allows(self.settings, url=url, host=host, role=self.role,
                               capability=capability, hop=hop, method=method):
                return host, path
            raise Denied(f"Destination decider refused: {host}")
        entries = self.settings.get("probe_hosts", []) if capability == "probe" \
            else self.settings["hosts"]
        if match_host(host, entries) is None:
            raise Denied(f"Host is not allowlisted: {host}")
        return host, path

    def fetch(self, url: str) -> dict:
        original = url
        # A decider owns the per-hop destination decision, but receipts store
        # no hop count, so a cache hit cannot replay the redirect-hop question.
        # Bypass the cache while a decider is configured: every fetch then
        # replays each hop live. Static receipts bind to the fetch policy
        # so a change (including intermediate-host revocation) is a miss.
        decider = bool(self.settings.get("destination_command"))
        policy = {"hosts": sorted(self.settings["hosts"]),
                  "intranet": bool(self.settings.get("intranet", False)),
                  "max_bytes": self.settings["max_bytes"],
                  "receipt_schema": FETCH_CACHE_SCHEMA_VERSION}
        decoders = self.settings.get("decoders") or {}
        if decoders:
            # Any declared decoder binds the cache entry to its argv. The
            # empty default keeps the prior fingerprint and cache entries.
            policy["decoders"] = decoders
        policy_digest = None if decider else digest(canonical(policy))
        cache_file = self.cache / f"{digest(url.encode())}.json"
        try:
            cached = None if decider else read_json(
                cache_file, max_bytes=_source_record_limit(self.settings["max_bytes"]))
        except (OSError, ValueError, LimitExceeded):
            cached = None
        epoch = cached.get("retrieved_epoch") if isinstance(cached, dict) else None
        if (type(epoch) in (int, float) and epoch == epoch
                and epoch not in (float("inf"), float("-inf")) and epoch >= 0
                and isinstance(cached.get("url"), str) and isinstance(cached.get("final_url"), str)
                and isinstance(cached.get("id"), str)
                and cached.get("fetch_policy_digest") == policy_digest
                and time.time() - float(epoch) < self.settings["cache_seconds"]):
            # Legacy or prior-schema receipts miss; hits still re-check URLs.
            self.check_url(cached["url"], "fetch")
            self.check_url(cached["final_url"], "fetch")
            return self.retain("fetch", {**cached, "cached": True})
        for hop in range(4):
            host, path = self.check_url(url, "fetch", hop)
            intranet = bool(self.settings.get("intranet", False))
            connection = PinnedHTTPS(host, public_addresses(host, intranet), self.settings["timeout_seconds"])
            try:
                connection.request("GET", path, headers={"User-Agent": "Mizu/" + __version__,
                                   "Accept-Encoding": "identity", "Accept": "text/*,application/xml,application/json"})
                response = connection.getresponse()
                if response.status in (301, 302, 303, 307, 308):
                    location = response.getheader("Location")
                    if not location:
                        raise Denied("Redirect did not include a location")
                    url = urllib.parse.urljoin(url, location)
                    continue
                if response.status != 200:
                    raise Denied(f"HTTP status {response.status}")
                if response.getheader("Content-Encoding", "identity") != "identity":
                    raise Denied("Compressed web responses are not accepted")
                raw = _read_body(response, self.settings["max_bytes"], method="GET", label="Web")
                media = response.getheader("Content-Type", "").split(";")[0]
                decoder = decoders.get(media)
                if media and not (media.startswith("text/") or media in BUILTIN_TEXT_MEDIA) and not decoder:
                    raise Denied(f"Media type {media[:RESPONSE_MEDIA_MAX]} is unsupported: no decoder is declared")
                text = decode_fetch(raw, media, self.settings, decoder=self.decoder)
                receipt = {"id": digest((original + "\n" + digest(raw) + "\n" + str(time.time_ns())).encode()),
                           "url": original, "final_url": url, "retrieved_at": now(),
                           "retrieved_epoch": time.time(), "sha256": digest(raw),
                           "content_type": media[:RESPONSE_MEDIA_MAX], "text": text, "trust": "external-untrusted"}
                if decoder:
                    receipt["decoder"] = decoder
                if not decider:
                    receipt["fetch_policy_digest"] = policy_digest
                result = self.retain("fetch", receipt, raw)
                if not decider:
                    # Commit only after retention succeeds: a denied receipt
                    # must not turn the next identical fetch into a cache hit.
                    write_json(cache_file, receipt)
                return result
            finally:
                connection.close()
        raise Denied("Too many redirects")

    def probe(self, request: dict) -> dict:
        """Observe one HTTPS endpoint under operator policy (no redirects).

        Schema: ``request`` carries ``url`` (``probe_hosts`` exact,
        leading-dot, or ``"*"`` open entries, checked by the shared
        destination check),
        ``method`` (allowlisted ``probe_methods``), ``headers`` (list of
        ``{name, value}``, at most 16), ``body`` (bounded string).
        Bounds: request body and response each at most ``max_bytes``;
        timeout ``timeout_seconds``; DNS pinned like ``fetch``; no
        redirects (3xx returns as observation); never cached.
        Trust: external-untrusted with a content receipt. No credentials
        are injected and credential/framing headers are refused.
        Failure: ``Denied`` on unconfigured probe, bad method/host/header,
        oversize body, timeout, or oversize response. Non-2xx statuses
        return as observation, never as failure.
        """
        import re as _re
        if not isinstance(request, dict):
            raise Denied("Probe request must be an object")
        url = request.get("url", "")
        method = request.get("method", "")
        headers = request.get("headers", [])
        body = request.get("body", "")
        if not isinstance(method, str) or not _re.fullmatch(r"[A-Z]{1,16}", method):
            raise Denied("Probe method must be an uppercase HTTP token")
        allowed = self.settings.get("probe_methods", [])
        if method not in {str(m).upper() for m in allowed}:
            raise Denied(f"Probe method is not allowlisted: {method}")
        if not self.settings.get("probe_hosts") and not self.settings.get("destination_command"):
            raise Denied("Protocol observation is not configured")
        if not isinstance(headers, list) or len(headers) > PROBE_MAX_HEADERS:
            raise Denied("Probe headers must list at most 16 entries")
        seen: list[tuple[str, str]] = []
        names: set[str] = set()
        for entry in headers:
            if not isinstance(entry, dict) or set(entry) != {"name", "value"}:
                raise Denied("Probe header entries must hold name and value only")
            name, value = entry.get("name"), entry.get("value")
            if not isinstance(name, str) or not isinstance(value, str):
                raise Denied("Probe header name and value must be strings")
            if "\x00" in name or "\x00" in value or "\n" in name or "\n" in value or "\r" in name or "\r" in value:
                raise Denied("Probe headers must be single-line strings")
            if not 1 <= len(name) <= PROBE_HEADER_NAME_MAX or len(value) > PROBE_HEADER_VALUE_MAX:
                raise Denied("Probe header name or value exceeds bound")
            if not _re.fullmatch(r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+", name):
                raise Denied("Invalid probe header name")
            lowered = name.lower()
            if lowered in PROBE_REFUSED_HEADERS or lowered.startswith("proxy-") or lowered.startswith("sec-"):
                raise Denied(f"Probe header is not permitted: {name}")
            if lowered in names:
                raise Denied("Duplicate probe header")
            names.add(lowered)
            seen.append((name, value))
        if not isinstance(body, str) or "\x00" in body:
            raise Denied("Probe body must be a string without NUL")
        body_bytes = body.encode("utf-8")
        if len(body_bytes) > self.settings["max_bytes"]:
            raise Denied("Probe body exceeds byte limit")
        host, path = self.check_url(url, "probe", 0, method)
        intranet = bool(self.settings.get("intranet", False))
        connection = PinnedHTTPS(host, public_addresses(host, intranet), self.settings["timeout_seconds"])
        try:
            outgoing = {"User-Agent": "Mizu/" + __version__,
                        "Accept-Encoding": "identity",
                        "Accept": "*/*",
                        "Connection": "close"}
            outgoing = {name: value for name, value in outgoing.items() if name.lower() not in names}
            outgoing.update(seen)
            payload: bytes | None = None
            if body_bytes:
                if "content-type" not in names:
                    outgoing["Content-Type"] = "application/json"
                outgoing["Content-Length"] = str(len(body_bytes))
                payload = body_bytes
            connection.request(method, path, body=payload, headers=outgoing)
            response = connection.getresponse()
            status = response.status
            raw_headers: list[tuple[str, str]] = []
            for name, value in response.getheaders():
                if len(raw_headers) >= PROBE_RESPONSE_HEADERS_MAX:
                    break
                if not isinstance(name, str) or not isinstance(value, str):
                    continue
                name = name.strip()
                value = value.strip().replace("\n", " ").replace("\r", " ")
                if not name or len(name) > PROBE_RESPONSE_NAME_MAX:
                    continue
                raw_headers.append((name, value[:PROBE_RESPONSE_VALUE_MAX]))
            raw = _read_body(response, self.settings["max_bytes"], method=method, label="Probe")
            text = raw.decode("utf-8", "replace")
            media = response.getheader("Content-Type", "").split(";")[0].strip()[:RESPONSE_MEDIA_MAX]
            receipt = {"id": digest((url + "\n" + method + "\n" + digest(raw) + "\n" + str(time.time_ns())).encode()),
                       "url": url, "method": method, "status": status,
                       "headers": [{"name": n, "value": v} for n, v in raw_headers],
                       "media": media, "retrieved_at": now(),
                       "retrieved_epoch": time.time(), "sha256": digest(raw),
                       "text": text, "trust": "external-untrusted"}
            return self.retain("probe", receipt)
        finally:
            connection.close()

    def feed_entries(self, feed: str) -> dict:
        """Observe one configured feed, without a query or cursor mutation.

        Identities are digests of (configured feed, identity kind, value), not
        timestamps or mutable titles. Every item counts toward the existing
        per-feed bound, including entries with missing/ambiguous identities.
        """
        if feed not in self.settings["feeds"]:
            raise Denied("Feed is not configured")
        receipt = self.fetch(feed)
        root = _feed_root(receipt["text"])
        local = lambda node: node.tag.rsplit("}", 1)[-1]
        if (local(root) not in ("rss", "RDF", "feed")
                or (local(root) == "rss" and not any(local(child) == "channel" for child in root))):
            raise Denied("Not an RSS or Atom feed")
        entries, seen, errors = [], set(), set()
        overflow = False
        for item in root.iter():
            if local(item) not in ("item", "entry"):
                continue
            if len(entries) >= self.settings["search_feed_item_limit"]:
                overflow = True
                break
            children = list(item)
            def value(name):
                node = next((child for child in children if local(child) == name), None)
                return "" if node is None else "".join(node.itertext())
            links = []
            for child in children:
                if local(child) != "link" or child.get("rel", "alternate") != "alternate":
                    continue
                link = child.get("href", child.text or "").strip()
                try:
                    _parse_url(link)
                except (Denied, ValueError):
                    continue
                links.append(link)
            kind = "id" if local(item) == "entry" else "guid"
            identifiers = ["".join(child.itertext()).strip() for child in children if local(child) == kind]
            identity = identifiers[0] if len(identifiers) == 1 else ""
            if len(identifiers) > 1:
                errors.add("ambiguous_identity")
            if not identity:
                if len(set(links)) > 1:
                    errors.add("ambiguous_identity")
                kind, identity = "link", links[0] if links else ""
            entry_id = digest(canonical([feed, kind, identity])) if identity else None
            if entry_id is None:
                errors.add("missing_identity")
            elif entry_id in seen:
                errors.add("duplicate_identity")
            seen.add(entry_id)
            title = value("title")
            summary = value("description") or value("summary")
            entries.append({"identity": entry_id, "title": title, "url": links[0] if links else "",
                            "summary": summary,
                            "source_receipt": receipt["id"]})
        return {"entries": entries, "overflow": overflow, "errors": sorted(errors),
                "complete": not overflow and not errors}

    def _search_feeds(self, query: str) -> tuple[list, list, int, int, bool]:
        """Keyword overlap over every configured feed; best-effort per feed.

        Schema: ``(results, errors, feeds_total, feeds_consulted, feed_overflow)``.
        Each result carries ``"source"`` naming the feed it came from. Bounds:
        titles 300, summaries 1500 (each with a ``*_truncated`` flag), and at most the configured
        ``search_feed_item_limit`` items kept per feed. ``feed_overflow`` is True
        when any feed held another eligible ``item``/``entry`` with an
        ``https://`` link beyond that bound
        (non-eligible rows never set it). Trust: external-untrusted. Failure:
        per-feed faults are listed, never raised.
        """
        results, errors = [], []
        feeds = list(self.settings["feeds"])
        item_limit = self.settings["search_feed_item_limit"]
        feed_overflow = False
        for feed in feeds:
            kept = 0
            try:
                receipt = self.fetch(feed)
                root = _feed_root(receipt["text"])
                for item in root.iter():
                    if item.tag.rsplit("}", 1)[-1] not in ("item", "entry"):
                        continue
                    fields = {child.tag.rsplit("}", 1)[-1]: child for child in item}
                    title_node = fields.get("title")
                    link_node = next((child for child in item
                                      if child.tag.rsplit("}", 1)[-1] == "link"
                                      and child.get("rel", "alternate") == "alternate"), None)
                    title = "" if title_node is None else "".join(title_node.itertext())
                    link = "" if link_node is None else link_node.get("href", link_node.text or "")
                    summary_node = fields.get("description")
                    if summary_node is None:
                        summary_node = fields.get("summary")
                    summary = "" if summary_node is None else "".join(summary_node.itertext())
                    if not link.startswith("https://"):
                        continue
                    if kept >= item_limit:
                        feed_overflow = True
                        break
                    # Fixed discovery shaping: keyword overlap only. Operator
                    # ranking lives in `search_command` when configured.
                    score = sum(word.lower() in (title + " " + summary).lower() for word in query.split())
                    results.append({"title": title[:300], "title_truncated": len(title) > 300,
                                    "url": link, "summary": summary[:1500],
                                    "summary_truncated": len(summary) > 1500,
                                    "source": feed, "source_receipt": receipt["id"], "score": score})
                    kept += 1
            except (Denied, OSError, ET.ParseError, http.client.HTTPException) as exc:
                errors.append({"feed": feed, "error": str(exc)})
        ordered = sorted(results, key=lambda r: r["score"], reverse=True)
        return ordered, errors, len(feeds), len(feeds) - len(errors), feed_overflow

    def search(self, query: str) -> dict:
        """Search every configured source with explicit truncation flags.

        Schema: ``{"results": [{title,url,source,...}], "errors": [...],
        "scope", "trust", "truncated": bool, "feeds_total": int,
        "feeds_consulted": int}``. Bounds: titles 300, summaries 1500
        (each result keeps ``title_truncated``/``summary_truncated``),
        at most ``SEARCH_RESULT_LIMIT`` retained candidates (matches the tool
        page limit, so callers page the full retained set). ``truncated`` is
        True when the adapter overflows, any feed holds an eligible item beyond
        its per-feed bound, or feed matches exceed the remaining slots. The
        adapter keeps ranking priority: its results come first, then feed
        matches fill the remaining slots. The operator adapter receives
        ``{"query": str, "budget_seconds": int}``; the latter is the configured
        ``timeout_seconds`` value in seconds as an upper bound for the whole
        adapter invocation, not a per-fallback allowance. The host still
        enforces that subprocess deadline and output cap; the enclosing worker
        or run deadline may end it earlier. Trust: external-untrusted. Retry: per-feed
        best-effort, errors listed. A normally exited nonzero search command may
        include the configured bounded stderr tail, labelled external-untrusted.
        Evidence: source_receipt per feed result. Failure: Denied for bad
        query/adapter shape. One non-HTTPS adapter
        row never fails the whole call: like feed links, it is dropped so the
        remaining results still return (fetching a kept URL still needs its
        own allowlist grant).
        """
        if not isinstance(query, str) or not 1 <= len(query) <= 1000:
            raise Denied("Search query must be 1–1000 characters")
        command = self.settings["search_command"]
        if command:
            budget_seconds = self.settings["timeout_seconds"]
            request = {"query": query, "budget_seconds": budget_seconds}
            result = run(command, timeout=budget_seconds,
                         maximum=self.settings["max_bytes"],
                         input_data=json.dumps(request).encode() + b"\n")
            if result.exit_code != 0 or result.reason != "exited":
                diagnostic = adapter_failure_diagnostic(
                    result, source="web search", maximum_bytes=self.settings.get(
                        "diagnostic_bytes", ADAPTER_DIAGNOSTIC_BYTES_DEFAULT))
                raise Denied(f"Configured search program failed{diagnostic}")
            data = json.loads(result.stdout)
            if not isinstance(data, dict) or not isinstance(data.get("results"), list):
                raise Denied("Search adapter must return a JSON object with a results array")
            kept: list = []
            for item in data["results"]:
                if not isinstance(item, dict) or not all(isinstance(item.get(k), str) for k in ("title", "url", "summary")):
                    raise Denied("Invalid search adapter result")
                # Search can discover new hosts. Fetching them still needs an explicit grant.
                # A single non-HTTPS row is dropped like a non-HTTPS feed link,
                # never a whole-call failure, so one bad row keeps the rest.
                if not item["url"].startswith("https://"):
                    continue
                item["title_truncated"] = len(item["title"]) > 300
                item["title"] = item["title"][:300]
                item["summary_truncated"] = len(item["summary"]) > 1500
                item["summary"] = item["summary"][:1500]
                item["source"] = "search-adapter"
                kept.append(item)
            adapter_overflow = len(kept) > SEARCH_RESULT_LIMIT
            results = kept[:SEARCH_RESULT_LIMIT]
            feeds, errors, feeds_total, feeds_consulted, feed_overflow = self._search_feeds(query)
            room = SEARCH_RESULT_LIMIT - len(results)
            results = results + feeds[:room]
            truncated = adapter_overflow or feed_overflow or len(feeds) > room
            scope = "configured-search-adapter+feeds" if feeds_total else "configured-search-adapter"
            return {"results": results, "errors": errors, "scope": scope, "trust": "external-untrusted",
                    "truncated": truncated, "feeds_total": feeds_total, "feeds_consulted": feeds_consulted}
        ordered, errors, feeds_total, feeds_consulted, feed_overflow = self._search_feeds(query)
        truncated = feed_overflow or len(ordered) > SEARCH_RESULT_LIMIT
        return {"results": ordered[:SEARCH_RESULT_LIMIT],
                "errors": errors, "scope": "configured-feeds-only", "trust": "external-untrusted",
                "truncated": truncated, "feeds_total": feeds_total, "feeds_consulted": feeds_consulted}
