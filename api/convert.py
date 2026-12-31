"""Vercel function: POST /api/convert (Avro to JSON)."""

from __future__ import annotations

import base64
import ipaddress
import json
import socket
import struct
import zlib
from http.server import BaseHTTPRequestHandler
from io import BytesIO
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

# Vercel caps request and response bodies at about 4.5 MB.
MAX_BODY = 4_400_000

OCF_MAGIC = b"Obj\x01"
CONFLUENT_MAGIC = 0
SINGLE_OBJECT_MAGIC = b"\xc3\x01"

# Avro JSON-encoding union type tags → unwrap to plain JSON values.
AVRO_JSON_TYPE_TAGS = {
    "null",
    "boolean",
    "int",
    "long",
    "float",
    "double",
    "bytes",
    "string",
    "array",
    "map",
    "enum",
    "fixed",
    "record",
}


def json_safe(value: Any) -> Any:
    from datetime import date, datetime, time
    from decimal import Decimal
    from uuid import UUID

    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    if isinstance(value, bytes):
        try:
            return value.decode("utf-8")
        except UnicodeDecodeError:
            return value.hex()
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, dict):
        return {str(k): json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_safe(v) for v in value]
    return value


def _is_named_type_tag(key: str) -> bool:
    """True for Avro named-type union tags like EventInfo or com.example.EventInfo."""
    if not key or key in AVRO_JSON_TYPE_TAGS:
        return False
    # Field names in this payload are camelCase; type tags are PascalCase / dotted names.
    simple = key.rsplit(".", 1)[-1]
    return simple[:1].isupper()


def unwrap_avro_json(value: Any) -> Any:
    """
    Convert Avro JSON encoding into plain JSON.

    Examples:
      {"string": "ABC"}              -> "ABC"
      {"EventInfo": {...}}           -> {...}
      {"array": [1, 2]}              -> [1, 2]
    """
    if isinstance(value, list):
        return [unwrap_avro_json(item) for item in value]

    if not isinstance(value, dict):
        return value

    if len(value) == 1:
        key, inner = next(iter(value.items()))
        if key in AVRO_JSON_TYPE_TAGS or _is_named_type_tag(key):
            if key == "null":
                return None
            return unwrap_avro_json(inner)

    return {k: unwrap_avro_json(v) for k, v in value.items()}


def maybe_decompress(data: bytes) -> bytes:
    if len(data) >= 2 and data[:2] == b"\x1f\x8b":
        return zlib.decompress(data, zlib.MAX_WBITS | 16)
    return data


def detect_format(data: bytes) -> str:
    if not data:
        return "empty"
    if data.startswith(OCF_MAGIC):
        return "ocf"
    if data.startswith(SINGLE_OBJECT_MAGIC):
        return "single_object"
    if len(data) >= 5 and data[0] == CONFLUENT_MAGIC:
        return "confluent"
    stripped = data.lstrip()
    if stripped[:1] in (b"{", b"["):
        return "json"
    return "raw"


def parse_schema(schema_bytes: bytes | None) -> dict | None:
    if not schema_bytes:
        return None
    from fastavro.schema import parse_schema

    schema_obj = json.loads(schema_bytes.decode("utf-8"))
    return parse_schema(schema_obj)


def fetch_schema_from_registry(registry_url: str, schema_id: int) -> dict:
    from fastavro.schema import parse_schema

    base = registry_url.rstrip("/")
    url = f"{base}/schemas/ids/{schema_id}"
    request = Request(url, headers={"Accept": "application/vnd.schemaregistry.v1+json, application/json"})
    try:
        with _open_public(request) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except HTTPError as exc:
        raise ValueError(
            f"Schema Registry returned HTTP {exc.code} for schema id {schema_id}. "
            f"Check the URL/auth and that the id exists."
        ) from exc
    except URLError as exc:
        raise ValueError(f"Could not reach Schema Registry at {url}: {exc.reason}") from exc

    schema_str = payload.get("schema")
    if not schema_str:
        raise ValueError(f"Schema Registry response for id {schema_id} did not contain a schema.")
    return parse_schema(json.loads(schema_str))


def read_ocf(data: bytes) -> list[Any]:
    from fastavro import reader

    with BytesIO(data) as bio:
        return [json_safe(record) for record in reader(bio)]


def read_schemaless(payload: bytes, schema: dict) -> Any:
    from fastavro import schemaless_reader

    with BytesIO(payload) as bio:
        return json_safe(schemaless_reader(bio, schema))


def read_confluent(data: bytes, schema: dict | None, registry_url: str | None) -> tuple[Any, int]:
    schema_id = struct.unpack(">I", data[1:5])[0]
    payload = data[5:]

    if schema is None:
        if not registry_url:
            raise ValueError(
                "This looks like a Confluent/Kafka Avro message "
                f"(schema id={schema_id}), not a full Avro container file.\n\n"
                "To convert it, either:\n"
                "1) Upload the matching Avro schema (.avsc), or\n"
                "2) Enter your Schema Registry URL so the schema can be fetched."
            )
        schema = fetch_schema_from_registry(registry_url, schema_id)

    return read_schemaless(payload, schema), schema_id


def read_single_object(data: bytes, schema: dict | None) -> Any:
    if schema is None:
        raise ValueError(
            "This looks like Avro single-object encoding. "
            "Upload the matching Avro schema (.avsc) to convert it."
        )
    # C3 01 + 8-byte little-endian CRC-64-AVRO fingerprint + payload
    return read_schemaless(data[10:], schema)


def normalize_json_text(text: str) -> str:
    """
    Clean pasted JSON so json.loads accepts it.

    Copies from Teams/Word/web often include Unicode spaces (e.g. EM SPACE)
    and smart quotes, which are invalid in strict JSON.
    """
    import re

    if text.startswith("\ufeff"):
        text = text.lstrip("\ufeff")

    # Remove zero-width / BOM-like characters
    text = re.sub(r"[\u200b\u200c\u200d\ufeff\u2060]", "", text)

    # Replace all Unicode whitespace (except CR/LF) with a normal space.
    # JSON only allows space, tab, LF, CR as whitespace.
    text = re.sub(r"[^\S\r\n]+", " ", text)

    # Smart / curly quotes → standard JSON quotes
    text = (
        text.replace("\u201c", '"')
        .replace("\u201d", '"')
        .replace("\u2018", "'")
        .replace("\u2019", "'")
        .replace("\u00ab", '"')
        .replace("\u00bb", '"')
    )

    return text.strip()


def parse_json_bytes(data: bytes) -> Any:
    text = normalize_json_text(data.decode("utf-8"))
    try:
        return json.loads(text)
    except json.JSONDecodeError as exc:
        raise ValueError(
            f"Invalid JSON ({exc.msg} at line {exc.lineno} column {exc.colno}). "
            "If you pasted from Teams/Word/email, try pasting again — "
            "special spaces/quotes are now cleaned automatically. "
            "Also check for trailing commas."
        ) from exc


def convert_avro(
    data: bytes,
    schema_bytes: bytes | None = None,
    registry_url: str | None = None,
) -> tuple[Any, str]:
    data = maybe_decompress(data)
    fmt = detect_format(data)
    schema = parse_schema(schema_bytes)
    registry_url = (registry_url or "").strip() or None

    if fmt == "empty":
        raise ValueError("Uploaded file is empty.")

    if fmt == "json":
        # Many exports are Avro JSON-encoding (with {"string": "..."} wrappers),
        # not binary Avro. Unwrap those into normal JSON.
        plain = unwrap_avro_json(parse_json_bytes(data))
        return plain, "avro-json-encoding -> plain-json"

    if fmt == "ocf":
        return unwrap_avro_json(read_ocf(data)), "avro-container"

    if fmt == "confluent":
        record, schema_id = read_confluent(data, schema, registry_url)
        return unwrap_avro_json(record), f"confluent-kafka (schema id={schema_id})"

    if fmt == "single_object":
        return unwrap_avro_json(read_single_object(data, schema)), "avro-single-object"

    # Raw schemaless binary
    if schema is None:
        raise ValueError(
            "cannot read header - is it an avro file?\n\n"
            "This file is not a standard Avro Object Container File.\n"
            "If it is a Kafka/Confluent Avro payload or raw Avro bytes, "
            "upload the matching schema (.avsc) or provide a Schema Registry URL."
        )
    return unwrap_avro_json(read_schemaless(data, schema)), "raw-avro"


def pasted_text_to_bytes(text: str) -> bytes:
    """Accept pasted Avro-JSON text, or base64 / hex of binary Avro."""
    import base64
    import binascii
    import re

    raw = normalize_json_text(text or "")
    if not raw:
        raise ValueError("Paste box is empty.")

    # Normal case: Avro JSON encoding / JSON text
    if raw[:1] in "{[":
        return raw.encode("utf-8")

    # base64 binary Avro (optional)
    compact = re.sub(r"\s+", "", raw)
    if re.fullmatch(r"[A-Za-z0-9+/]+=*", compact) and len(compact) >= 8:
        try:
            decoded = base64.b64decode(compact, validate=True)
            if decoded:
                return decoded
        except (binascii.Error, ValueError):
            pass

    # hex binary Avro (optional)
    hex_body = re.sub(r"[\s:]", "", raw)
    if re.fullmatch(r"[0-9a-fA-F]+", hex_body) and len(hex_body) % 2 == 0:
        try:
            return bytes.fromhex(hex_body)
        except ValueError:
            pass

    return raw.encode("utf-8")


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def _open_public(request: Request):
    """Open a registry URL, refusing non-HTTP and private/internal addresses."""
    parts = urlsplit(request.full_url)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise ValueError("Schema Registry URL must start with http:// or https://")
    try:
        infos = socket.getaddrinfo(parts.hostname, parts.port or 443)
    except OSError as exc:
        raise ValueError(f"Could not resolve Schema Registry host: {parts.hostname}") from exc
    if any(not ipaddress.ip_address(i[4][0]).is_global for i in infos):
        raise ValueError(
            "Schema Registry is on a private network, which this hosted app "
            "cannot use. Upload the .avsc schema instead."
        )
    return build_opener(_NoRedirect).open(request, timeout=8)


class handler(BaseHTTPRequestHandler):
    def _send(self, status: int, body: bytes, fmt: str = "") -> None:
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Avro-Format", fmt)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _fail(self, status: int, message: str) -> None:
        self._send(status, json.dumps({"error": message}).encode("utf-8"))

    def do_POST(self) -> None:
        try:
            length = int(self.headers.get("Content-Length") or 0)
            if length > MAX_BODY:
                return self._fail(413, "Input is too large (limit about 3 MB).")
            req = json.loads(self.rfile.read(length))
            if req.get("paste") is not None:
                data = pasted_text_to_bytes(req["paste"])
            else:
                data = base64.b64decode(req.get("file") or "")
            schema = req.get("schema")
            records, fmt = convert_avro(
                data,
                schema_bytes=schema.lstrip("\ufeff").encode("utf-8") if schema else None,
                registry_url=req.get("registryUrl"),
            )
            out = json.dumps(records, indent=2, ensure_ascii=False).encode("utf-8")
            if len(out) > MAX_BODY:
                return self._fail(413, "The JSON output is too large for Vercel (about 4.4 MB max).")
            self._send(200, out, fmt)
        except Exception as exc:
            self._fail(400, str(exc) or type(exc).__name__)
