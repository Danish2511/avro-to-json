"""
Avro to JSON Converter

Supports:
  - Standard Avro Object Container Files (.avro)
  - Confluent / Kafka Avro wire format (magic byte + schema id + payload)
  - Raw schemaless Avro binary (needs .avsc schema)
  - Gzip-compressed payloads
  - JSON files saved with an .avro extension

Run:
    python avro_to_json_app.py
"""

from __future__ import annotations

import importlib
import json
import struct
import subprocess
import sys
import zlib
from io import BytesIO
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


REQUIRED_PACKAGES = {
    "streamlit": "streamlit",
    "fastavro": "fastavro",
}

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


def ensure_dependencies() -> None:
    missing = []
    for import_name, pip_name in REQUIRED_PACKAGES.items():
        try:
            importlib.import_module(import_name)
        except ImportError:
            missing.append(pip_name)

    if not missing:
        return

    print(f"Installing required packages: {', '.join(missing)} ...")
    subprocess.check_call([sys.executable, "-m", "pip", "install", *missing])
    print("Installation complete.\n")


def _skip_streamlit_email_prompt() -> None:
    from pathlib import Path

    streamlit_dir = Path(__file__).resolve().parent / ".streamlit"
    streamlit_dir.mkdir(exist_ok=True)

    credentials = streamlit_dir / "credentials.toml"
    if not credentials.exists():
        credentials.write_text('[general]\nemail = ""\n', encoding="utf-8")

    home_creds = Path.home() / ".streamlit" / "credentials.toml"
    if not home_creds.exists():
        home_creds.parent.mkdir(parents=True, exist_ok=True)
        home_creds.write_text('[general]\nemail = ""\n', encoding="utf-8")


def launch_ui() -> None:
    import os

    from streamlit.web import cli as stcli

    _skip_streamlit_email_prompt()
    port = "8501"
    # Force localhost-only (not reachable from other PCs).
    os.environ["STREAMLIT_SERVER_ADDRESS"] = "127.0.0.1"
    os.environ["STREAMLIT_SERVER_PORT"] = port
    os.environ["STREAMLIT_BROWSER_GATHER_USAGE_STATS"] = "false"

    print("\nAvro to JSON Converter is starting...")
    print(f"  Open in browser: http://localhost:{port}")
    print("  Local only - other PCs cannot access this app.")
    print("  Keep this window open while using the app.\n")

    sys.argv = [
        "streamlit",
        "run",
        __file__,
        "--server.headless=false",
        "--server.address=127.0.0.1",
        f"--server.port={port}",
        "--browser.serverAddress=localhost",
        "--browser.gatherUsageStats=false",
    ]
    sys.exit(stcli.main())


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
        with urlopen(request, timeout=20) as response:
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


def _clear_json_output() -> None:
    import streamlit as st

    st.session_state.json_text = ""
    st.session_state.json_filename = "converted.json"
    st.session_state.detected_format = ""


def _clear_paste_input() -> None:
    import streamlit as st

    st.session_state.paste_text = ""


def _clear_upload_input() -> None:
    """Reset file uploader widget by bumping its key."""
    import streamlit as st

    st.session_state.upload_widget_key = st.session_state.get("upload_widget_key", 0) + 1
    st.session_state.schema_widget_key = st.session_state.get("schema_widget_key", 0) + 1


def _clear_all_inputs_and_output() -> None:
    import streamlit as st

    _clear_json_output()
    _clear_paste_input()
    _clear_upload_input()


def _on_input_method_change() -> None:
    """When switching Upload/Paste, drop the other source and previous JSON output."""
    import streamlit as st

    _clear_json_output()
    method = st.session_state.get("input_method", "Upload file")
    if method == "Upload file":
        _clear_paste_input()
    else:
        _clear_upload_input()


def render_copyable_json(text: str, height: int = 420) -> None:
    """
    JSON viewer with a Copy button that works on localhost and http://IP.

    Streamlit's built-in code copy uses the Clipboard API, which browsers block
    on non-HTTPS hosts (e.g. http://192.168.x.x). This uses a textarea fallback.
    """
    import html

    import streamlit.components.v1 as components

    safe_html = html.escape(text)
    js_text = json.dumps(text)  # safely embed into JavaScript

    components.html(
        f"""
<!DOCTYPE html>
<html>
<head>
  <style>
    :root {{
      --bg: #0e1117;
      --panel: #262730;
      --border: #3d3d4a;
      --text: #fafafa;
      --muted: #c0c0c8;
      --accent: #ff4b4b;
      --ok: #21c45d;
    }}
    body {{
      margin: 0;
      font-family: "Source Sans Pro", sans-serif;
      background: transparent;
    }}
    .wrap {{
      border: 1px solid var(--border);
      border-radius: 0.5rem;
      background: var(--bg);
      overflow: hidden;
    }}
    .toolbar {{
      display: flex;
      justify-content: flex-end;
      align-items: center;
      gap: 0.5rem;
      padding: 0.45rem 0.6rem;
      background: var(--panel);
      border-bottom: 1px solid var(--border);
    }}
    button#copyBtn {{
      border: 1px solid var(--border);
      background: #31333f;
      color: var(--text);
      border-radius: 0.4rem;
      padding: 0.35rem 0.75rem;
      font-size: 0.85rem;
      cursor: pointer;
      min-width: 6.5rem;
    }}
    button#copyBtn:hover {{
      border-color: var(--accent);
    }}
    button#copyBtn.copied {{
      background: rgba(33, 196, 93, 0.18);
      border-color: var(--ok);
      color: var(--ok);
      font-weight: 600;
    }}
    pre {{
      margin: 0;
      padding: 0.85rem 1rem;
      max-height: {height - 56}px;
      overflow: auto;
      color: var(--text);
      font-size: 0.85rem;
      line-height: 1.45;
      white-space: pre;
    }}
  </style>
</head>
<body>
  <div class="wrap">
    <div class="toolbar">
      <button id="copyBtn" type="button" title="Copy JSON to clipboard">Copy</button>
    </div>
    <pre id="jsonView">{safe_html}</pre>
  </div>
  <script>
    const JSON_TEXT = {js_text};
    const btn = document.getElementById("copyBtn");

    function showCopied() {{
      btn.classList.add("copied");
      btn.textContent = "✓ Copied";
      btn.disabled = true;
      setTimeout(() => {{
        btn.classList.remove("copied");
        btn.textContent = "Copy";
        btn.disabled = false;
      }}, 2000);
    }}

    function fallbackCopy() {{
      const ta = document.createElement("textarea");
      ta.value = JSON_TEXT;
      ta.setAttribute("readonly", "");
      ta.style.position = "fixed";
      ta.style.top = "0";
      ta.style.left = "0";
      ta.style.width = "1px";
      ta.style.height = "1px";
      ta.style.padding = "0";
      ta.style.border = "none";
      ta.style.outline = "none";
      ta.style.boxShadow = "none";
      ta.style.background = "transparent";
      document.body.appendChild(ta);
      ta.focus();
      ta.select();
      ta.setSelectionRange(0, ta.value.length);
      let ok = false;
      try {{
        ok = document.execCommand("copy");
      }} catch (e) {{
        ok = false;
      }}
      document.body.removeChild(ta);
      return ok;
    }}

    async function copyJson() {{
      try {{
        if (navigator.clipboard && window.isSecureContext) {{
          await navigator.clipboard.writeText(JSON_TEXT);
          showCopied();
          return;
        }}
      }} catch (e) {{
        // fall through to legacy copy
      }}
      if (fallbackCopy()) {{
        showCopied();
      }} else {{
        btn.textContent = "Copy failed";
        setTimeout(() => {{ btn.textContent = "Copy"; }}, 2000);
      }}
    }}

    btn.addEventListener("click", copyJson);
  </script>
</body>
</html>
        """,
        height=height,
    )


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


def render_app() -> None:
    import streamlit as st

    st.set_page_config(page_title="Avro to JSON Converter", page_icon="📄", layout="centered")
    st.title("Avro to JSON Converter")
    st.write(
        "Choose **Upload file** or **Paste Avro data**, provide input, then click **Convert to JSON**. "
        "Output is plain JSON (Avro type wrappers are removed)."
    )

    with st.sidebar:
        st.subheader("How to use")
        st.markdown(
            """
1. Select **Upload file** or **Paste Avro data**  
2. Provide input for that method only  
3. Click **Convert to JSON**  
4. Use **Copy**, **Download JSON**, or **Clear all**
            """
        )

    # Session defaults
    if "paste_text" not in st.session_state:
        st.session_state.paste_text = ""
    if "json_text" not in st.session_state:
        st.session_state.json_text = ""
    if "json_filename" not in st.session_state:
        st.session_state.json_filename = "converted.json"
    if "detected_format" not in st.session_state:
        st.session_state.detected_format = ""
    if "input_method" not in st.session_state:
        st.session_state.input_method = "Upload file"
    if "upload_widget_key" not in st.session_state:
        st.session_state.upload_widget_key = 0
    if "schema_widget_key" not in st.session_state:
        st.session_state.schema_widget_key = 0

    st.radio(
        "Input method",
        ("Upload file", "Paste Avro data"),
        key="input_method",
        horizontal=True,
        on_change=_on_input_method_change,
    )

    uploaded_file = None
    if st.session_state.input_method == "Upload file":
        uploaded_file = st.file_uploader(
            "Choose an Avro file",
            type=["avro", "bin", "dat", "json"],
            key=f"avro_upload_{st.session_state.upload_widget_key}",
        )
    else:
        st.text_area(
            "Paste Avro / Avro-JSON data here",
            key="paste_text",
            height=260,
            placeholder='Paste content here, for example:\n{\n  "eventInfo": {\n    "EventInfo": {\n      "entityId": { "string": "940074288" }\n    }\n  }\n}',
        )
        if st.button("Clear paste box"):
            _clear_paste_input()
            _clear_json_output()
            st.rerun()

    schema_file = st.file_uploader(
        "Optional: Avro schema (.avsc) — required for Kafka/Confluent or raw Avro",
        type=["avsc", "json"],
        key=f"schema_upload_{st.session_state.schema_widget_key}",
    )
    registry_url = st.text_input(
        "Optional: Schema Registry URL (example: https://schema-registry.example.com)",
        value="",
        placeholder="Leave blank if you upload a .avsc schema file",
    )

    # Only the selected input method can be used — never fall back to the other.
    if st.session_state.input_method == "Upload file":
        can_convert = uploaded_file is not None
        ready_hint = "Upload an Avro file to enable Convert."
    else:
        can_convert = bool((st.session_state.paste_text or "").strip())
        ready_hint = "Paste Avro data to enable Convert."

    convert_clicked = st.button(
        "Convert to JSON",
        type="primary",
        disabled=not can_convert,
        help=None if can_convert else ready_hint,
    )

    if convert_clicked:
        try:
            if st.session_state.input_method == "Upload file":
                if uploaded_file is None:
                    raise ValueError("No file uploaded. Choose a file, then convert.")
                data = uploaded_file.getvalue()
                if not data:
                    raise ValueError("Uploaded file is empty.")
                base_name = uploaded_file.name.rsplit(".", 1)[0]
                source_label = "uploaded file"
            else:
                paste = (st.session_state.paste_text or "").strip()
                if not paste:
                    raise ValueError("Paste box is empty. Paste Avro data, then convert.")
                data = pasted_text_to_bytes(paste)
                base_name = "pasted_avro"
                source_label = "pasted data"

            schema_bytes = schema_file.getvalue() if schema_file is not None else None
            records, detected = convert_avro(
                data,
                schema_bytes=schema_bytes,
                registry_url=registry_url,
            )
            st.session_state.json_text = json.dumps(records, indent=2, ensure_ascii=False)
            st.session_state.json_filename = f"{base_name}.json"
            st.session_state.detected_format = detected
            count = len(records) if isinstance(records, list) else 1
            st.success(
                f"Converted successfully from {source_label} "
                f"({count} record(s), format: {detected})."
            )
        except Exception as exc:
            st.session_state.json_text = ""
            st.session_state.detected_format = ""
            st.error(f"Conversion failed: {exc}")

    if st.session_state.json_text:
        if st.session_state.detected_format:
            st.caption(f"Detected format: {st.session_state.detected_format}")
        st.subheader("JSON Output")
        render_copyable_json(st.session_state.json_text)

        col_download, col_clear = st.columns(2)
        with col_download:
            st.download_button(
                label="Download JSON",
                data=st.session_state.json_text.encode("utf-8"),
                file_name=st.session_state.json_filename,
                mime="application/json",
                use_container_width=True,
            )
        with col_clear:
            st.button(
                "Clear all",
                on_click=_clear_all_inputs_and_output,
                use_container_width=True,
                help="Clears JSON output, paste box, and uploaded files",
            )


def _is_streamlit_runtime() -> bool:
    try:
        from streamlit.runtime.scriptrunner import get_script_run_ctx

        if get_script_run_ctx() is not None:
            return True
    except Exception:
        pass
    try:
        from streamlit import runtime

        return runtime.exists()
    except Exception:
        return False


if _is_streamlit_runtime():
    render_app()
elif __name__ == "__main__":
    ensure_dependencies()
    launch_ui()
