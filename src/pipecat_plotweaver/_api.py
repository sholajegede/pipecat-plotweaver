"""Shared Plotweaver API helpers."""

import asyncio
import functools
import json
import os
import ssl

import certifi
from pipecat.transcriptions.language import Language

DEFAULT_BASE_URL = "https://api.plotweaver.app/v1"
MAX_RETRY_AFTER_S = 30.0
NIGERIAN_LANGUAGES = frozenset({"yo", "ha", "ig", "pcm", "en"})
"""Languages with streaming speech and real-time transcription."""


@functools.cache
def tls_context() -> ssl.SSLContext:
    """TLS context for the WebSocket, falling back to certifi without a system trust store.

    python.org builds of Python on macOS ship without CA certificates, so the
    default context cannot verify Plotweaver's certificate there.
    """
    paths = ssl.get_default_verify_paths()
    has_store = (paths.cafile and os.path.exists(paths.cafile)) or (
        paths.capath and os.path.isdir(paths.capath)
    )
    if has_store or os.environ.get("SSL_CERT_FILE") or os.environ.get("SSL_CERT_DIR"):
        return ssl.create_default_context()
    return ssl.create_default_context(cafile=certifi.where())


def ws_url(base_url: str, path: str) -> str:
    """Turn the API's https base URL into the matching wss URL."""
    if base_url.startswith("https://"):
        return "wss://" + base_url[len("https://") :] + path
    if base_url.startswith("http://"):
        return "ws://" + base_url[len("http://") :] + path
    return base_url + path


def retry_after_seconds(value: object) -> float:
    """Seconds to wait from a ``Retry-After`` header or ``retry_after_s`` field, capped at 30."""
    try:
        return min(max(float(str(value or 0)), 0.0), MAX_RETRY_AFTER_S)
    except (TypeError, ValueError):
        return 0.0


async def wait_retry_after(value: object) -> None:
    """Sleep for the time Plotweaver asked a busy client to wait."""
    seconds = retry_after_seconds(value)
    if seconds:
        await asyncio.sleep(seconds)


def error_detail(body: str) -> str:
    """Pull a readable message out of a Plotweaver error body."""
    try:
        detail = json.loads(body).get("detail")
    except (ValueError, AttributeError):
        return body or "request failed"
    if isinstance(detail, dict):
        code, message = detail.get("code"), detail.get("message")
        return f"{code}: {message}" if code else str(message or detail)
    return str(detail or body)


def plotweaver_language(language: object) -> str | None:
    """Map a Pipecat ``Language`` or a code such as ``"pcm"`` to Plotweaver's code.

    Plotweaver uses base codes (``yo``, ``ha``, ``ig``, ``pcm``, ``en``, ``sw``…),
    so regional variants such as ``en-NG`` resolve to their base language.
    """
    if isinstance(language, Language):
        code = language.value
    elif isinstance(language, str):
        code = language
    else:
        return None
    return code.split("-")[0].lower() or None


def pipecat_language(code: str | None) -> Language | None:
    """The Pipecat ``Language`` for a Plotweaver code, or None for codes it lacks (``pcm``)."""
    if not code:
        return None
    try:
        return Language(code)
    except ValueError:
        return None
