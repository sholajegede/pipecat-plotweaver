"""Plotweaver real-time speech-to-text service for Pipecat."""

import json
import urllib.parse
from collections.abc import AsyncGenerator
from dataclasses import dataclass, field
from typing import Any, Literal

from loguru import logger
from pipecat.frames.frames import (
    ErrorFrame,
    Frame,
    InterimTranscriptionFrame,
    StartFrame,
    TranscriptionFrame,
    VADUserStoppedSpeakingFrame,
)
from pipecat.processors.frame_processor import FrameDirection
from pipecat.services.settings import STTSettings
from pipecat.services.stt_service import WebsocketSTTService
from pipecat.transcriptions.language import Language
from pipecat.utils.time import time_now_iso8601
from pipecat.utils.tracing.service_decorators import traced_stt
from pipecat.utils.types import NOT_GIVEN, NotGiven, is_given
from websockets.protocol import State

from ._api import (
    DEFAULT_BASE_URL,
    NIGERIAN_LANGUAGES,
    pipecat_language,
    plotweaver_language,
    tls_context,
    wait_retry_after,
    ws_url,
)

Keyterm = str | dict[str, Any]
"""A term (``"Coartem"``, or ``"Lonart|lo nat"`` with a pronunciation) or
``{"term": "Lonart", "sounds_like": ["lo nat"]}``."""

_END = json.dumps({"event": "end"})
_RECONNECT_STATUS = frozenset({408, 413, 502, 504})
_REPLAY_STATUS = frozenset({502, 504})
_REPLAY_SECONDS = 30
_MIN_SEND_SECONDS = 0.04


@dataclass
class PlotweaverSTTSettings(STTSettings):
    """Runtime-updatable settings for :class:`PlotweaverSTTService`.

    Parameters:
        endpoint_ms: Pause, in milliseconds (200 to 5000), that ends a sentence.
        domain: ``"medical"`` adds drug names, Nigerian brands, lab tests and
            prescription short forms; ``None`` for none.
        format: ``"smart"`` writes numbers, money and dates as digits;
            ``"verbatim"`` writes them as said.
        keyterms: Words the audio may contain, such as product, brand or place names.
    """

    endpoint_ms: int | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    domain: Literal["medical"] | None | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    format: Literal["smart", "verbatim"] | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    keyterms: list[Keyterm] | NotGiven = field(default_factory=lambda: NOT_GIVEN)


class PlotweaverSTTService(WebsocketSTTService):
    """Speech-to-text on Plotweaver's STORM ASR 2.0, over its real-time WebSocket.

    Hears Yoruba, Hausa, Igbo, Nigerian Pidgin and Nigerian English, including
    speech that switches between them mid-sentence. The language is detected for
    you, and every transcript carries the languages heard in its ``result``.
    Plotweaver ends each sentence on a pause, so final transcripts are pushed as
    finalized; when local VAD hears the user stop, the service asks Plotweaver to
    finish the sentence straight away.
    """

    Settings = PlotweaverSTTSettings
    _settings: PlotweaverSTTSettings

    def __init__(
        self,
        *,
        api_key: str,
        base_url: str = DEFAULT_BASE_URL,
        sample_rate: int | None = None,
        settings: PlotweaverSTTSettings | None = None,
        ttfs_p99_latency: float | None = None,
        **kwargs,
    ):
        """Initialize the service.

        Args:
            api_key: Plotweaver API key.
            base_url: Plotweaver API base URL.
            sample_rate: Audio sample rate in Hz (8000 to 48000). If None, uses the
                pipeline's input sample rate.
            settings: Runtime-updatable settings; given fields override the defaults.
            ttfs_p99_latency: P99 time from end of speech to final transcript in
                seconds, for turn strategies. Measure it for your deployment.
            **kwargs: Additional arguments passed to :class:`WebsocketSTTService`.
        """
        default_settings = PlotweaverSTTSettings(
            model="storm-asr-2.0",
            language=None,
            endpoint_ms=700,
            domain=None,
            format="smart",
            keyterms=[],
        )
        if settings is not None:
            default_settings.apply_update(settings)
        _validate_endpoint(default_settings.endpoint_ms)

        super().__init__(
            sample_rate=sample_rate,
            ttfs_p99_latency=ttfs_p99_latency,
            # Plotweaver closes a stream after 30 seconds without audio.
            keepalive_timeout=20,
            keepalive_interval=5,
            settings=default_settings,
            **kwargs,
        )
        self._api_key = api_key
        self._base_url = base_url.rstrip("/")
        self._receive_task = None
        self._pending = bytearray()
        self._unfinished = bytearray()
        self._unfinished_at = 0
        self._replay = False

    def can_generate_metrics(self) -> bool:
        """Check if this service can generate processing metrics.

        Returns:
            True, as this service supports metrics.
        """
        return True

    def language_to_service_language(self, language: Language) -> str | None:
        """Convert a Pipecat language to a Plotweaver language code.

        Args:
            language: The language to convert.

        Returns:
            The Plotweaver code, or None if real-time transcription does not
            support it.
        """
        code = plotweaver_language(language)
        return code if code in NIGERIAN_LANGUAGES else None

    async def start(self, frame: StartFrame):
        """Start the service and connect to Plotweaver at the pipeline's sample rate.

        Args:
            frame: The start frame.
        """
        await super().start(frame)
        if not 8000 <= self.sample_rate <= 48000:
            raise ValueError("Plotweaver needs audio between 8000 and 48000 Hz")
        await self._connect()

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        """Process frames, asking Plotweaver to finish the sentence when the user stops.

        Args:
            frame: The frame to process.
            direction: Direction of frame flow in the pipeline.
        """
        await super().process_frame(frame, direction)
        if isinstance(frame, VADUserStoppedSpeakingFrame):
            await self._flush_pending()
            await self._send_text(_END)

    async def run_stt(self, audio: bytes) -> AsyncGenerator[Frame | None, None]:
        """Stream caller audio to Plotweaver in frames of at least 40 ms.

        Args:
            audio: Raw 16-bit mono PCM at the service's sample rate.

        Yields:
            None; transcripts arrive through the WebSocket receive loop.
        """
        self._pending.extend(audio)
        if len(self._pending) >= int(self.sample_rate * _MIN_SEND_SECONDS) * 2:
            await self._flush_pending()
        yield None

    async def _flush_pending(self):
        if not self._pending:
            return
        chunk = bytes(self._pending)
        self._pending.clear()
        self._remember(chunk)
        ws = self._websocket
        if ws is not None and ws.state is State.OPEN:
            try:
                await ws.send(chunk)
            except Exception as e:
                logger.warning(f"{self}: send failed: {e}")

    def _is_open(self) -> bool:
        return self._websocket is not None and self._websocket.state is State.OPEN

    async def _send_text(self, message: str):
        ws = self._websocket
        if ws is not None and ws.state is State.OPEN:
            try:
                await ws.send(message)
            except Exception as e:
                logger.warning(f"{self}: send failed: {e}")

    def _remember(self, chunk: bytes):
        self._unfinished.extend(chunk)
        overflow = len(self._unfinished) - self.sample_rate * 2 * _REPLAY_SECONDS
        if overflow > 0:
            del self._unfinished[:overflow]
            self._unfinished_at += overflow

    def _forget_until(self, end_s: object):
        """Drop the audio a final covered, keeping what was sent after it for a replay."""
        if not isinstance(end_s, int | float):
            self._unfinished_at += len(self._unfinished)
            self._unfinished.clear()
            return
        covered = int(end_s * self.sample_rate) * 2 - self._unfinished_at
        if covered > 0:
            covered = min(covered, len(self._unfinished))
            del self._unfinished[:covered]
            self._unfinished_at += covered

    def _configure_message(self) -> str:
        message: dict[str, Any] = {"event": "configure", "format": self._settings.format}
        if self._settings.keyterms:
            message["keyterms"] = self._settings.keyterms
        if self._settings.domain:
            message["domain"] = self._settings.domain
        return json.dumps(message)

    def _url(self) -> str:
        params = {
            "sample_rate": self.sample_rate,
            "encoding": "pcm_s16le",
            "endpoint_ms": self._settings.endpoint_ms,
            "format": self._settings.format,
        }
        if self._settings.domain:
            params["domain"] = self._settings.domain
        language = plotweaver_language(self._settings.language)
        if language:
            params["language"] = language
        return (
            ws_url(self._base_url, "/transcriptions/stream") + "?" + urllib.parse.urlencode(params)
        )

    async def _connect(self):
        await self._connect_websocket()
        await super()._connect()
        if not self._receive_task:
            self._receive_task = self.create_task(self._receive_task_handler(self._report_error))

    async def _disconnect(self):
        await super()._disconnect()
        if self._receive_task:
            await self.cancel_task(self._receive_task)
            self._receive_task = None
        await self._disconnect_websocket()

    async def _update_settings(self, delta: STTSettings) -> dict[str, Any]:  # type: ignore[override]
        """Apply a settings delta.

        Word lists, domain and format apply to the sentences that follow on the
        open stream; a new language or endpoint reconnects.

        Args:
            delta: A ``PlotweaverSTTService.Settings`` delta.

        Returns:
            Dict mapping changed field names to their previous values.
        """
        if isinstance(delta, PlotweaverSTTSettings) and is_given(delta.endpoint_ms):
            _validate_endpoint(delta.endpoint_ms)
        changed = await super()._update_settings(delta)
        if not changed:
            return changed
        if changed.keys() & {"language", "endpoint_ms", "model"}:
            await self._request_reconnect()
        elif changed.keys() & {"keyterms", "domain", "format"}:
            await self._send_text(self._configure_message())
        return changed

    async def _connect_websocket(self):
        try:
            if self._is_open():
                return
            url = self._url()
            self._websocket = await self._websocket_connect(
                url,
                additional_headers={"X-API-Key": self._api_key},
                ssl=tls_context() if url.startswith("wss://") else None,
            )
            request_id = (
                self._websocket.response.headers.get("X-Request-ID")
                if self._websocket.response
                else None
            )
            logger.info(f"{self}: connected to Plotweaver ({request_id=})")
            if self._settings.keyterms:
                await self._websocket.send(self._configure_message())
            if self._replay:
                await self._replay_unfinished()
            await self._call_event_handler("on_connected")
        except Exception as e:
            self._websocket = None
            await self.push_error(error_msg=f"Unable to connect to Plotweaver: {e}", exception=e)

    async def _replay_unfinished(self):
        """Resend the audio after the last final, as Plotweaver asks after a drop."""
        self._replay = False
        if self._websocket is None:
            return
        pending = bytes(self._unfinished)
        self._unfinished.clear()
        self._unfinished_at = 0
        step = int(self.sample_rate * _MIN_SEND_SECONDS) * 2
        for i in range(0, len(pending), step):
            chunk = pending[i : i + step]
            self._remember(chunk)
            await self._websocket.send(chunk)

    async def _disconnect_websocket(self):
        ws = self._websocket
        try:
            if ws and ws.state is State.OPEN:
                await ws.send(_END)
                await ws.close()
        except Exception as e:
            await self.push_error(error_msg=f"Error closing websocket: {e}", exception=e)
        finally:
            if self._websocket is ws:
                self._websocket = None
            await self._call_event_handler("on_disconnected")

    async def _receive_messages(self):
        if not self._websocket:
            raise ConnectionError(f"{self} websocket not connected")
        async for message in self._websocket:
            if isinstance(message, bytes):
                continue
            try:
                event = json.loads(message)
            except json.JSONDecodeError:
                logger.warning(f"{self}: ignored a malformed Plotweaver message")
                continue
            if await self._handle_event(event):
                return

    async def _handle_event(self, event: dict[str, Any]) -> bool:
        """Handle one Plotweaver event; return True when the connection should end."""
        kind = event.get("event")
        if kind == "partial":
            text = event.get("text") or ""
            if text:
                await self.push_frame(
                    InterimTranscriptionFrame(
                        text, self._user_id, time_now_iso8601(), self._language(event), result=event
                    )
                )
        elif kind == "final":
            text = event.get("text") or ""
            if text:
                language = self._language(event)
                await self.emit_stt_usage_metrics()
                await self.push_frame(
                    TranscriptionFrame(
                        text,
                        self._user_id,
                        time_now_iso8601(),
                        language,
                        result=event,
                        finalized=True,
                    )
                )
                await self._handle_transcription(text, True, language)
            self._forget_until(event.get("end_s"))
        elif kind == "error":
            return await self._handle_error(event)
        return False

    async def _handle_error(self, event: dict[str, Any]) -> bool:
        status = int(event.get("status") or 0)
        detail = event.get("detail") or "stream error"
        if status in _RECONNECT_STATUS:
            logger.info(f"{self}: Plotweaver ended the stream ({status}: {detail}), reconnecting")
            self._replay = status in _REPLAY_STATUS
            if not self._replay:
                self._forget_until(None)
            return True
        if status == 429:
            logger.warning(f"{self}: Plotweaver is busy, retrying")
            await wait_retry_after(event.get("retry_after_s"))
            return True
        message = f"Plotweaver error {status}: {detail}"
        logger.error(f"{self}: {message}")
        self._disconnecting = True
        await self._report_error(ErrorFrame(message), force_treat_as_permanent=True)
        return True

    def _language(self, event: dict[str, Any]) -> Language | None:
        return pipecat_language(
            event.get("language") or plotweaver_language(self._settings.language)
        )

    @traced_stt
    async def _handle_transcription(
        self, transcript: str, is_final: bool, language: Language | None = None
    ):
        """Handle a transcription result with tracing."""
        pass


def _validate_endpoint(value: object) -> None:
    if isinstance(value, int) and not 200 <= value <= 5000:
        raise ValueError("endpoint_ms must be between 200 and 5000")
