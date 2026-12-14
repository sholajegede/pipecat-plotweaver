"""Plotweaver text-to-speech service for Pipecat."""

from collections.abc import AsyncGenerator, AsyncIterator
from dataclasses import dataclass, field
from typing import Literal

import aiohttp
from loguru import logger
from pipecat.frames.frames import ErrorFrame, Frame
from pipecat.services.settings import TTSSettings
from pipecat.services.tts_service import TTSService
from pipecat.transcriptions.language import Language
from pipecat.utils.tracing.service_decorators import traced_tts
from pipecat.utils.types import NOT_GIVEN, NotGiven

from ._api import (
    DEFAULT_BASE_URL,
    NIGERIAN_LANGUAGES,
    error_detail,
    plotweaver_language,
    wait_retry_after,
)
from ._wav import decode_wav

STREAM_SAMPLE_RATE = 24_000
_REQUEST_TIMEOUT = aiohttp.ClientTimeout(total=120)


@dataclass
class PlotweaverTTSSettings(TTSSettings):
    """Runtime-updatable settings for :class:`PlotweaverHttpTTSService`.

    Parameters:
        mode: ``"speed"`` for the lowest latency or ``"quality"`` for the most
            natural voice, in the five Nigerian languages. ``None`` uses
            Plotweaver's default, which is ``"speed"`` when streaming.
        normalize: Read currency, numbers, units and dates as words.
        fast: Skip quality retries on whole-file languages for lower latency.
    """

    mode: Literal["quality", "speed"] | None | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    normalize: bool | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    fast: bool | NotGiven = field(default_factory=lambda: NOT_GIVEN)


class PlotweaverHttpTTSService(TTSService):
    """Text-to-speech on Plotweaver's STORM models.

    Yoruba, Hausa, Igbo, Nigerian Pidgin and Nigerian English stream raw 24 kHz
    audio as it is generated, with the first audio in about a tenth of a second
    on STORM Gust. Other languages are rendered as one file per sentence. Audio
    is resampled to the pipeline's output rate.
    """

    Settings = PlotweaverTTSSettings
    _settings: PlotweaverTTSSettings

    def __init__(
        self,
        *,
        api_key: str,
        aiohttp_session: aiohttp.ClientSession,
        base_url: str = DEFAULT_BASE_URL,
        sample_rate: int | None = None,
        settings: PlotweaverTTSSettings | None = None,
        **kwargs,
    ):
        """Initialize the service.

        Args:
            api_key: Plotweaver API key.
            aiohttp_session: Shared aiohttp session for HTTP requests.
            base_url: Plotweaver API base URL.
            sample_rate: Output sample rate in Hz. If None, uses the pipeline's
                output sample rate.
            settings: Runtime-updatable settings; given fields override the
                defaults. ``voice`` takes a voice id (``"maryam"``), its name, or a
                cloned voice id; ``None`` uses the language's default voice.
            **kwargs: Additional arguments passed to :class:`TTSService`.
        """
        default_settings = PlotweaverTTSSettings(
            model=None,
            voice=None,
            language="yo",
            mode=None,
            normalize=True,
            fast=False,
        )
        if settings is not None:
            default_settings.apply_update(settings)
        super().__init__(
            sample_rate=sample_rate,
            push_start_frame=True,
            push_stop_frames=True,
            settings=default_settings,
            **kwargs,
        )
        self._api_key = api_key
        self._session = aiohttp_session
        self._base_url = base_url.rstrip("/")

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
            Plotweaver's base language code, for example ``"ha"`` for ``Language.HA``.
        """
        return plotweaver_language(language)

    def _payload(self, text: str, language: str, streams: bool) -> dict:
        s = self._settings
        body: dict = {"text": text, "language": language, "normalize": s.normalize}
        if s.voice:
            body["voice_id"] = s.voice
        if s.model:
            body["model"] = s.model
        if s.mode and streams:
            body["mode"] = s.mode
        if s.fast and not streams:
            body["fast"] = True
        return body

    @traced_tts
    async def run_tts(self, text: str, context_id: str) -> AsyncGenerator[Frame | None, None]:
        """Synthesize one sentence with Plotweaver.

        Args:
            text: The text to speak.
            context_id: The context ID for tracking audio frames.

        Yields:
            Audio frames for the sentence, or an ErrorFrame if Plotweaver refuses.
        """
        language = plotweaver_language(self._settings.language) or "yo"
        streams = language in NIGERIAN_LANGUAGES
        url = f"{self._base_url}{'/speech/stream' if streams else '/speech'}"
        try:
            await self.start_ttfb_metrics()
            async with self._session.post(
                url,
                headers={"X-API-Key": self._api_key},
                json=self._payload(text, language, streams),
                timeout=_REQUEST_TIMEOUT,
            ) as response:
                if response.status != 200:
                    body = await response.text()
                    if response.status == 429:
                        await wait_retry_after(response.headers.get("Retry-After"))
                    message = f"Plotweaver error {response.status}: {error_detail(body)}"
                    logger.error(f"{self}: {message}")
                    yield ErrorFrame(message)
                    return

                await self.start_tts_usage_metrics(text)
                chunks: AsyncIterator[bytes]
                if streams:
                    chunks = response.content.iter_chunked(self.chunk_size)
                    rate = STREAM_SAMPLE_RATE
                else:
                    wav = decode_wav(await response.read())
                    chunks, rate = _once(wav.pcm), wav.sample_rate
                async for frame in self._stream_audio_frames_from_iterator(
                    chunks, in_sample_rate=rate, context_id=context_id
                ):
                    await self.stop_ttfb_metrics()
                    yield frame
        except Exception as e:
            yield ErrorFrame(f"Plotweaver speech failed: {e}", exception=e)


async def _once(data: bytes) -> AsyncIterator[bytes]:
    yield data
