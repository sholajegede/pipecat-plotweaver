import io
import json
import wave
from collections.abc import AsyncIterator
from dataclasses import dataclass, field

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer


def pcm_tone(seconds: float, sample_rate: int = 24_000) -> bytes:
    return b"\x10\x00" * int(seconds * sample_rate)


def wav_bytes(seconds: float, sample_rate: int = 24_000) -> bytes:
    buf = io.BytesIO()
    with wave.open(buf, "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(sample_rate)
        w.writeframes(pcm_tone(seconds, sample_rate))
    return buf.getvalue()


@dataclass
class FakePlotweaver:
    """A local stand-in for the parts of the Plotweaver API the services call."""

    requests: list[dict] = field(default_factory=list)
    ws_messages: list[object] = field(default_factory=list)
    ws_query: dict = field(default_factory=dict)
    ws_script: list[dict] = field(default_factory=list)
    ws_connections: int = 0
    ws_audio: list[int] = field(default_factory=list)
    tts_status: int = 200
    retry_after: str | None = None
    wav_sample_rate: int = 24_000

    def app(self) -> web.Application:
        app = web.Application()
        app.router.add_post("/v1/speech/stream", self.speech_stream)
        app.router.add_post("/v1/speech", self.speech)
        app.router.add_get("/v1/transcriptions/stream", self.transcription_stream)
        return app

    def _error(self, status: int) -> web.Response:
        detail = (
            {"code": "rate_limit_exceeded", "message": "slow down"} if status == 429 else "bad key"
        )
        headers = {"X-Request-ID": "req-err"}
        if self.retry_after is not None:
            headers["Retry-After"] = self.retry_after
        return web.json_response({"detail": detail}, status=status, headers=headers)

    async def _record(self, request: web.Request) -> None:
        self.requests.append(
            {
                "path": request.path,
                "key": request.headers.get("X-API-Key"),
                "json": await request.json(),
            }
        )

    async def speech_stream(self, request: web.Request) -> web.StreamResponse:
        await self._record(request)
        if self.tts_status != 200:
            return self._error(self.tts_status)
        resp = web.StreamResponse(headers={"X-Request-ID": "req-stream"})
        await resp.prepare(request)
        for _ in range(5):
            await resp.write(pcm_tone(0.1))
        await resp.write_eof()
        return resp

    async def speech(self, request: web.Request) -> web.Response:
        await self._record(request)
        if self.tts_status != 200:
            return self._error(self.tts_status)
        return web.Response(body=wav_bytes(0.5, self.wav_sample_rate), content_type="audio/wav")

    async def transcription_stream(self, request: web.Request) -> web.WebSocketResponse:
        self.ws_connections += 1
        self.ws_query = dict(request.query)
        self.requests.append({"path": request.path, "key": request.headers.get("X-API-Key")})
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        script = self.ws_script
        audio_bytes = 0
        self.ws_audio.append(0)
        index = len(self.ws_audio) - 1

        async def send_all(events: list[dict]) -> bool:
            for event in events:
                await ws.send_str(json.dumps(event))
                if event.get("event") in ("error", "closed"):
                    await ws.close()
                    return True
            return False

        async for msg in ws:
            if msg.type == aiohttp.WSMsgType.BINARY:
                audio_bytes += len(msg.data)
                self.ws_audio[index] = audio_bytes
                self.ws_messages.append(("audio", len(msg.data)))
                if (
                    script
                    and script[0].get("after_audio")
                    and audio_bytes >= script[0]["after_audio"]
                ):
                    if await send_all(script.pop(0)["send"]):
                        return ws
            elif msg.type == aiohttp.WSMsgType.TEXT:
                data = json.loads(msg.data)
                self.ws_messages.append(data)
                if data.get("event") == "end" and script and not script[0].get("after_audio"):
                    if await send_all(script.pop(0)["send"]):
                        return ws
        return ws


@pytest.fixture
async def fake() -> AsyncIterator[tuple[FakePlotweaver, str, aiohttp.ClientSession]]:
    state = FakePlotweaver()
    server = TestServer(state.app())
    await server.start_server()
    async with aiohttp.ClientSession() as session:
        yield state, str(server.make_url("/v1")), session
    await server.close()
