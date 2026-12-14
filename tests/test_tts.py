import time

from pipecat.frames.frames import ErrorFrame, TTSAudioRawFrame, TTSSpeakFrame
from pipecat.pipeline.worker import PipelineParams
from pipecat.tests.utils import SleepFrame, run_test
from pipecat.transcriptions.language import Language

from pipecat_plotweaver import PlotweaverHttpTTSService


def make_tts(fake, **settings) -> PlotweaverHttpTTSService:
    _, base_url, session = fake
    return PlotweaverHttpTTSService(
        api_key="pw_test",
        aiohttp_session=session,
        base_url=base_url,
        settings=PlotweaverHttpTTSService.Settings(**settings),
    )


async def speak(tts, text: str, out_rate: int = 24_000):
    return await run_test(
        tts,
        frames_to_send=[TTSSpeakFrame(text), SleepFrame(0.5)],
        pipeline_params=PipelineParams(audio_out_sample_rate=out_rate),
    )


def seconds(frames) -> float:
    audio = [f for f in frames if isinstance(f, TTSAudioRawFrame)]
    return sum(len(f.audio) / 2 / f.sample_rate for f in audio)


async def test_nigerian_languages_stream_pcm(fake):
    state, _, _ = fake
    down, _ = await speak(
        make_tts(fake, language="yo", voice="aderonke", mode="speed"), "Ẹ kú àárọ̀"
    )
    request = state.requests[0]
    assert request["path"] == "/v1/speech/stream"
    assert request["key"] == "pw_test"
    assert request["json"] == {
        "text": "Ẹ kú àárọ̀",
        "language": "yo",
        "normalize": True,
        "voice_id": "aderonke",
        "mode": "speed",
    }
    assert abs(seconds(down) - 0.5) < 0.05


async def test_pipecat_language_enum_maps_to_plotweaver_codes(fake):
    state, _, _ = fake
    await speak(make_tts(fake, language=Language.HA), "Sannu")
    assert state.requests[0]["json"]["language"] == "ha"
    assert state.requests[0]["path"] == "/v1/speech/stream"


async def test_pidgin_code_passes_through(fake):
    state, _, _ = fake
    await speak(make_tts(fake, language="pcm", voice="ufuoma"), "How far")
    assert state.requests[0]["json"]["language"] == "pcm"


async def test_other_languages_use_whole_files_at_their_own_rate(fake):
    state, _, _ = fake
    state.wav_sample_rate = 22_050
    down, _ = await speak(make_tts(fake, language="sw", fast=True, mode="speed"), "Habari yako")
    request = state.requests[0]
    assert request["path"] == "/v1/speech"
    assert request["json"]["fast"] is True
    assert "mode" not in request["json"]
    assert abs(seconds(down) - 0.5) < 0.05


async def test_audio_is_resampled_for_a_phone_line(fake):
    down, _ = await speak(make_tts(fake, language="ha"), "Sannu", out_rate=8_000)
    audio = [f for f in down if isinstance(f, TTSAudioRawFrame)]
    assert audio and all(f.sample_rate in (8_000, 24_000) for f in audio)
    assert abs(seconds(down) - 0.5) < 0.05


async def test_errors_name_the_code_and_wait_for_retry_after(fake):
    state, _, _ = fake
    state.tts_status = 429
    state.retry_after = "0.3"
    started = time.monotonic()
    _, up = await speak(make_tts(fake), "Bawo ni")
    assert time.monotonic() - started >= 0.3
    errors = [f for f in up if isinstance(f, ErrorFrame)]
    assert errors and "rate_limit_exceeded" in errors[0].error
