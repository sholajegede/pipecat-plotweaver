import time

import pytest
from pipecat.frames.frames import (
    ErrorFrame,
    InputAudioRawFrame,
    InterimTranscriptionFrame,
    TranscriptionFrame,
    VADUserStoppedSpeakingFrame,
)
from pipecat.tests.utils import SleepFrame, run_test
from pipecat.transcriptions.language import Language

from pipecat_plotweaver import PlotweaverSTTService

SR = 16_000
MIN_SEND = int(SR * 0.04) * 2


def audio(seconds: float) -> list[InputAudioRawFrame]:
    """Audio in 20 ms frames, as a transport sends it."""
    frame = b"\x00\x00" * (SR // 50)
    return [
        InputAudioRawFrame(audio=frame, sample_rate=SR, num_channels=1)
        for _ in range(int(seconds * 50))
    ]


def make_stt(fake, **kwargs) -> PlotweaverSTTService:
    _, base_url, _ = fake
    return PlotweaverSTTService(api_key="pw_test", base_url=base_url, **kwargs)


def of_type(frames, kind):
    return [f for f in frames if isinstance(f, kind)]


async def test_partial_and_final_with_languages_heard(fake):
    state, _, _ = fake
    state.ws_script = [
        {
            "after_audio": 3200,
            "send": [
                {"event": "speech_started", "utterance_id": 1, "start_s": 0.1},
                {"event": "partial", "text": "Ẹ kú", "utterance_id": 1},
            ],
        },
        {
            "send": [
                {
                    "event": "final",
                    "text": "Ẹ kú àárọ̀ everyone",
                    "utterance_id": 1,
                    "end_s": 0.9,
                    "language": "yo",
                    "languages": ["yo", "en"],
                }
            ],
        },
    ]
    stt = make_stt(fake, settings=PlotweaverSTTService.Settings(endpoint_ms=500, domain="medical"))
    down, _ = await run_test(
        stt,
        frames_to_send=[
            *audio(0.5),
            SleepFrame(0.2),
            VADUserStoppedSpeakingFrame(),
            SleepFrame(0.3),
        ],
    )
    interim = of_type(down, InterimTranscriptionFrame)
    final = of_type(down, TranscriptionFrame)
    assert interim and interim[0].text == "Ẹ kú"
    assert len(final) == 1
    assert final[0].text == "Ẹ kú àárọ̀ everyone"
    assert final[0].language == Language.YO
    assert final[0].finalized is True
    assert final[0].result["languages"] == ["yo", "en"]
    assert state.ws_query == {
        "sample_rate": "16000",
        "encoding": "pcm_s16le",
        "endpoint_ms": "500",
        "format": "smart",
        "domain": "medical",
    }
    assert state.requests[0]["key"] == "pw_test"
    assert {"event": "end"} in state.ws_messages


async def test_audio_is_sent_in_frames_of_at_least_40ms(fake):
    state, _, _ = fake
    await run_test(make_stt(fake), frames_to_send=[*audio(0.5), SleepFrame(0.2)])
    sizes = [n for kind, n in (m for m in state.ws_messages if isinstance(m, tuple))]
    assert sizes and all(n >= MIN_SEND for n in sizes)


async def test_keyterms_with_pronunciations_go_in_a_configure_event(fake):
    state, _, _ = fake
    hint = {"term": "Lonart", "sounds_like": ["lo nat"]}
    settings = PlotweaverSTTService.Settings(keyterms=["Coartem|ko atem", hint])
    await run_test(make_stt(fake, settings=settings), frames_to_send=[*audio(0.2), SleepFrame(0.1)])
    configure = next(
        m for m in state.ws_messages if isinstance(m, dict) and m["event"] == "configure"
    )
    assert configure["keyterms"] == ["Coartem|ko atem", hint]
    assert configure["format"] == "smart"


async def test_reconnects_when_plotweaver_ends_an_idle_stream(fake):
    state, _, _ = fake
    state.ws_script = [
        {"after_audio": 3200, "send": [{"event": "error", "status": 408, "detail": "idle"}]}
    ]
    await run_test(
        make_stt(fake), frames_to_send=[*audio(0.3), SleepFrame(0.5), *audio(0.3), SleepFrame(0.3)]
    )
    assert state.ws_connections == 2


async def test_resends_audio_after_the_last_final_when_the_connection_drops(fake):
    state, _, _ = fake
    state.ws_script = [
        {
            "after_audio": MIN_SEND * 4,
            "send": [{"event": "final", "text": "Bawo ni", "end_s": 0.16}],
        },
        {
            "after_audio": MIN_SEND * 6,
            "send": [{"event": "error", "status": 502, "detail": "dropped"}],
        },
    ]
    await run_test(make_stt(fake), frames_to_send=[*audio(0.24), SleepFrame(0.6)])
    assert state.ws_connections == 2
    assert state.ws_audio[0] == MIN_SEND * 6
    assert state.ws_audio[1] == MIN_SEND * 2


async def test_waits_for_retry_after_when_plotweaver_is_busy(fake):
    state, _, _ = fake
    state.ws_script = [
        {"after_audio": 3200, "send": [{"event": "error", "status": 429, "retry_after_s": 0.3}]}
    ]
    started = time.monotonic()

    stt = make_stt(fake)
    reconnected_after: list[float] = []

    @stt.event_handler("on_connected")
    async def on_connected(service):
        if state.ws_connections == 2:
            reconnected_after.append(time.monotonic() - started)

    await run_test(stt, frames_to_send=[*audio(0.3), SleepFrame(0.8)])
    assert reconnected_after and reconnected_after[0] >= 0.3


async def test_auth_error_is_reported_and_not_retried(fake):
    state, _, _ = fake
    state.ws_script = [
        {"after_audio": 3200, "send": [{"event": "error", "status": 401, "detail": "bad key"}]}
    ]
    _, up = await run_test(make_stt(fake), frames_to_send=[*audio(0.3), SleepFrame(0.4)])
    errors = of_type(up, ErrorFrame)
    assert errors and "401" in errors[0].error
    assert state.ws_connections == 1


def test_endpoint_is_validated():
    with pytest.raises(ValueError):
        PlotweaverSTTService(api_key="k", settings=PlotweaverSTTService.Settings(endpoint_ms=100))


def test_language_mapping_covers_real_time_languages_only():
    stt = PlotweaverSTTService(api_key="k")
    assert stt.language_to_service_language(Language.HA) == "ha"
    assert stt.language_to_service_language(Language.EN_NG) == "en"
    assert stt.language_to_service_language(Language.SW) is None
