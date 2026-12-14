"""Speak a Hausa sentence with Plotweaver, then transcribe it back, through Pipecat.

Needs only PLOTWEAVER_API_KEY. Run: python examples/smoke_test.py
"""

import asyncio
import os
import ssl
import wave

import aiohttp
import certifi
from dotenv import load_dotenv
from pipecat.frames.frames import (
    InputAudioRawFrame,
    TranscriptionFrame,
    TTSAudioRawFrame,
    TTSSpeakFrame,
    VADUserStoppedSpeakingFrame,
)
from pipecat.pipeline.worker import PipelineParams
from pipecat.tests.utils import SleepFrame, run_test
from pipecat.transcriptions.language import Language

from pipecat_plotweaver import PlotweaverHttpTTSService, PlotweaverSTTService

TEXT = "Sannu, barka da zuwa. Kuɗin da kuka biya naira dubu biyu ne."
RATE = 24_000


async def main() -> None:
    load_dotenv()
    api_key = os.environ["PLOTWEAVER_API_KEY"]
    # certifi's CA bundle: python.org builds of Python on macOS ship none.
    connector = aiohttp.TCPConnector(ssl=ssl.create_default_context(cafile=certifi.where()))
    async with aiohttp.ClientSession(connector=connector) as session:
        tts = PlotweaverHttpTTSService(
            api_key=api_key,
            aiohttp_session=session,
            settings=PlotweaverHttpTTSService.Settings(language=Language.HA, voice="maryam"),
        )
        down, _ = await run_test(
            tts,
            frames_to_send=[TTSSpeakFrame(TEXT), SleepFrame(8)],
            pipeline_params=PipelineParams(audio_out_sample_rate=RATE),
        )
    audio = b"".join(f.audio for f in down if isinstance(f, TTSAudioRawFrame))
    with wave.open("smoke_test.wav", "wb") as out:
        out.setnchannels(1)
        out.setsampwidth(2)
        out.setframerate(RATE)
        out.writeframes(audio)
    print(f"spoke {len(audio) / 2 / RATE:.1f}s of Hausa to smoke_test.wav")

    step = RATE // 50 * 2
    frames = [
        InputAudioRawFrame(audio=audio[i : i + step], sample_rate=RATE, num_channels=1)
        for i in range(0, len(audio), step)
    ]
    stt = PlotweaverSTTService(api_key=api_key)
    down, _ = await run_test(
        stt,
        frames_to_send=[*frames, SleepFrame(1), VADUserStoppedSpeakingFrame(), SleepFrame(4)],
        pipeline_params=PipelineParams(audio_in_sample_rate=RATE),
        # run_test waits 1s for the pipeline to start by default; the
        # WebSocket handshake to Plotweaver can take longer than that.
        start_timeout=15,
    )
    for frame in down:
        if isinstance(frame, TranscriptionFrame):
            print(f"heard ({frame.result.get('language')}): {frame.text}")


if __name__ == "__main__":
    asyncio.run(main())
