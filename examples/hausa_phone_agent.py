"""A Hausa pharmacy phone line: Plotweaver hears and speaks, OpenAI writes the replies.

Plotweaver transcribes in its medical mode, so drug names and prescription short
forms come back correctly, and answers in a native Hausa voice.

Run in the browser (open http://localhost:7860)::

    python examples/hausa_phone_agent.py

Run on a Twilio number, behind an ngrok tunnel to port 7860::

    python examples/hausa_phone_agent.py -t twilio -x your-subdomain.ngrok.io

Needs PLOTWEAVER_API_KEY and OPENAI_API_KEY.
"""

import os

import aiohttp
from dotenv import load_dotenv
from loguru import logger
from pipecat.audio.vad.silero import SileroVADAnalyzer
from pipecat.frames.frames import LLMRunFrame
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import (
    LLMContextAggregatorPair,
    LLMUserAggregatorParams,
)
from pipecat.runner.types import RunnerArguments
from pipecat.runner.utils import create_transport
from pipecat.services.openai.llm import OpenAILLMService
from pipecat.transcriptions.language import Language
from pipecat.transports.base_transport import BaseTransport, TransportParams
from pipecat.transports.websocket.fastapi import FastAPIWebsocketParams
from pipecat.workers.runner import WorkerRunner

from pipecat_plotweaver import PlotweaverHttpTTSService, PlotweaverSTTService

load_dotenv(override=True)

INSTRUCTIONS = """You answer phone calls for a pharmacy. Speak Hausa, and switch to the
caller's language if they use Nigerian English or Pidgin. Keep each reply to one or two
short sentences. Write Hausa with its hooked letters (ɓ, ɗ, ƙ), because the voice reads
exactly what you write. You can say whether a medicine is usually in stock and repeat
what the label says, but never suggest a dose of your own: for anything about dosing,
side effects or children, tell the caller to speak to the pharmacist."""

transport_params = {
    "webrtc": lambda: TransportParams(audio_in_enabled=True, audio_out_enabled=True),
    "twilio": lambda: FastAPIWebsocketParams(audio_in_enabled=True, audio_out_enabled=True),
}


async def run_bot(transport: BaseTransport, runner_args: RunnerArguments):
    """Run the pharmacy line for one call."""
    async with aiohttp.ClientSession() as session:
        stt = PlotweaverSTTService(
            api_key=os.environ["PLOTWEAVER_API_KEY"],
            settings=PlotweaverSTTService.Settings(domain="medical", endpoint_ms=600),
        )
        tts = PlotweaverHttpTTSService(
            api_key=os.environ["PLOTWEAVER_API_KEY"],
            aiohttp_session=session,
            settings=PlotweaverHttpTTSService.Settings(
                language=Language.HA, voice="maryam", mode="speed"
            ),
        )
        llm = OpenAILLMService(
            api_key=os.environ["OPENAI_API_KEY"],
            settings=OpenAILLMService.Settings(
                model=os.getenv("LLM_MODEL", "gpt-4.1-mini"), system_instruction=INSTRUCTIONS
            ),
        )

        context = LLMContext()
        user_aggregator, assistant_aggregator = LLMContextAggregatorPair(
            context, user_params=LLMUserAggregatorParams(vad_analyzer=SileroVADAnalyzer())
        )
        pipeline = Pipeline(
            [
                transport.input(),
                stt,
                user_aggregator,
                llm,
                tts,
                transport.output(),
                assistant_aggregator,
            ]
        )
        worker = PipelineWorker(
            pipeline, params=PipelineParams(enable_metrics=True, enable_usage_metrics=True)
        )
        runner = WorkerRunner(handle_sigint=runner_args.handle_sigint)
        await runner.add_workers(worker)

        @transport.event_handler("on_client_connected")
        async def on_client_connected(transport, client):
            logger.info("Caller connected")
            context.add_message(
                {
                    "role": "developer",
                    "content": "Greet the caller in Hausa and ask how you can help.",
                }
            )
            await worker.queue_frames([LLMRunFrame()])

        @transport.event_handler("on_client_disconnected")
        async def on_client_disconnected(transport, client):
            logger.info("Caller hung up")
            await runner.cancel()

        await runner.run()


async def bot(runner_args: RunnerArguments):
    """Entry point for the Pipecat runner."""
    transport = await create_transport(runner_args, transport_params)
    await run_bot(transport, runner_args)


if __name__ == "__main__":
    from pipecat.runner.run import main

    main()
