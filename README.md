# pipecat-plotweaver

[![PyPI](https://img.shields.io/pypi/v/pipecat-plotweaver)](https://pypi.org/project/pipecat-plotweaver/)
[![Python](https://img.shields.io/pypi/pyversions/pipecat-plotweaver)](https://pypi.org/project/pipecat-plotweaver/)
[![CI](https://github.com/sholajegede/pipecat-plotweaver/actions/workflows/ci.yml/badge.svg)](https://github.com/sholajegede/pipecat-plotweaver/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](https://github.com/sholajegede/pipecat-plotweaver/blob/main/LICENSE)

[Plotweaver](https://www.plotweaver.app) speech-to-text and text-to-speech for [Pipecat](https://github.com/pipecat-ai/pipecat).

With it, a Pipecat voice agent can hear and speak Yoruba, Hausa, Igbo, Nigerian Pidgin and Nigerian English, including speech that switches between them mid-sentence, and speak 86 languages in total. It runs on Plotweaver's STORM models: STORM ASR 2.0 for listening and STORM v1.5 / Gust for speaking.

Most speech models treat African languages and code-switching as edge cases. A caller in Lagos who says "Ẹ kú àárọ̀, I want to check my balance" gets a broken transcript, and the agent answers with an English voice reading Yoruba badly. Plotweaver is built for that caller. This package gives Pipecat a `PlotweaverSTTService` and a `PlotweaverHttpTTSService` that drop into any pipeline, including phone pipelines on Twilio.

> Community integration. Not maintained by Pipecat or Plotweaver. Tested with Pipecat v1.18.0.

## How it fits

![How the services fit into a Pipecat pipeline: the caller's audio comes in through the transport to PlotweaverSTTService, which streams it to Plotweaver's real-time transcription; the LLM's reply goes sentence by sentence to PlotweaverHttpTTSService, which streams Plotweaver's speech back to the caller.](https://raw.githubusercontent.com/sholajegede/pipecat-plotweaver/main/docs/architecture.png)

- **`PlotweaverSTTService`** streams the caller's audio to Plotweaver's real-time endpoint in frames of at least 40 ms, at the pipeline's sample rate (8 to 48 kHz, so 8 kHz phone audio works as is). Plotweaver sends interim text about every 0.4 s and ends each sentence on a pause, so final transcripts are pushed as finalized. When local VAD hears the caller stop, the service asks Plotweaver to finish the sentence straight away. Each transcript's `result` carries the languages heard, so a caller mixing Hausa and English shows `["ha", "en"]`.
- **`PlotweaverHttpTTSService`** sends each sentence of the reply as its own request. In the five Nigerian languages the audio streams back as it is generated, with the first audio in about a tenth of a second on STORM Gust. Other African languages come back as one file per sentence. Pipecat resamples the audio to the pipeline's output rate, 8 kHz on a phone line.

## Install

```bash
uv add pipecat-plotweaver
```

or `pip install pipecat-plotweaver`. Needs Python 3.11 or later and Pipecat 1.18 or later.

Create an API key in the [Plotweaver app](https://app.plotweaver.app) under API keys and set it:

```bash
export PLOTWEAVER_API_KEY=pw_live_...
```

## Use it in a pipeline

```python
import os

import aiohttp

from pipecat.pipeline.pipeline import Pipeline
from pipecat.transcriptions.language import Language
from pipecat_plotweaver import PlotweaverHttpTTSService, PlotweaverSTTService

async with aiohttp.ClientSession() as session:
    stt = PlotweaverSTTService(api_key=os.environ["PLOTWEAVER_API_KEY"])
    tts = PlotweaverHttpTTSService(
        api_key=os.environ["PLOTWEAVER_API_KEY"],
        aiohttp_session=session,
        settings=PlotweaverHttpTTSService.Settings(language=Language.HA, voice="maryam"),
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
```

Tell the LLM to write Hausa with its hooked letters (ɓ, ɗ, ƙ), Yoruba with full tone marks and dotted letters, and Igbo with its dotted letters. The voice reads exactly what it is given.

## Run the example

[`examples/hausa_phone_agent.py`](https://github.com/sholajegede/pipecat-plotweaver/blob/main/examples/hausa_phone_agent.py) is a pharmacy phone line that answers in Hausa. It transcribes in Plotweaver's medical mode, so drug names and prescription short forms come back correctly, and it refuses to suggest doses.

```bash
git clone https://github.com/sholajegede/pipecat-plotweaver.git
cd pipecat-plotweaver
uv sync --extra examples
cp .env.example .env   # add PLOTWEAVER_API_KEY and OPENAI_API_KEY
uv run examples/hausa_phone_agent.py
```

Open http://localhost:7860 and talk to it in your browser. To answer a real phone number, point a Twilio number at an ngrok tunnel to port 7860 and run `uv run examples/hausa_phone_agent.py -t twilio -x your-subdomain.ngrok.io`.

[`examples/smoke_test.py`](https://github.com/sholajegede/pipecat-plotweaver/blob/main/examples/smoke_test.py) checks your key with only `PLOTWEAVER_API_KEY`: it speaks a Hausa sentence through the TTS service to a WAV file and transcribes it back through the STT service.

## Speech-to-text settings

Pass them as `settings=PlotweaverSTTService.Settings(...)`, or change them mid-call with an `STTUpdateSettingsFrame`.

| Setting       | Default   | What it does                                                                                                                                                                         |
| ------------- | --------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `language`    | detected  | Optional. Plotweaver detects yo, ha, ig, pcm and en itself.                                                                                                                          |
| `endpoint_ms` | `700`     | Pause that ends a sentence, 200 to 5000 ms. Lower answers faster; higher lets slow speakers pause.                                                                                   |
| `domain`      | `None`    | `"medical"` adds drug names, Nigerian brands, lab tests and prescription short forms.                                                                                                |
| `format`      | `"smart"` | `"smart"` writes numbers, money, dates and phone numbers as digits (`₦20,000`, `250 mg`). `"verbatim"` writes them as said.                                                          |
| `keyterms`    | `[]`      | Words the audio may contain: product, brand, place or medicine names. Add how a term is said with `"Lonart\|lo nat"` or `{"term": "Lonart", "sounds_like": ["lo nat"]}`.            |

Word lists, domain and format apply to the next sentence on the open stream. A new language or endpoint reconnects. The constructor also takes `sample_rate` (defaults to the pipeline's) and `ttfs_p99_latency`, the time from end of speech to final transcript that Pipecat's turn strategies use; measure it for your deployment.

## Text-to-speech settings

Pass them as `settings=PlotweaverHttpTTSService.Settings(...)`, or change them mid-call with a `TTSUpdateSettingsFrame`.

| Setting     | Default          | What it does                                                                                                                                       |
| ----------- | ---------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- |
| `language`  | `"yo"`           | A Pipecat `Language` (`Language.HA`) or a code (`"pcm"`, `"sw"`). Pidgin has no `Language` member, so use `"pcm"`.                                 |
| `voice`     | language default | A voice id (`"maryam"`), its name, or a cloned voice id. Every built-in Nigerian voice speaks all five Nigerian languages.                          |
| `model`     | auto             | Pin `"storm-v1"`, `"storm-gust"`, `"storm-v3"` or `"storm-ensemble"`. See Plotweaver's [model list](https://app.plotweaver.app/docs#services-at-a-glance). |
| `mode`      | `None`           | `"speed"` for the lowest latency, `"quality"` for the most natural voice. Nigerian languages only.                                                 |
| `normalize` | `True`           | Reads currency, numbers, units and dates as words (`₦5.75 million` becomes "five point seven five million naira").                                 |
| `fast`      | `False`          | Skip quality retries on whole-file languages for lower latency.                                                                                    |

Default voices: `aderonke` (Yoruba), `maryam` (Hausa), `chinwe` (Igbo), `ufuoma` (Pidgin), `bisola` (Nigerian English). The full list is at `GET https://api.plotweaver.app/v1/voices`.

## What to know before production

- **Keys stay on the server.** The pipeline runs server-side, so the key never reaches the caller.
- **Limits.** One account holds up to 8 real-time transcription connections and 12 speech streams at once. Requests per minute depend on your plan. Over a limit, Plotweaver answers 429 with `Retry-After` (or `retry_after_s` on a stream); the services wait that long, up to 30 seconds, before retrying.
- **Billing.** Transcription is billed per second of audio sent. Pipecat keeps the stream alive with silence after 20 seconds without audio, and that silence is billed too. Streaming speech bills the whole sentence once audio has started, even if the caller interrupts.
- **Long calls.** A transcription stream carries up to 30 minutes of audio. The service reconnects when Plotweaver ends a stream and on dropped connections. When Plotweaver's side drops (502 or 504), it resends the audio after the last finished sentence, as Plotweaver's docs ask, so the caller's half-finished sentence is not lost. An invalid key or an unpaid account stops the service with an error instead of retrying.
- **Real-time languages.** Streaming in both directions covers the five Nigerian languages. Other languages work for speech as whole files.

## Development

```bash
uv sync --extra dev
uv run pytest
uv run ruff check .
uv run mypy
```

The tests run each service in a Pipecat pipeline against a local fake of the Plotweaver API, so they need no key. CI runs the same checks on Python 3.11 to 3.13. Changes are listed in [CHANGELOG.md](https://github.com/sholajegede/pipecat-plotweaver/blob/main/CHANGELOG.md).

## License

Apache-2.0
