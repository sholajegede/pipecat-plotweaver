# Changelog

## 0.1.0

First release. Tested with Pipecat v1.18.0.

- `PlotweaverSTTService`: real-time transcription over Plotweaver's WebSocket in Yoruba, Hausa, Igbo, Nigerian Pidgin and Nigerian English, with interim and finalized transcripts, the languages heard, word lists with pronunciation hints, the medical domain and smart or verbatim formatting. Verifies TLS with the system's certificates, or certifi's where there are none (python.org Python on macOS). Finishes the sentence when local VAD hears the user stop, reconnects when Plotweaver ends a stream, resends unfinished audio after a dropped connection, waits for `retry_after_s` when Plotweaver is busy, and stops on an invalid key.
- `PlotweaverHttpTTSService`: streamed speech in the five Nigerian languages and whole-file speech in the other languages, resampled to the pipeline's output rate, with voice, model, mode and number reading settings.
- `examples/hausa_phone_agent.py`: a Hausa pharmacy line that runs in the browser or on a Twilio number.
