"""Plotweaver speech-to-text and text-to-speech for Pipecat.

Yoruba, Hausa, Igbo, Nigerian Pidgin, Nigerian English and more African
languages, on Plotweaver's STORM models.
"""

from ._api import NIGERIAN_LANGUAGES
from .stt import PlotweaverSTTService, PlotweaverSTTSettings
from .tts import PlotweaverHttpTTSService, PlotweaverTTSSettings

__version__ = "0.1.0"

__all__ = [
    "NIGERIAN_LANGUAGES",
    "PlotweaverHttpTTSService",
    "PlotweaverSTTService",
    "PlotweaverSTTSettings",
    "PlotweaverTTSSettings",
    "__version__",
]
