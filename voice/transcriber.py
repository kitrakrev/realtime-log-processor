"""Audio transcription service for voice log messages."""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from pathlib import Path

from voice.provider import BaseVoiceProvider, get_provider

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class TranscriptionResult:
    """Result of an audio transcription."""

    text: str
    duration_seconds: float
    confidence: float
    language: str | None = None


class Transcriber:
    """Transcribe audio bytes or files using a pluggable voice provider.

    Example::

        transcriber = Transcriber()
        result = await transcriber.transcribe_file("/tmp/audio.wav")
        print(result.text)
    """

    def __init__(self, provider: BaseVoiceProvider | None = None) -> None:
        self._provider = provider or get_provider()

    async def transcribe_bytes(self, audio: bytes, sample_rate: int = 16000) -> TranscriptionResult:
        """Transcribe raw audio bytes.

        Args:
            audio: Raw audio data (PCM/WAV).
            sample_rate: Sample rate of the audio in Hz.

        Returns:
            A TranscriptionResult with text, duration, and confidence.
        """
        logger.debug("Transcribing %d bytes of audio (sample_rate=%d)", len(audio), sample_rate)
        loop = asyncio.get_running_loop()
        result = await loop.run_in_executor(
            None,
            self._provider.transcribe_bytes,
            audio,
            sample_rate,
        )
        return TranscriptionResult(
            text=result["text"],
            duration_seconds=result["duration_seconds"],
            confidence=result.get("confidence", 0.0),
            language=result.get("language"),
        )

    async def transcribe_file(self, path: str | Path) -> TranscriptionResult:
        """Transcribe an audio file.

        Args:
            path: Path to a WAV/MP3/FLAC audio file.

        Returns:
            A TranscriptionResult with text, duration, and confidence.
        """
        path = Path(path)
        if not path.exists():
            raise FileNotFoundError(f"Audio file not found: {path}")
        logger.debug("Transcribing file: %s", path)
        loop = asyncio.get_running_loop()
        result = await loop.run_in_executor(
            None,
            self._provider.transcribe_file,
            str(path),
        )
        return TranscriptionResult(
            text=result["text"],
            duration_seconds=result["duration_seconds"],
            confidence=result.get("confidence", 0.0),
            language=result.get("language"),
        )
