"""Tests for the voice transcriber."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from voice.provider import BaseVoiceProvider
from voice.transcriber import Transcriber, TranscriptionResult


class FakeProvider(BaseVoiceProvider):
    """Deterministic fake provider for testing."""

    def __init__(self, text: str = "hello world", duration: float = 1.5) -> None:
        self._text = text
        self._duration = duration

    def transcribe_bytes(self, audio: bytes, sample_rate: int = 16000) -> dict:
        return {
            "text": self._text,
            "duration_seconds": self._duration,
            "confidence": 0.95,
            "language": "en",
        }

    def transcribe_file(self, path: str) -> dict:
        return {
            "text": self._text,
            "duration_seconds": self._duration,
            "confidence": 0.95,
            "language": "en",
        }


@pytest.fixture
def transcriber() -> Transcriber:
    return Transcriber(provider=FakeProvider())


async def test_transcribe_bytes(transcriber: Transcriber) -> None:
    result = await transcriber.transcribe_bytes(b"\x00" * 100)
    assert isinstance(result, TranscriptionResult)
    assert result.text == "hello world"
    assert result.duration_seconds == 1.5
    assert result.confidence == 0.95
    assert result.language == "en"


async def test_transcribe_file(transcriber: Transcriber, tmp_path) -> None:
    audio_file = tmp_path / "test.wav"
    audio_file.write_bytes(b"\x00" * 100)
    result = await transcriber.transcribe_file(str(audio_file))
    assert isinstance(result, TranscriptionResult)
    assert result.text == "hello world"


async def test_transcribe_file_not_found(transcriber: Transcriber) -> None:
    with pytest.raises(FileNotFoundError):
        await transcriber.transcribe_file("/nonexistent/audio.wav")


async def test_custom_provider_used() -> None:
    mock_provider = MagicMock(spec=BaseVoiceProvider)
    mock_provider.transcribe_bytes.return_value = {
        "text": "custom",
        "duration_seconds": 2.0,
        "confidence": 0.8,
    }
    t = Transcriber(provider=mock_provider)
    result = await t.transcribe_bytes(b"\x00" * 50)
    assert result.text == "custom"
    mock_provider.transcribe_bytes.assert_called_once()
