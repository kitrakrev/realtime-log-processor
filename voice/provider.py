"""Voice provider abstraction with auto-detection and fallback."""

from __future__ import annotations

import abc
import logging
import os
from typing import Any

logger = logging.getLogger(__name__)

VOICE_PROVIDER = os.getenv("VOICE_PROVIDER", "auto")


class BaseVoiceProvider(abc.ABC):
    """Interface for voice transcription providers."""

    @abc.abstractmethod
    def transcribe_bytes(self, audio: bytes, sample_rate: int = 16000) -> dict[str, Any]:
        """Transcribe raw audio bytes.

        Returns:
            Dict with keys: text, duration_seconds, confidence, language.
        """

    @abc.abstractmethod
    def transcribe_file(self, path: str) -> dict[str, Any]:
        """Transcribe an audio file.

        Returns:
            Dict with keys: text, duration_seconds, confidence, language.
        """


class MLXWhisperProvider(BaseVoiceProvider):
    """Local transcription provider using MLX Whisper on Apple Silicon."""

    def __init__(self) -> None:
        try:
            import mlx.core  # noqa: F401
            import mlx_whisper  # noqa: F401
        except ImportError as exc:
            raise RuntimeError(
                "mlx-whisper is not installed. Install with: pip install mlx-whisper"
            ) from exc
        self._model_name = os.getenv("MLX_WHISPER_MODEL", "mlx-community/whisper-tiny")

    def transcribe_bytes(self, audio: bytes, sample_rate: int = 16000) -> dict[str, Any]:
        """Transcribe raw audio bytes with MLX Whisper."""
        import tempfile

        with tempfile.NamedTemporaryFile(suffix=".wav", delete=True) as tmp:
            tmp.write(audio)
            tmp.flush()
            return self.transcribe_file(tmp.name)

    def transcribe_file(self, path: str) -> dict[str, Any]:
        """Transcribe an audio file with MLX Whisper."""
        import mlx_whisper

        result = mlx_whisper.transcribe(path, path_or_hf_repo=self._model_name)
        segments = result.get("segments", [])
        duration = segments[-1]["end"] if segments else 0.0
        avg_confidence = (
            sum(s.get("avg_logprob", 0.0) for s in segments) / len(segments) if segments else 0.0
        )
        return {
            "text": result.get("text", "").strip(),
            "duration_seconds": duration,
            "confidence": round(min(max(avg_confidence + 1.0, 0.0), 1.0), 4),
            "language": result.get("language"),
        }


class OpenAIWhisperProvider(BaseVoiceProvider):
    """Transcription provider using the OpenAI Whisper API."""

    def __init__(self) -> None:
        self._api_key = os.getenv("OPENAI_API_KEY")
        if not self._api_key:
            raise RuntimeError("OPENAI_API_KEY environment variable is required")
        self._model = os.getenv("OPENAI_WHISPER_MODEL", "whisper-1")

    def transcribe_bytes(self, audio: bytes, sample_rate: int = 16000) -> dict[str, Any]:
        """Transcribe raw audio bytes via OpenAI API."""
        import tempfile

        with tempfile.NamedTemporaryFile(suffix=".wav", delete=True) as tmp:
            tmp.write(audio)
            tmp.flush()
            return self.transcribe_file(tmp.name)

    def transcribe_file(self, path: str) -> dict[str, Any]:
        """Transcribe an audio file via OpenAI API."""
        import openai

        client = openai.OpenAI(api_key=self._api_key)
        with open(path, "rb") as f:
            response = client.audio.transcriptions.create(
                model=self._model,
                file=f,
                response_format="verbose_json",
            )
        return {
            "text": response.text.strip(),
            "duration_seconds": getattr(response, "duration", 0.0),
            "confidence": 1.0,
            "language": getattr(response, "language", None),
        }


def _mlx_available() -> bool:
    """Check whether mlx.core is importable (Apple Silicon with MLX)."""
    try:
        import mlx.core  # noqa: F401

        return True
    except ImportError:
        return False


def get_provider(mode: str | None = None) -> BaseVoiceProvider:
    """Return a voice provider based on the requested mode.

    Args:
        mode: One of ``"local"``, ``"api"``, or ``"auto"``.  Defaults to the
              ``VOICE_PROVIDER`` environment variable (``"auto"``).

    Returns:
        An instance of :class:`BaseVoiceProvider`.
    """
    mode = (mode or VOICE_PROVIDER).lower()

    if mode == "local":
        return MLXWhisperProvider()
    if mode == "api":
        return OpenAIWhisperProvider()

    # auto: prefer local MLX when available, fall back to OpenAI API
    if _mlx_available():
        logger.info("Auto-detected MLX support; using MLXWhisperProvider")
        return MLXWhisperProvider()

    logger.info("MLX not available; falling back to OpenAIWhisperProvider")
    return OpenAIWhisperProvider()
