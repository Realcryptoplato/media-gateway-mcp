"""Independent offline discovery and audio-transport fixture for the public demo."""
from __future__ import annotations

import hashlib
import io
import wave
from typing import Iterable

FIXTURE_ID = "silent_pcm_demo"
SAMPLE_RATE = 16000
FIXTURE_FRAMES = 8000  # 0.5 seconds of silence, no real voice or music.


def capabilities(enabled_adapters: Iterable[str]) -> dict:
    """Describe the launcher's already-selected adapters, never probe providers."""
    active = frozenset(enabled_adapters)
    return {
        "contract": "offline-demo-discovery-v1",
        "production": False,
        "default_adapter": "synthetic_storyboard",
        "adapters": [
            {"id": "synthetic_storyboard",
             "status": "enabled" if "synthetic_storyboard" in active else "disabled_by_launcher",
             "description": "Original geometric SVG and descriptive JSON; no audio.",
             "aspect_options": ["landscape", "portrait"]},
            {"id": "synthetic_motion",
             "status": "enabled" if "synthetic_motion" in active else "disabled_by_launcher",
             "description": "Fixed 2.5-second silent procedural H.264 clip, 60 frames; not model-generated.",
             "requirements": "Trusted launcher must explicitly enable local FFmpeg motion.",
             "audio": False}
        ],
        "features": {
            "voice_catalog": "fixture_only",
            "audio_audition": "fixture_only",
            "voice_synthesis": "unavailable",
            "cloud_provider": "unavailable",
            "model_generated_video": "unavailable",
            "music_generation": "unavailable",
            "ambient_audio_generation": "unavailable",
            "publishing": "unavailable",
        },
        "provider_calls": 0,
        "note": "This is an offline reference demo, not production or provider entitlement. A visible schema does not enable a disabled adapter."
    }


def silence_fixture() -> bytes:
    """Fixed original PCM16 silence solely for testing MCP audio transport."""
    buffer = io.BytesIO()
    with wave.open(buffer, "wb") as wav:
        wav.setnchannels(1)
        wav.setsampwidth(2)
        wav.setframerate(SAMPLE_RATE)
        wav.writeframes(b"\x00\x00" * FIXTURE_FRAMES)
    return buffer.getvalue()


def _fixture_metadata(data: bytes) -> dict:
    return {
        "sample_id": FIXTURE_ID,
        "label": "Synthetic silence transport fixture",
        "kind": "synthetic_transport_fixture",
        "description": "Fixed silence. Not a voice, recording, TTS output or musical sample.",
        "audition_ready": False,
        "mime_type": "audio/wav",
        "duration_seconds": FIXTURE_FRAMES / SAMPLE_RATE,
        "sample_rate_hz": SAMPLE_RATE,
        "channels": 1,
        "bytes": len(data),
        "sha256": hashlib.sha256(data).hexdigest(),
        "provider_calls": 0,
        "cost": "none; offline fixture"
    }


def fixture_catalog() -> dict:
    """One explicit public generic fixture, no actual voice catalog or TTS."""
    return {
        "contract": "offline-demo-voice-fixture-v1",
        "voice_synthesis": "unavailable",
        "actual_voice_count": 0,
        "fixture_count": 1,
        "samples": [_fixture_metadata(silence_fixture())],
        "note": "This generic fixture is identical for all demo callers and contains no tenant data. AudioContent playback depends on the client. No actual auditions are available."
    }


def fetch_fixture(sample_id: str) -> tuple[dict, bytes]:
    """Only the fixed public fixture ID; no filesystem paths or custom text."""
    if sample_id != FIXTURE_ID:
        raise ValueError("unknown synthetic demo fixture")
    data = silence_fixture()
    return _fixture_metadata(data), data
