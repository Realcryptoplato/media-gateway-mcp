"""Optional local FFmpeg adapter; fixed original geometric animation, no audio."""
from __future__ import annotations

import json
from pathlib import Path
import shutil
import subprocess
import tempfile
from typing import Mapping

from .core import Request, canonical

DURATION = 2.5
FPS = 24
FRAMES = 60


def executable(name: str) -> str:
    path = shutil.which(name)
    if path is None:
        raise ValueError("optional motion adapter requires local ffmpeg and ffprobe")
    return str(Path(path).resolve(strict=True))


class SyntheticMotion:
    """Same adapter protocol, but with a fixed bounded procedural video recipe."""

    def __init__(self):
        # Host-controlled PATH only; no executable or flags supplied by MCP callers.
        self.ffmpeg = executable("ffmpeg")
        self.ffprobe = executable("ffprobe")

    def render(self, request: Request) -> Mapping[str, bytes]:
        w, h = (320, 180) if request.aspect == "landscape" else (180, 320)
        bg, fg = ("0x243247", "0xF3BB80") if request.palette == "dawn" else ("0x123344", "0xB9D9D7")
        # Original procedural scene, fixed dimensions/frame count. Only enum-selected colors
        # and numeric geometry enter filters. Request text is metadata, never a shell/filter.
        graph = (
            "[0:v]drawbox=x=0:y=ih*0.72:w=iw:h=ih*0.28:"
            "color=0x40576D:t=fill[bg];"
            "[bg][1:v]overlay=x='10+(W-w-20)*t/2.5':y='H*0.28':shortest=1,"
            "format=yuv420p[v]"
        )
        with tempfile.TemporaryDirectory(prefix="media-motion-") as tmp:
            out = Path(tmp) / "motion.mp4"
            args = [self.ffmpeg, "-nostdin", "-v", "error", "-filter_complex_threads", "1",
                    "-f", "lavfi", "-i", f"color=c={bg}:s={w}x{h}:r={FPS}:d={DURATION}",
                    "-f", "lavfi", "-i", f"color=c={fg}:s=34x34:r={FPS}:d={DURATION}",
                    "-filter_complex", graph, "-map", "[v]", "-an",
                    "-frames:v", str(FRAMES), "-c:v", "libx264", "-preset", "ultrafast",
                    "-crf", "24", "-threads", "1", "-movflags", "+faststart", str(out)]
            subprocess.run(args, check=True, capture_output=True, timeout=15)
            if out.stat().st_size > 1_000_000:
                raise ValueError("motion artifact exceeds limit")
            probe = subprocess.run([self.ffprobe, "-v", "error", "-count_frames",
                                    "-show_entries", "stream=codec_type,codec_name,width,height,avg_frame_rate,nb_read_frames:format=duration",
                                    "-of", "json", str(out)], check=True, capture_output=True, timeout=10)
            info = json.loads(probe.stdout)
            streams = info["streams"]
            if len(streams) != 1:
                raise ValueError("expected a single silent video stream")
            stream = streams[0]
            if (stream["codec_type"],stream["codec_name"],stream["width"],stream["height"],
                    stream["avg_frame_rate"],stream["nb_read_frames"]) != ("video","h264",w,h,"24/1","60"):
                raise ValueError("unexpected motion geometry, codec or frame count")
            if abs(float(info["format"]["duration"])-DURATION) > 0.01:
                raise ValueError("unexpected motion duration")
            subprocess.run([self.ffmpeg,"-nostdin","-v","error","-i",str(out),"-map","0","-f","null","-"],
                           check=True,capture_output=True,timeout=10)
            meta = {"title":request.title,"caption":request.caption,"width":w,"height":h,
                    "duration_seconds":DURATION,"fps":FPS,"frames":FRAMES,"audio":False,
                    "source":"original procedural geometric motion","provider_calls":0,
                    "classification":"synthetic private demonstration; not production media"}
            return {"motion.mp4":out.read_bytes(),"description.json":canonical(meta)}
