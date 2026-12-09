"""Optional local Whisper server for the speech_transcriber role."""

import io
import os
import wave
from contextlib import asynccontextmanager

import numpy as np
from fastapi import FastAPI, HTTPException, Request
from faster_whisper import WhisperModel
from starlette.concurrency import run_in_threadpool
from starlette.datastructures import UploadFile


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.whisper = WhisperModel(
        os.environ["HIVE_WHISPER_MODEL_DIR"], device="cpu", compute_type="int8",
        cpu_threads=2, num_workers=1, local_files_only=True,
    )
    yield


app = FastAPI(lifespan=lifespan)


def recognize(model: WhisperModel, pcm: bytes) -> str:
    samples = np.frombuffer(pcm, dtype="<i2").astype(np.float32) / 32768
    segments, _ = model.transcribe(samples, beam_size=1, condition_on_previous_text=False, vad_filter=True)
    return " ".join(segment.text.strip() for segment in segments).strip()


@app.post("/v1/audio/transcriptions")
async def transcribe(request: Request):
    length = request.headers.get("content-length", "")
    if not length.isascii() or not length.isdecimal() or int(length) > 400_000:
        raise HTTPException(413, "Ожидается короткий аудиофрагмент")
    async with request.form(max_files=1, max_fields=2, max_part_size=400_000) as form:
        file = form.get("file")
        if not isinstance(file, UploadFile) or form.get("response_format") != "json":
            raise HTTPException(422, "Ожидаются файл WAV и response_format=json")
        audio = await file.read(390_000)
    try:
        with wave.open(io.BytesIO(audio), "rb") as wav:
            if (wav.getframerate(), wav.getnchannels(), wav.getsampwidth()) != (16000, 1, 2):
                raise ValueError("Ожидается моно WAV, PCM16 при 16000 Гц")
            pcm = wav.readframes(12 * 16000)
    except (wave.Error, EOFError, ValueError) as exc:
        raise HTTPException(422, "Не удалось прочитать WAV") from exc
    if not pcm or len(pcm) % 2:
        raise HTTPException(422, "Пустая или повреждённая аудиодорожка")
    return {"text": await run_in_threadpool(recognize, request.app.state.whisper, pcm)}
