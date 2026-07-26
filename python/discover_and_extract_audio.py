from __future__ import annotations

import json
import posixpath
import tempfile
import time
import traceback
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import av

STAGE_NAME = "@HACKATHON_COCO_DB.PUBLIC.HACKATHON_COCO_STAGE"
VIDEO_EXTENSIONS = (".mp4", ".mov", ".mkv", ".webm", ".m4v", ".avi")


def _now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def _safe_name(value: str) -> str:
    return "".join(c if c.isalnum() or c in "-_." else "_" for c in value).strip("._") or "video"


def _download(session, relative_path: str, local_dir: str) -> Path:
    source = f"{STAGE_NAME}/{relative_path}"
    session.file.get(source, local_dir)
    candidate = Path(local_dir) / Path(relative_path).name
    if candidate.exists():
        return candidate
    files = [p for p in Path(local_dir).rglob("*") if p.is_file()]
    if len(files) == 1:
        return files[0]
    raise FileNotFoundError(f"Could not locate downloaded video for {source}; files={files}")


def _extract_flac(video_path: Path, output_flac: Path, target_rate: int = 16000) -> dict[str, Any]:
    total_samples = 0
    with av.open(str(video_path)) as input_container:
        audio_stream = next((s for s in input_container.streams if s.type == "audio"), None)
        if audio_stream is None:
            raise RuntimeError("The video contains no audio stream.")
        source = {
            "codec": getattr(audio_stream.codec_context, "name", None),
            "sample_rate": int(audio_stream.codec_context.sample_rate or 0),
            "channels": int(audio_stream.codec_context.channels or 0),
        }
        resampler = av.audio.resampler.AudioResampler(format="s16", layout="mono", rate=target_rate)
        with av.open(str(output_flac), mode="w", format="flac") as output_container:
            output_stream = output_container.add_stream("flac", rate=target_rate)
            output_stream.layout = "mono"
            for packet in input_container.demux(audio_stream):
                for frame in packet.decode():
                    converted = resampler.resample(frame)
                    if converted is None:
                        continue
                    if not isinstance(converted, list):
                        converted = [converted]
                    for out_frame in converted:
                        total_samples += int(out_frame.samples or 0)
                        for encoded in output_stream.encode(out_frame):
                            output_container.mux(encoded)
            flushed = resampler.resample(None)
            if flushed is not None:
                if not isinstance(flushed, list):
                    flushed = [flushed]
                for out_frame in flushed:
                    total_samples += int(out_frame.samples or 0)
                    for encoded in output_stream.encode(out_frame):
                        output_container.mux(encoded)
            for encoded in output_stream.encode(None):
                output_container.mux(encoded)
    if total_samples <= 0 or not output_flac.exists() or output_flac.stat().st_size <= 0:
        raise RuntimeError("PyAV did not produce a valid FLAC file.")
    return {
        "source_audio": source,
        "target_sample_rate": target_rate,
        "target_channels": 1,
        "samples": total_samples,
        "duration_seconds": round(total_samples / target_rate, 3),
        "size_bytes": output_flac.stat().st_size,
        "av_version": av.__version__,
    }


def _log(session, video_id: str | None, step: str, status: str, message: str, details: dict[str, Any]) -> None:
    session.sql(
        """
        INSERT INTO HACKATHON_COCO_DB.PUBLIC.FINANCIAL_VIDEO_PIPELINE_LOG
            (VIDEO_ID, STEP_NAME, STATUS, MESSAGE, DETAILS)
        SELECT ?, ?, ?, ?, PARSE_JSON(?)
        """,
        params=[video_id, step, status, message, json.dumps(details, ensure_ascii=False, default=str)],
    ).collect()


def _discover(session) -> int:
    # Internal-stage directory metadata requires refresh before querying.
    session.sql("ALTER STAGE HACKATHON_COCO_DB.PUBLIC.HACKATHON_COCO_STAGE REFRESH").collect()
    rows = session.sql(
        """
        SELECT RELATIVE_PATH, SIZE, LAST_MODIFIED
        FROM DIRECTORY(@HACKATHON_COCO_DB.PUBLIC.HACKATHON_COCO_STAGE)
        WHERE LOWER(RELATIVE_PATH) RLIKE '.*\\.(mp4|mov|mkv|webm|m4v|avi)$'
          AND RELATIVE_PATH NOT LIKE '%/media_preprocess/%'
        """
    ).collect()
    inserted = 0
    for row in rows:
        relative = str(row["RELATIVE_PATH"])
        exists = session.sql(
            "SELECT COUNT(*) AS N FROM FINANCIAL_VIDEO_PIPELINE_JOBS WHERE VIDEO_RELATIVE_PATH = ?",
            params=[relative],
        ).collect()[0]["N"]
        if int(exists) > 0:
            continue
        video_id = str(uuid.uuid4())
        session.sql(
            """
            INSERT INTO FINANCIAL_VIDEO_PIPELINE_JOBS (
                VIDEO_ID, VIDEO_RELATIVE_PATH, VIDEO_STAGE_PATH, VIDEO_NAME,
                VIDEO_SIZE_BYTES, VIDEO_LAST_MODIFIED, STATUS, CURRENT_STEP
            )
            SELECT ?, ?, ?, ?, ?, ?, 'DISCOVERED', 'AUDIO_EXTRACTION'
            """,
            params=[
                video_id,
                relative,
                f"{STAGE_NAME}/{relative}",
                Path(relative).name,
                row["SIZE"],
                row["LAST_MODIFIED"],
            ],
        ).collect()
        inserted += 1
        _log(session, video_id, "DISCOVERY", "SUCCESS", "New video discovered.", {"relative_path": relative})
    return inserted


def _claim_one(session) -> dict[str, Any] | None:
    rows = session.sql(
        """
        SELECT VIDEO_ID, VIDEO_RELATIVE_PATH, VIDEO_STAGE_PATH, VIDEO_NAME
        FROM FINANCIAL_VIDEO_PIPELINE_JOBS
        WHERE STATUS = 'DISCOVERED'
        ORDER BY CREATED_AT
        LIMIT 1
        """
    ).collect()
    if not rows:
        return None
    row = rows[0]
    video_id = str(row["VIDEO_ID"])
    session.sql(
        """
        UPDATE FINANCIAL_VIDEO_PIPELINE_JOBS
        SET STATUS = 'EXTRACTING_AUDIO', CURRENT_STEP = 'AUDIO_EXTRACTION',
            ATTEMPT_COUNT = ATTEMPT_COUNT + 1, UPDATED_AT = CURRENT_TIMESTAMP()
        WHERE VIDEO_ID = ? AND STATUS = 'DISCOVERED'
        """,
        params=[video_id],
    ).collect()
    return {k: row[k] for k in ("VIDEO_ID", "VIDEO_RELATIVE_PATH", "VIDEO_STAGE_PATH", "VIDEO_NAME")}


def _process_one(session, job: dict[str, Any]) -> dict[str, Any]:
    video_id = str(job["VIDEO_ID"])
    relative_path = str(job["VIDEO_RELATIVE_PATH"])
    started = time.perf_counter()
    try:
        relative_folder = posixpath.dirname(relative_path)
        output_folder = f"{STAGE_NAME}/{posixpath.join(relative_folder, 'audio')}"
        stem = _safe_name(Path(relative_path).stem)
        with tempfile.TemporaryDirectory(prefix="audio_extract_") as temp_dir:
            local_video = _download(session, relative_path, temp_dir)
            local_flac = Path(temp_dir) / f"{stem}_audio_16khz_mono.flac"
            metadata = _extract_flac(local_video, local_flac)
            session.file.put(str(local_flac), output_folder + "/", overwrite=True, auto_compress=False)
            audio_stage_path = f"{output_folder}/{local_flac.name}"
        result = {
            "video_id": video_id,
            "video_stage_path": job["VIDEO_STAGE_PATH"],
            "audio_stage_path": audio_stage_path,
            "metadata": metadata,
            "runtime_seconds": round(time.perf_counter() - started, 3),
            "completed_at": _now(),
        }
        session.sql(
            """
            UPDATE FINANCIAL_VIDEO_PIPELINE_JOBS
            SET AUDIO_STAGE_PATH = ?, STATUS = 'PENDING_TRANSCRIPTION',
                CURRENT_STEP = 'TRANSCRIPTION', AUDIO_COMPLETED_AT = CURRENT_TIMESTAMP(),
                UPDATED_AT = CURRENT_TIMESTAMP(), ERROR_MESSAGE = NULL
            WHERE VIDEO_ID = ?
            """,
            params=[audio_stage_path, video_id],
        ).collect()
        _log(session, video_id, "AUDIO_EXTRACTION", "SUCCESS", "FLAC created.", result)
        return result
    except Exception as exc:
        error = {"error_type": type(exc).__name__, "error_message": str(exc), "traceback": traceback.format_exc()}
        session.sql(
            """
            UPDATE FINANCIAL_VIDEO_PIPELINE_JOBS
            SET STATUS = 'FAILED', CURRENT_STEP = 'AUDIO_EXTRACTION', ERROR_MESSAGE = ?, UPDATED_AT = CURRENT_TIMESTAMP()
            WHERE VIDEO_ID = ?
            """,
            params=[str(exc), video_id],
        ).collect()
        _log(session, video_id, "AUDIO_EXTRACTION", "FAILED", str(exc), error)
        raise


def run(session, max_videos: int = 3) -> dict[str, Any]:
    discovered = _discover(session)
    processed: list[dict[str, Any]] = []
    for _ in range(max(1, int(max_videos))):
        job = _claim_one(session)
        if job is None:
            break
        processed.append(_process_one(session, job))
    return {"status": "success", "new_videos_discovered": discovered, "videos_processed": len(processed), "results": processed}
