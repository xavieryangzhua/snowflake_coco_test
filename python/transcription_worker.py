from __future__ import annotations

import json
import os
import tempfile
import traceback
from pathlib import Path
from typing import Any

import snowflake.connector


def connect():
    private_key_raw = os.environ["SNOWFLAKE_PRIVATE_KEY_RAW"]
    key_file = tempfile.NamedTemporaryFile("w", suffix=".pem", delete=False)
    key_file.write(private_key_raw.replace("\\n", "\n"))
    key_file.close()
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        private_key_file=key_file.name,
        private_key_file_pwd=os.environ.get("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE") or None,
        role=os.environ["SNOWFLAKE_ROLE"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database="HACKATHON_COCO_DB",
        schema="PUBLIC",
        session_parameters={"QUERY_TAG": "financial_video_transcription_worker"},
    )


def split_stage_path(stage_path: str) -> tuple[str, str]:
    body = stage_path.lstrip("@")
    idx = body.find("/")
    if idx < 0:
        raise ValueError(f"Invalid staged file path: {stage_path}")
    return "@" + body[:idx], body[idx + 1 :]


def parse_transcribe_result(raw: Any) -> tuple[dict[str, Any] | None, str | None]:
    if raw is None:
        return None, "AI_TRANSCRIBE returned NULL."
    if isinstance(raw, str):
        raw = json.loads(raw)
    if not isinstance(raw, dict):
        return None, f"Unexpected AI_TRANSCRIBE result type: {type(raw).__name__}"
    # return_error_details=TRUE wraps the JSON transcription string in value.
    error = raw.get("error")
    value = raw.get("value")
    if error:
        return None, str(error)
    if value is None:
        # Some account versions may return the transcription object directly.
        if "segments" in raw or "text" in raw:
            return raw, None
        return None, "AI_TRANSCRIBE returned no value."
    if isinstance(value, str):
        value = json.loads(value)
    return value, None


def claim_job(cur) -> dict[str, str] | None:
    cur.execute("""
        SELECT VIDEO_ID, AUDIO_STAGE_PATH
        FROM FINANCIAL_VIDEO_PIPELINE_JOBS
        WHERE STATUS = 'PENDING_TRANSCRIPTION'
        ORDER BY CREATED_AT
        LIMIT 1
    """)
    row = cur.fetchone()
    if row is None:
        return None
    video_id, audio_path = str(row[0]), str(row[1])
    cur.execute("""
        UPDATE FINANCIAL_VIDEO_PIPELINE_JOBS
        SET STATUS='TRANSCRIBING', TRANSCRIPTION_STARTED_AT=CURRENT_TIMESTAMP(),
            ATTEMPT_COUNT=ATTEMPT_COUNT+1, UPDATED_AT=CURRENT_TIMESTAMP()
        WHERE VIDEO_ID=%s AND STATUS='PENDING_TRANSCRIPTION'
    """, (video_id,))
    if cur.rowcount == 0:
        return None
    return {"video_id": video_id, "audio_stage_path": audio_path}


def save_segments(cur, video_id: str, result: dict[str, Any]) -> None:
    cur.execute("DELETE FROM FINANCIAL_VIDEO_TRANSCRIPT_SEGMENTS WHERE VIDEO_ID=%s", (video_id,))
    for index, segment in enumerate(result.get("segments") or []):
        cur.execute("""
            INSERT INTO FINANCIAL_VIDEO_TRANSCRIPT_SEGMENTS
                (VIDEO_ID, SEGMENT_INDEX, START_SECONDS, END_SECONDS, SPEAKER_LABEL, SEGMENT_TEXT)
            VALUES (%s, %s, %s, %s, %s, %s)
        """, (
            video_id,
            index,
            segment.get("start"),
            segment.get("end"),
            segment.get("speaker_label"),
            segment.get("text"),
        ))


def process_one(cur, job: dict[str, str]) -> None:
    video_id = job["video_id"]
    stage_name, relative_path = split_stage_path(job["audio_stage_path"])
    try:
        cur.execute("""
            SELECT AI_TRANSCRIBE(
                TO_FILE(%s, %s),
                OBJECT_CONSTRUCT('timestamp_granularity', 'word'),
                TRUE
            )
        """, (stage_name, relative_path))
        raw = cur.fetchone()[0]
        result, error = parse_transcribe_result(raw)
        if error or result is None:
            raise RuntimeError(error or "Unknown transcription failure")
        transcript_text = result.get("text")
        if not transcript_text:
            transcript_text = " ".join(str(s.get("text") or "") for s in result.get("segments") or []).strip()
        save_segments(cur, video_id, result)
        cur.execute("""
            UPDATE FINANCIAL_VIDEO_PIPELINE_JOBS
            SET TRANSCRIPTION_RESULT=PARSE_JSON(%s), TRANSCRIPT_TEXT=%s,
                STATUS='PENDING_FRAME_EXTRACTION', CURRENT_STEP='FRAME_EXTRACTION',
                TRANSCRIPTION_COMPLETED_AT=CURRENT_TIMESTAMP(), UPDATED_AT=CURRENT_TIMESTAMP(),
                ERROR_MESSAGE=NULL
            WHERE VIDEO_ID=%s
        """, (json.dumps(result, ensure_ascii=False), transcript_text, video_id))
        cur.execute("""
            INSERT INTO FINANCIAL_VIDEO_PIPELINE_LOG
                (VIDEO_ID, STEP_NAME, STATUS, MESSAGE, DETAILS)
            SELECT %s, 'TRANSCRIPTION', 'SUCCESS', 'AI_TRANSCRIBE completed.', PARSE_JSON(%s)
        """, (video_id, json.dumps({"audio_stage_path": job["audio_stage_path"]}, ensure_ascii=False)))
    except Exception as exc:
        cur.execute("""
            UPDATE FINANCIAL_VIDEO_PIPELINE_JOBS
            SET STATUS='FAILED', CURRENT_STEP='TRANSCRIPTION', ERROR_MESSAGE=%s, UPDATED_AT=CURRENT_TIMESTAMP()
            WHERE VIDEO_ID=%s
        """, (str(exc), video_id))
        cur.execute("""
            INSERT INTO FINANCIAL_VIDEO_PIPELINE_LOG
                (VIDEO_ID, STEP_NAME, STATUS, MESSAGE, DETAILS)
            SELECT %s, 'TRANSCRIPTION', 'FAILED', %s, PARSE_JSON(%s)
        """, (video_id, str(exc), json.dumps({"traceback": traceback.format_exc()}, ensure_ascii=False)))
        raise


def main(max_jobs: int = 3) -> None:
    connection = connect()
    connection.autocommit(False)
    try:
        with connection.cursor() as cur:
            for _ in range(max_jobs):
                job = claim_job(cur)
                connection.commit()
                if job is None:
                    break
                try:
                    process_one(cur, job)
                    connection.commit()
                except Exception:
                    connection.commit()  # persist FAILED state and log
                    raise
    finally:
        connection.close()


if __name__ == "__main__":
    main(int(os.environ.get("MAX_TRANSCRIPTION_JOBS", "3")))
