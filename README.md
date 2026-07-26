# Financial Video Automation V1

This package implements the first fully automatic section of the pipeline:

1. A video is uploaded to `@HACKATHON_COCO_DB.PUBLIC.HACKATHON_COCO_STAGE/...`.
2. A Snowflake task refreshes the stage directory and discovers unseen video files.
3. A Python stored procedure uses PyAV to convert each video audio track to 16 kHz mono FLAC.
4. The procedure writes a `PENDING_TRANSCRIPTION` queue row.
5. GitHub Actions opens a normal Snowflake connector session, calls `AI_TRANSCRIBE`, and writes the transcript into structured tables.
6. The job becomes `PENDING_FRAME_EXTRACTION`, ready for the next pipeline module.

## Why the worker is external

In the tested account, `AI_TRANSCRIBE` works in a direct SQL session but is not resolved inside a Python stored procedure or task. The GitHub worker submits a normal `SELECT AI_TRANSCRIBE(...)`, so it uses the supported execution context.

## Deployment order

### 1. Run table setup

Run `sql/00_setup.sql` in Snowsight.

### 2. Upload the Snowflake Python handler

Upload `python/discover_and_extract_audio.py` to:

`@HACKATHON_COCO_DB.PUBLIC.FINANCIAL_VIDEO_CODE_STAGE/`

### 3. Deploy and test audio automation

Edit the warehouse name in `sql/01_deploy_audio_automation.sql`, then run it.

Upload a new MP4 into its own folder. Within roughly one minute, query:

```sql
SELECT VIDEO_NAME, STATUS, AUDIO_STAGE_PATH, ERROR_MESSAGE
FROM HACKATHON_COCO_DB.PUBLIC.FINANCIAL_VIDEO_PIPELINE_JOBS
ORDER BY CREATED_AT DESC;
```

Expected status: `PENDING_TRANSCRIPTION`.

### 4. Create GitHub repository secrets

Required secrets:

- `SNOWFLAKE_ACCOUNT`
- `SNOWFLAKE_USER`
- `SNOWFLAKE_PRIVATE_KEY_RAW`
- `SNOWFLAKE_PRIVATE_KEY_PASSPHRASE` (empty only when the key has no passphrase)
- `SNOWFLAKE_ROLE`
- `SNOWFLAKE_WAREHOUSE`

Snowflake recommends OIDC/workload identity for production. Key-pair authentication is used here because it is simpler for the POC.

### 5. Push the repository

Keep these paths unchanged:

- `.github/workflows/transcribe.yml`
- `python/transcription_worker.py`
- `python/requirements.txt`

Run the workflow manually once from GitHub Actions. Scheduled runs occur every five minutes.

### 6. Validate transcription

Run `sql/02_permissions_and_validation.sql` after adapting role and warehouse names.

Expected status after the worker succeeds: `PENDING_FRAME_EXTRACTION`.

Transcript segments are stored in:

`HACKATHON_COCO_DB.PUBLIC.FINANCIAL_VIDEO_TRANSCRIPT_SEGMENTS`

The complete transcription JSON and combined transcript text are stored in:

`HACKATHON_COCO_DB.PUBLIC.FINANCIAL_VIDEO_PIPELINE_JOBS`

## Important operational notes

- GitHub Actions scheduled workflows are not instant; five minutes is the normal minimum schedule. Manual workflow dispatch can test immediately.
- The Snowflake task runs every minute and is idempotent because `VIDEO_RELATIVE_PATH` is checked before insertion.
- Re-uploading a different file at the same relative path is treated as the same job in this V1. A later version can key jobs by relative path plus MD5.
- A failed job is retained with `STATUS='FAILED'` and an error message for diagnosis.
- The next module should consume only rows with `STATUS='PENDING_FRAME_EXTRACTION'`.
