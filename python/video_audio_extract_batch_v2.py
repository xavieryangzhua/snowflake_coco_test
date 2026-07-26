from __future__ import annotations

import json
import posixpath
import tempfile
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import av

VIDEO_EXTENSIONS = {'.mp4', '.mov', '.mkv', '.webm', '.m4v', '.avi'}


def _utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def _normalize_stage_path(stage_path: str) -> str:
    value = (stage_path or '').strip()
    if not value.startswith('@'):
        raise ValueError('VIDEO_STAGE_PATH must begin with @.')
    return value.rstrip('/')


def _split_stage_file(stage_file_path: str) -> tuple[str, str]:
    normalized = _normalize_stage_path(stage_file_path)
    body = normalized[1:]
    slash_index = body.find('/')
    if slash_index < 0:
        raise ValueError('A concrete video file is required, e.g. @DB.SCHEMA.STAGE/folder/video.mp4')
    stage_name = '@' + body[:slash_index]
    relative_path = body[slash_index + 1:]
    extension = Path(relative_path).suffix.lower()
    if extension not in VIDEO_EXTENSIONS:
        raise ValueError(f'Unsupported video extension: {extension or "<none>"}')
    return stage_name, relative_path


def _safe_name(value: str) -> str:
    chars = [c if c.isalnum() or c in ('-', '_', '.') else '_' for c in value]
    return ''.join(chars).strip('._') or 'video'


def _download_stage_file(session, stage_name: str, relative_path: str, local_dir: str) -> Path:
    source = f'{stage_name}/{relative_path}'
    results = session.file.get(source, local_dir)
    candidates = [Path(local_dir) / Path(relative_path).name]
    for result in results or []:
        target = getattr(result, 'file', None) or getattr(result, 'target', None)
        if target:
            candidates.append(Path(str(target)))
    for candidate in candidates:
        if candidate.exists() and candidate.is_file():
            return candidate
    all_files = [p for p in Path(local_dir).rglob('*') if p.is_file()]
    if len(all_files) == 1:
        return all_files[0]
    raise FileNotFoundError(f'Could not locate downloaded file from {source}. Found: {[str(p) for p in all_files]}')


def _probe_audio(video_path: Path) -> dict[str, Any]:
    with av.open(str(video_path)) as container:
        audio_stream = next((s for s in container.streams if s.type == 'audio'), None)
        if audio_stream is None:
            raise RuntimeError('The input video contains no audio stream.')
        duration_seconds = None
        if container.duration is not None:
            duration_seconds = float(container.duration / av.time_base)
        elif audio_stream.duration is not None and audio_stream.time_base is not None:
            duration_seconds = float(audio_stream.duration * audio_stream.time_base)
        codec_context = audio_stream.codec_context
        return {
            'source_audio_codec': getattr(codec_context, 'name', None),
            'source_sample_rate': int(codec_context.sample_rate or 0),
            'source_channels': int(codec_context.channels or 0),
            'duration_seconds': duration_seconds,
        }


def _extract_audio_to_flac(video_path: Path, output_flac: Path, target_rate: int = 16000) -> dict[str, Any]:
    total_samples = 0
    with av.open(str(video_path)) as input_container:
        audio_stream = next((s for s in input_container.streams if s.type == 'audio'), None)
        if audio_stream is None:
            raise RuntimeError('The input video contains no audio stream.')
        resampler = av.audio.resampler.AudioResampler(format='s16', layout='mono', rate=target_rate)
        with av.open(str(output_flac), mode='w', format='flac') as output_container:
            output_stream = output_container.add_stream('flac', rate=target_rate)
            output_stream.layout = 'mono'
            # audio_stream.index is the global container stream index.
            # Demux the selected Stream object directly to avoid audio-index errors.
            for packet in input_container.demux(audio_stream):
                for frame in packet.decode():
                    converted_frames = resampler.resample(frame)
                    if converted_frames is None:
                        continue
                    if not isinstance(converted_frames, list):
                        converted_frames = [converted_frames]
                    for converted_frame in converted_frames:
                        total_samples += int(converted_frame.samples or 0)
                        for encoded_packet in output_stream.encode(converted_frame):
                            output_container.mux(encoded_packet)
            flushed_frames = resampler.resample(None)
            if flushed_frames is not None:
                if not isinstance(flushed_frames, list):
                    flushed_frames = [flushed_frames]
                for flushed_frame in flushed_frames:
                    total_samples += int(flushed_frame.samples or 0)
                    for packet in output_stream.encode(flushed_frame):
                        output_container.mux(packet)
            for packet in output_stream.encode(None):
                output_container.mux(packet)
    if not output_flac.exists() or output_flac.stat().st_size <= 0:
        raise RuntimeError('FLAC extraction completed without a valid output file.')
    if total_samples <= 0:
        raise RuntimeError('PyAV decoded no usable audio samples.')
    return {
        'output_format': 'FLAC',
        'sample_rate': target_rate,
        'channels': 1,
        'samples': total_samples,
        'duration_seconds': round(total_samples / target_rate, 3),
        'size_bytes': output_flac.stat().st_size,
    }


def _upload_file(session, local_path: Path, destination_folder: str) -> str:
    destination = destination_folder.rstrip('/') + '/'
    results = session.file.put(str(local_path), destination, overwrite=True, auto_compress=False)
    if not results:
        raise RuntimeError(f'No upload result returned for {local_path.name}.')
    return destination + local_path.name


def _write_log(session, video_stage_path: str, status: str, message: str, details: dict[str, Any]) -> None:
    session.sql(
        '''
        INSERT INTO HACKATHON_COCO_DB.PUBLIC.VIDEO_AUDIO_EXTRACTION_LOG (
            VIDEO_STAGE_PATH, STATUS, MESSAGE, DETAILS, CREATED_AT
        )
        SELECT ?, ?, ?, PARSE_JSON(?), CURRENT_TIMESTAMP()
        ''',
        params=[video_stage_path, status, message, json.dumps(details, ensure_ascii=False, default=str)],
    ).collect()


def run(session, video_stage_path: str) -> dict[str, Any]:
    started = time.perf_counter()
    normalized_input = _normalize_stage_path(video_stage_path)
    try:
        stage_name, relative_video_path = _split_stage_file(normalized_input)
        relative_folder = posixpath.dirname(relative_video_path)
        video_stem = _safe_name(Path(relative_video_path).stem)
        output_relative_folder = posixpath.join(relative_folder, 'audio')
        output_stage_folder = f'{stage_name}/{output_relative_folder}' if output_relative_folder else f'{stage_name}/audio'
        with tempfile.TemporaryDirectory(prefix='video_audio_extract_') as temp_dir:
            local_video = _download_stage_file(session, stage_name, relative_video_path, temp_dir)
            source_metadata = _probe_audio(local_video)
            local_flac = Path(temp_dir) / f'{video_stem}_audio_16khz_mono.flac'
            output_metadata = _extract_audio_to_flac(local_video, local_flac, 16000)
            audio_stage_path = _upload_file(session, local_flac, output_stage_folder)
            result = {
                'status': 'success',
                'step': 'AUDIO_EXTRACTION',
                'video_stage_path': normalized_input,
                'audio_stage_path': audio_stage_path,
                'output_stage_folder': output_stage_folder.rstrip('/') + '/',
                'av_version': av.__version__,
                'source_audio': source_metadata,
                'output_audio': output_metadata,
                'runtime_seconds': round(time.perf_counter() - started, 3),
                'completed_at': _utc_now(),
            }
        _write_log(session, normalized_input, 'SUCCESS', 'Audio extracted and saved as FLAC.', result)
        return result
    except Exception as exc:
        error_result = {
            'status': 'failed',
            'step': 'AUDIO_EXTRACTION',
            'video_stage_path': normalized_input,
            'error_type': type(exc).__name__,
            'error_message': str(exc),
            'traceback': traceback.format_exc(),
            'runtime_seconds': round(time.perf_counter() - started, 3),
            'failed_at': _utc_now(),
        }
        try:
            _write_log(session, normalized_input, 'FAILED', str(exc), error_result)
        except Exception as log_exc:
            error_result['log_error'] = str(log_exc)
        raise RuntimeError(json.dumps(error_result, ensure_ascii=False)) from exc
