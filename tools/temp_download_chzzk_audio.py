#!/usr/bin/env python3
from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import subprocess
from pathlib import Path
from urllib.parse import urljoin, urlparse

import m3u8
import requests


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument('--video-id', type=int, required=True)
    ap.add_argument('--start', type=float, required=True)
    ap.add_argument('--end', type=float, required=True)
    ap.add_argument('--output', required=True)
    ap.add_argument('--info', required=True)
    ap.add_argument('--work-dir', default='work/chzzk_parts')
    args = ap.parse_args()
    if args.end <= args.start:
        raise SystemExit('end must be greater than start')

    work = Path(args.work_dir)
    work.mkdir(parents=True, exist_ok=True)
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    info_path = Path(args.info)
    info_path.parent.mkdir(parents=True, exist_ok=True)

    session = requests.Session()
    session.headers.update({
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/151.0 Safari/537.36',
        'Referer': f'https://chzzk.naver.com/video/{args.video_id}',
        'Origin': 'https://chzzk.naver.com',
        'Accept': '*/*',
    })
    r = session.get(f'https://api.chzzk.naver.com/service/v3/videos/{args.video_id}', timeout=30)
    r.raise_for_status()
    meta = r.json()['content']
    raw = meta.get('liveRewindPlaybackJson')
    if not raw:
        raise RuntimeError(f'No liveRewindPlaybackJson; vodStatus={meta.get("vodStatus")}')
    playback = json.loads(raw)
    master_url = playback['media'][0]['path']

    def load_playlist(url: str):
        rr = session.get(url, timeout=30)
        rr.raise_for_status()
        return m3u8.loads(rr.text, uri=url)

    master = load_playlist(master_url)
    if master.is_variant:
        choices = []
        for p in master.playlists:
            bw = getattr(p.stream_info, 'bandwidth', None) or 10**18
            choices.append((bw, urljoin(master_url, p.uri)))
        choices.sort(key=lambda x: x[0])
        media_url = choices[0][1]
    else:
        media_url = master_url
    media = load_playlist(media_url)

    selected = []
    cursor = 0.0
    for index, seg in enumerate(media.segments):
        seg_start = cursor
        seg_end = cursor + float(seg.duration)
        if seg_end > args.start and seg_start < args.end:
            selected.append((index, seg_start, seg_end, seg))
        cursor = seg_end
    if not selected:
        raise RuntimeError(f'No HLS segments selected; playlist duration={cursor}')
    if any(getattr(x[3], 'key', None) and x[3].key.method not in (None, 'NONE') for x in selected):
        raise RuntimeError('Encrypted HLS is not supported')

    init_url = None
    init = getattr(selected[0][3], 'init_section', None)
    if init and init.uri:
        init_url = urljoin(media_url, init.uri)

    def download_one(entry):
        pos, (_, st, en, seg) = entry
        url = urljoin(media_url, seg.uri)
        ext = os.path.splitext(urlparse(url).path)[1] or '.bin'
        dest = work / f'{pos:05d}{ext}'
        rr = session.get(url, timeout=60)
        rr.raise_for_status()
        dest.write_bytes(rr.content)
        return pos, dest, st, en, url, len(rr.content)

    with concurrent.futures.ThreadPoolExecutor(max_workers=24) as pool:
        rows = list(pool.map(download_one, enumerate(selected)))
    rows.sort(key=lambda x: x[0])

    init_path = None
    if init_url:
        rr = session.get(init_url, timeout=60)
        rr.raise_for_status()
        init_path = work / 'init.mp4'
        init_path.write_bytes(rr.content)

    first_ext = rows[0][1].suffix.lower()
    merged = work / ('merged.mp4' if init_path or first_ext in {'.m4s','.mp4','.m4v','.m4a'} else 'merged.ts')
    with merged.open('wb') as f:
        if init_path:
            f.write(init_path.read_bytes())
        for _, path, *_ in rows:
            f.write(path.read_bytes())

    selected_start = selected[0][1]
    offset = max(0.0, args.start - selected_start)
    duration = args.end - args.start
    subprocess.run([
        'ffmpeg','-y','-v','error','-ss',f'{offset:.6f}','-t',f'{duration:.6f}',
        '-i',str(merged),'-vn','-ac','2','-ar','48000','-c:a','pcm_s24le',str(output)
    ], check=True)

    info = {
        'video_id': args.video_id,
        'video_title': meta.get('videoTitle'),
        'requested_start': args.start,
        'requested_end': args.end,
        'selected_start': selected_start,
        'selected_end': selected[-1][2],
        'segment_count': len(rows),
        'playlist_duration': cursor,
        'media_url': media_url,
        'output': str(output),
    }
    info_path.write_text(json.dumps(info,ensure_ascii=False,indent=2),encoding='utf-8')
    print(json.dumps(info,ensure_ascii=False,indent=2))


if __name__ == '__main__':
    main()
