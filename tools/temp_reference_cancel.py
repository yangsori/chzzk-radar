#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import math
import subprocess
from dataclasses import asdict, dataclass
from pathlib import Path

import numpy as np
import soundfile as sf
from scipy import signal
from scipy.ndimage import gaussian_filter1d, median_filter, uniform_filter1d


@dataclass
class Candidate:
    mix_start: float
    ref_start: float
    score: float
    polarity: int


@dataclass
class Alignment:
    name: str
    slope: float
    intercept: float
    rough_mix_start: float
    active_start: float
    active_end: float
    candidates: list[dict]
    inliers: list[dict]
    median_abs_score: float
    source_time_at_rough_start: float


def load_audio(path: str | Path, target_sr: int = 48000) -> tuple[np.ndarray, int]:
    audio, sr = sf.read(str(path), always_2d=True, dtype='float32')
    if sr != target_sr:
        g = math.gcd(sr, target_sr)
        audio = signal.resample_poly(audio, target_sr // g, sr // g, axis=0).astype(np.float32)
        sr = target_sr
    if audio.shape[1] == 1:
        audio = np.repeat(audio, 2, axis=1)
    elif audio.shape[1] > 2:
        audio = audio[:, :2]
    return audio.astype(np.float32, copy=False), sr


def mono_resample(audio: np.ndarray, sr: int, target_sr: int) -> np.ndarray:
    mono = audio.mean(axis=1).astype(np.float32)
    if sr == target_sr:
        return mono
    g = math.gcd(sr, target_sr)
    return signal.resample_poly(mono, target_sr // g, sr // g).astype(np.float32)


def preprocess_for_match(x: np.ndarray, sr: int) -> np.ndarray:
    x = np.asarray(x, dtype=np.float32)
    if len(x) < sr:
        return x - np.mean(x)
    hi = min(0.95 * (sr / 2), 3800.0)
    lo = min(120.0, hi * 0.25)
    sos = signal.butter(4, [lo, hi], btype='bandpass', fs=sr, output='sos')
    try:
        x = signal.sosfiltfilt(sos, x).astype(np.float32)
    except ValueError:
        x = signal.sosfilt(sos, x).astype(np.float32)
    x = np.diff(x, prepend=x[:1]).astype(np.float32)
    win = max(8, int(sr * 0.35))
    rms = np.sqrt(uniform_filter1d(x * x, size=win, mode='nearest') + 1e-7)
    floor = max(float(np.median(rms)) * 0.15, 1e-4)
    x = x / np.maximum(rms, floor)
    x = np.tanh(x * 0.8).astype(np.float32)
    x -= np.mean(x)
    std = float(np.std(x))
    if std > 1e-8:
        x /= std
    return x.astype(np.float32)


def top_normalized_matches(ref: np.ndarray, query: np.ndarray, sr: int, top_k: int = 7):
    q = np.asarray(query, dtype=np.float32).copy()
    r = np.asarray(ref, dtype=np.float32)
    if len(q) < int(sr) or len(r) <= len(q):
        return []
    q -= np.mean(q)
    q_energy = float(np.dot(q, q))
    if q_energy < 1e-8:
        return []
    corr = signal.fftconvolve(r, q[::-1], mode='valid')
    cs = np.concatenate(([0.0], np.cumsum(r.astype(np.float64) ** 2)))
    local_e = cs[len(q):] - cs[:-len(q)]
    score = corr / np.sqrt(np.maximum(local_e * q_energy, 1e-12))
    abs_score = np.abs(score)
    peaks, _ = signal.find_peaks(abs_score, distance=max(1, int(sr)))
    if len(peaks) == 0:
        peaks = np.array([int(np.argmax(abs_score))])
    order = peaks[np.argsort(abs_score[peaks])[-top_k:]][::-1]
    return [(float(i) / sr, float(abs_score[i]), 1 if score[i] >= 0 else -1) for i in order]


def fit_alignment(name: str, mix_match: np.ndarray, ref_match: np.ndarray, match_sr: int,
                  rough_mix_start: float, active_start: float, active_end: float) -> Alignment:
    query_dur = 9.0
    lo = max(active_start + 4.0, 0.0)
    hi = max(lo, active_end - query_dur - 3.0)
    starts = [lo] if hi <= lo + 1 else np.linspace(lo, hi, num=min(8, max(4, int((hi-lo)/12)+1))).tolist()
    qn = int(round(query_dur * match_sr))
    candidates: list[Candidate] = []
    for mix_start in starts:
        s = int(round(mix_start * match_sr))
        e = s + qn
        if s < 0 or e > len(mix_match):
            continue
        for ref_start, score, polarity in top_normalized_matches(ref_match, mix_match[s:e], match_sr, top_k=7):
            candidates.append(Candidate(float(mix_start), float(ref_start), float(score), int(polarity)))
    if not candidates:
        raise RuntimeError(f'{name}: no alignment candidates')

    tolerance = 0.65
    unique_starts = sorted(set(c.mix_start for c in candidates))
    best_center = None
    best_value = -1.0
    for center_c in candidates:
        center = center_c.ref_start - center_c.mix_start
        value = 0.0
        count = 0
        for qs in unique_starts:
            nearby = [c for c in candidates if c.mix_start == qs and abs((c.ref_start-c.mix_start)-center) <= tolerance]
            if nearby:
                c = max(nearby, key=lambda z: z.score)
                value += c.score ** 2
                count += 1
        value *= 0.35 + 0.65 * count / max(1, len(unique_starts))
        if value > best_value:
            best_value = value
            best_center = center
    assert best_center is not None

    inliers = []
    for qs in unique_starts:
        nearby = [c for c in candidates if c.mix_start == qs and abs((c.ref_start-c.mix_start)-best_center) <= tolerance]
        if nearby:
            inliers.append(max(nearby, key=lambda z: z.score))

    if len(inliers) >= 2:
        x = np.array([c.mix_start for c in inliers], dtype=np.float64)
        y = np.array([c.ref_start for c in inliers], dtype=np.float64)
        w = np.array([max(c.score, 1e-3) ** 2 for c in inliers], dtype=np.float64)
        for _ in range(3):
            A = np.column_stack([x, np.ones_like(x)])
            slope, intercept = np.linalg.lstsq(A*np.sqrt(w[:, None]), y*np.sqrt(w), rcond=None)[0]
            if not (0.992 <= slope <= 1.008):
                slope = 1.0
                intercept = float(np.average(y-x, weights=w))
            residual = y - (slope*x + intercept)
            keep = np.abs(residual) <= max(0.14, 3*np.median(np.abs(residual)) + 0.04)
            if keep.all() or keep.sum() < 2:
                break
            x, y, w = x[keep], y[keep], w[keep]
            inliers = [c for c, k in zip(inliers, keep) if bool(k)]
        A = np.column_stack([x, np.ones_like(x)])
        slope, intercept = np.linalg.lstsq(A*np.sqrt(w[:, None]), y*np.sqrt(w), rcond=None)[0]
        if not (0.992 <= slope <= 1.008):
            slope = 1.0
            intercept = float(np.average(y-x, weights=w))
    else:
        slope = 1.0
        intercept = float(inliers[0].ref_start - inliers[0].mix_start)

    scores = [c.score for c in inliers] or [0.0]
    return Alignment(name, float(slope), float(intercept), float(rough_mix_start), float(active_start),
                     float(active_end), [asdict(c) for c in candidates], [asdict(c) for c in inliers],
                     float(np.median(scores)), float(slope*rough_mix_start + intercept))


def cosine_gate(n: int, sr: int, start: float, end: float, fade: float = 0.45) -> np.ndarray:
    t = np.arange(n, dtype=np.float64) / sr
    g = np.zeros(n, dtype=np.float32)
    g[(t >= start) & (t <= end)] = 1.0
    left = (t >= start-fade) & (t < start)
    g[left] = 0.5 - 0.5*np.cos(np.pi*(t[left]-(start-fade))/fade)
    right = (t > end) & (t <= end+fade)
    g[right] = 0.5 + 0.5*np.cos(np.pi*(t[right]-end)/fade)
    return g


def align_reference(ref: np.ndarray, sr: int, n: int, a: Alignment) -> np.ndarray:
    mix_t = np.arange(n, dtype=np.float64) / sr
    ref_pos = (a.slope*mix_t + a.intercept) * sr
    idx = np.arange(len(ref), dtype=np.float64)
    out = np.zeros((n, 2), dtype=np.float32)
    for ch in range(2):
        out[:, ch] = np.interp(ref_pos, idx, ref[:, ch], left=0, right=0).astype(np.float32)
    out *= cosine_gate(n, sr, a.active_start, a.active_end)[:, None]
    return out


def stft_stereo(x: np.ndarray, sr: int, n_fft: int = 4096, hop: int = 1024):
    zs = []
    for ch in range(2):
        f, t, z = signal.stft(x[:, ch], fs=sr, window='hann', nperseg=n_fft,
                              noverlap=n_fft-hop, boundary='zeros', padded=True, return_onesided=True)
        zs.append(z.astype(np.complex64))
    return f, t, np.stack(zs, axis=0)


def istft_stereo(z: np.ndarray, sr: int, n_samples: int, n_fft: int = 4096, hop: int = 1024):
    outs = []
    for ch in range(2):
        _, x = signal.istft(z[ch], fs=sr, window='hann', nperseg=n_fft,
                            noverlap=n_fft-hop, input_onesided=True, boundary=True)
        if len(x) < n_samples:
            x = np.pad(x, (0, n_samples-len(x)))
        outs.append(x[:n_samples].astype(np.float32))
    return np.stack(outs, axis=1)


def safe_solve(a: np.ndarray, b: np.ndarray) -> np.ndarray:
    try:
        return np.linalg.solve(a, b)
    except np.linalg.LinAlgError:
        return np.linalg.lstsq(a, b, rcond=None)[0]


def fit_reference_projection(mix_z: np.ndarray, ref_zs: list[np.ndarray], freqs: np.ndarray):
    predictors = np.concatenate(ref_zs, axis=0).astype(np.complex64)
    p, n_f, _ = predictors.shape
    pred = np.zeros_like(mix_z, dtype=np.complex64)
    for fi in range(n_f):
        X = predictors[:, fi, :].T
        power = np.sum(np.abs(X) ** 2, axis=1)
        positive = power[power > 1e-12]
        if positive.size < max(20, p*4):
            continue
        mask = power > max(float(np.percentile(positive, 8))*0.08, 1e-12)
        Xm = X[mask]
        if len(Xm) < max(20, p*4):
            continue
        A0 = Xm.conj().T @ Xm
        scale = float(np.real(np.trace(A0)) / max(p, 1))
        eye = np.eye(p, dtype=np.complex64)
        for ch in range(2):
            y = mix_z[ch, fi, mask]
            h = safe_solve(A0 + max(scale*2e-3, 1e-10)*eye, Xm.conj().T @ y)
            resid = y - Xm @ h
            med = float(np.median(np.abs(resid))) + 1e-9
            rw = 1.0 / (1.0 + (np.abs(resid)/(2.5*med)) ** 2)
            pw_norm = power[mask] / (np.median(power[mask]) + 1e-12)
            rw *= np.clip(pw_norm, 0.15, 4.0)
            Xw = Xm * np.sqrt(rw[:, None])
            yw = y * np.sqrt(rw)
            A = Xw.conj().T @ Xw
            scale2 = float(np.real(np.trace(A)) / max(p, 1))
            h = safe_solve(A + max(scale2*2e-3, 1e-10)*eye, Xw.conj().T @ yw)
            pred[ch, fi] = X @ h

    band = (freqs >= 100) & (freqs <= 15000)
    d = pred[:, band, :]
    m = mix_z[:, band, :]
    num = np.sum(np.real(m*np.conj(d)), axis=(0, 1))
    den = np.sum(np.abs(d) ** 2, axis=(0, 1)) + 1e-10
    gain = num / den
    pos = den[den > 0]
    threshold = max(float(np.percentile(pos, 12))*0.08 if len(pos) else 0, 1e-10)
    gain = np.where(den > threshold, gain, 0)
    gain = np.clip(gain, 0, 2.5)
    gain = median_filter(gain, size=25, mode='nearest')
    gain = gaussian_filter1d(gain, sigma=10, mode='nearest')
    gain = np.clip(gain, 0, 2.2).astype(np.float32)
    pred *= gain[None, None, :]
    return pred, {
        'predictor_count': int(p),
        'median_gain_active': float(np.median(gain[gain > 0.05])) if np.any(gain > 0.05) else 0.0,
        'gain_max': float(np.max(gain)),
    }


def limiter(x: np.ndarray, peak: float = 0.98) -> np.ndarray:
    mx = float(np.max(np.abs(x)))
    return (x * (peak/mx) if mx > peak else x).astype(np.float32)


def write_variants(out: Path, sr: int, variants: dict[str, np.ndarray]) -> None:
    for name, audio in variants.items():
        wav = out / f'{name}.wav'
        sf.write(wav, limiter(audio), sr, subtype='PCM_24')
        subprocess.run(['ffmpeg','-y','-v','error','-i',str(wav),
                        '-af','loudnorm=I=-16:LRA=10:TP=-1.5','-c:a','libmp3lame',
                        '-b:a','192k',str(out/f'{name}.mp3')], check=True)


def hms(seconds: float) -> str:
    seconds = max(0.0, float(seconds))
    h = int(seconds//3600)
    m = int((seconds % 3600)//60)
    s = seconds % 60
    return f'{h:02d}:{m:02d}:{s:06.3f}'


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument('--mix', required=True)
    ap.add_argument('--ref1', required=True)
    ap.add_argument('--ref2', required=True)
    ap.add_argument('--out', required=True)
    ap.add_argument('--context-start', type=float, required=True)
    ap.add_argument('--target-start', type=float, required=True)
    ap.add_argument('--target-end', type=float, required=True)
    ap.add_argument('--ref1-rough-start', type=float, required=True)
    ap.add_argument('--ref2-rough-start', type=float, required=True)
    ap.add_argument('--ref1-name', default='reference_1')
    ap.add_argument('--ref2-name', default='reference_2')
    args = ap.parse_args()

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    mix, sr = load_audio(args.mix, 48000)
    ref1, _ = load_audio(args.ref1, 48000)
    ref2, _ = load_audio(args.ref2, 48000)
    n = len(mix)
    duration = n / sr
    match_sr = 8000
    mix_m = preprocess_for_match(mono_resample(mix, sr, match_sr), match_sr)
    r1_m = preprocess_for_match(mono_resample(ref1, sr, match_sr), match_sr)
    r2_m = preprocess_for_match(mono_resample(ref2, sr, match_sr), match_sr)
    r1_rough = args.ref1_rough_start - args.context_start
    r2_rough = args.ref2_rough_start - args.context_start
    a1 = fit_alignment(args.ref1_name, mix_m, r1_m, match_sr, r1_rough,
                       max(0, r1_rough-1), min(duration, r2_rough+1.2))
    a2 = fit_alignment(args.ref2_name, mix_m, r2_m, match_sr, r2_rough,
                       max(0, r2_rough-1.2), duration)
    aligned1 = align_reference(ref1, sr, n, a1)
    aligned2 = align_reference(ref2, sr, n, a2)
    freqs, _, mix_z = stft_stereo(mix, sr)
    _, _, r1_z = stft_stereo(aligned1, sr)
    _, _, r2_z = stft_stereo(aligned2, sr)
    pred_z, fit_diag = fit_reference_projection(mix_z, [r1_z, r2_z], freqs)
    versions_z = {
        '01_raw': mix_z,
        '02_reference_cancel_conservative': mix_z - 0.82*pred_z,
        '03_reference_cancel_balanced': mix_z - 1.00*pred_z,
        '04_reference_cancel_strong': mix_z - 1.12*pred_z,
    }
    versions = {k: istft_stereo(v, sr, n) for k, v in versions_z.items()}
    s = max(0, int(round((args.target_start-args.context_start)*sr)))
    e = min(n, int(round((args.target_end-args.context_start)*sr)))
    if e <= s:
        raise RuntimeError('invalid target crop')
    write_variants(out, sr, {k: limiter(v[s:e]) for k, v in versions.items()})

    diagnostics = {
        'sample_rate': sr,
        'context_start_seconds': args.context_start,
        'target_start_seconds': args.target_start,
        'target_end_seconds': args.target_end,
        'alignment': [asdict(a1), asdict(a2)],
        'fit': fit_diag,
        'source_positions': {
            args.ref1_name: {
                'at_rough_chzzk_start': hms(a1.source_time_at_rough_start),
                'at_target_start': hms(a1.slope*(args.target_start-args.context_start)+a1.intercept),
            },
            args.ref2_name: {
                'at_rough_chzzk_start': hms(a2.source_time_at_rough_start),
                'at_target_start': hms(a2.slope*(args.target_start-args.context_start)+a2.intercept),
            },
        },
    }
    (out/'diagnostics.json').write_text(json.dumps(diagnostics,ensure_ascii=False,indent=2),encoding='utf-8')
    report = ['CHZZK reference-audio cancellation report',
              f'Target: {hms(args.target_start)} ~ {hms(args.target_end)}','']
    for a in (a1,a2):
        report += [f'[{a.name}]',f'  slope: {a.slope:.9f}',
                   f'  source offset at rough CHZZK start: {hms(a.source_time_at_rough_start)}',
                   f'  median normalized match score: {a.median_abs_score:.4f}',
                   f'  supporting windows: {len(a.inliers)}','']
    report += ['Files:','  01_raw.mp3: comparison source audio',
               '  02_reference_cancel_conservative.mp3: least dialogue damage',
               '  03_reference_cancel_balanced.mp3: recommended reference subtraction',
               '  04_reference_cancel_strong.mp3: stronger subtraction; may create artifacts','',
               'A perfect null is not guaranteed if OBS applied compression, ducking, clipping, or nonlinear processing after mixing.']
    (out/'REPORT.txt').write_text('\n'.join(report)+'\n',encoding='utf-8')
    print(json.dumps(diagnostics,ensure_ascii=False,indent=2))


if __name__ == '__main__':
    main()
