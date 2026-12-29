"""Stream adsb.lol globe_history daily tar archives into partitioned raw Parquet."""

from __future__ import annotations

import argparse
import gzip
import io
import json
import logging
import shutil
import tarfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

import pyarrow as pa
import pyarrow.parquet as pq
import requests

from src.config import get_settings

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("stream_ingest")

RAW_SCHEMA = pa.schema(
    [
        ("icao", pa.string()),
        ("aircraft_type", pa.string()),
        ("observed_at_utc", pa.timestamp("us", tz="UTC")),
        ("lat", pa.float64()),
        ("lon", pa.float64()),
        ("alt_baro_ft", pa.int32()),
        ("is_ground", pa.bool_()),
        ("pos_type", pa.string()),
        ("nac_p", pa.int8()),
        ("nic", pa.int8()),
        ("rc", pa.int32()),
        ("adsb_version", pa.int8()),
    ]
)


class MultiUrlStream(io.RawIOBase):
    """Sequential readable stream across split GitHub release assets (.tar.aa, .tar.ab, ...)."""

    def __init__(self, urls: list[str], timeout: int = 60, max_retries: int = 4) -> None:
        self.urls = urls
        self.timeout = timeout
        self.max_retries = max_retries
        self._url_idx = 0
        self._resp: requests.Response | None = None
        self._iter: Iterator[bytes] | None = None
        self._buf = bytearray()

    def readable(self) -> bool:
        return True

    def _open_next(self) -> bool:
        if self._resp is not None:
            self._resp.close()
            self._resp = None
            self._iter = None
        if self._url_idx >= len(self.urls):
            return False

        url = self.urls[self._url_idx]
        self._url_idx += 1
        for attempt in range(1, self.max_retries + 1):
            try:
                logger.info("Streaming asset (%d/%d): %s", self._url_idx, len(self.urls), url)
                resp = requests.get(
                    url,
                    stream=True,
                    timeout=self.timeout,
                    headers={"User-Agent": "adsb-gps-monitor/1.0"},
                )
                resp.raise_for_status()
                self._resp = resp
                self._iter = resp.iter_content(chunk_size=1024 * 256)
                return True
            except requests.RequestException as exc:
                wait_s = 2**attempt
                logger.warning("Attempt %d failed for %s (%s); retrying in %ds", attempt, url, exc, wait_s)
                time.sleep(wait_s)
        raise RuntimeError(f"Failed to stream {url} after {self.max_retries} attempts")

    def read(self, size: int = -1) -> bytes:
        if size == 0:
            return b""
        while size < 0 or len(self._buf) < size:
            if self._iter is None and not self._open_next():
                break
            try:
                chunk = next(self._iter)  # type: ignore[arg-type]
                if chunk:
                    self._buf.extend(chunk)
            except StopIteration:
                self._iter = None
        if size < 0:
            out = bytes(self._buf)
            self._buf.clear()
            return out
        out = bytes(self._buf[:size])
        del self._buf[:size]
        return out

    def close(self) -> None:
        if self._resp is not None:
            self._resp.close()
        super().close()


def _to_int_or_none(val: Any) -> int | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        return int(val)
    except (TypeError, ValueError):
        return None


def parse_trace_json(raw_bytes: bytes) -> list[dict[str, Any]]:
    """Parse a single readsb trace_full_<icao>.json (gzipped or plain) with NACp/NIC forward-fill."""
    if raw_bytes[:2] == b"\x1f\x8b":
        raw_bytes = gzip.decompress(raw_bytes)
    data = json.loads(raw_bytes.decode("utf-8"))

    icao = data.get("icao")
    aircraft_type = data.get("t")
    base_ts = data.get("timestamp")
    trace = data.get("trace") or []
    if base_ts is None or not trace:
        return []

    rows: list[dict[str, Any]] = []
    cur_nac_p: int | None = None
    cur_nic: int | None = None
    cur_rc: int | None = None
    cur_ver: int | None = None

    for pt in trace:
        if not isinstance(pt, list) or len(pt) < 10:
            continue

        state = pt[8]
        if isinstance(state, dict):
            if "nac_p" in state:
                cur_nac_p = _to_int_or_none(state.get("nac_p"))
            if "nic" in state:
                cur_nic = _to_int_or_none(state.get("nic"))
            if "rc" in state:
                cur_rc = _to_int_or_none(state.get("rc"))
            if "version" in state:
                cur_ver = _to_int_or_none(state.get("version"))

        offset_s = pt[0]
        obs_dt = (
            datetime.fromtimestamp(float(base_ts) + float(offset_s), tz=timezone.utc)
            if offset_s is not None
            else None
        )

        alt_raw = pt[3]
        is_ground = alt_raw == "ground"
        alt_baro_ft = None if is_ground else _to_int_or_none(alt_raw)

        rows.append(
            {
                "icao": str(icao) if icao is not None else None,
                "aircraft_type": str(aircraft_type) if aircraft_type is not None else None,
                "observed_at_utc": obs_dt,
                "lat": float(pt[1]) if pt[1] is not None else None,
                "lon": float(pt[2]) if pt[2] is not None else None,
                "alt_baro_ft": alt_baro_ft,
                "is_ground": is_ground,
                "pos_type": str(pt[9]) if pt[9] is not None else None,
                "nac_p": cur_nac_p,
                "nic": cur_nic,
                "rc": cur_rc,
                "adsb_version": cur_ver,
            }
        )
    return rows


def get_release_asset_urls(repo: str, date_str: str) -> tuple[str, list[str]]:
    """Resolve sorted .tar.aa/.tar.ab download URLs for a given YYYY-MM-DD."""
    tag_date = date_str.replace("-", ".")
    tag = f"v{tag_date}-planes-readsb-prod-0"
    api_url = f"https://api.github.com/repos/{repo}/releases/tags/{tag}"
    resp = requests.get(api_url, timeout=30, headers={"User-Agent": "adsb-gps-monitor/1.0"})
    resp.raise_for_status()
    assets = sorted(resp.json().get("assets", []), key=lambda a: a["name"])
    urls = [a["browser_download_url"] for a in assets if ".tar." in a["name"]]
    if not urls:
        raise ValueError(f"No split .tar.* assets found for release {tag}")
    return tag, urls


def _flush_batch(rows: list[dict[str, Any]], out_dir: Path, part_idx: int) -> int:
    table = pa.Table.from_pylist(rows, schema=RAW_SCHEMA)
    out_file = out_dir / f"part-{part_idx:05d}.parquet"
    pq.write_table(table, out_file, compression="zstd")
    return out_file.stat().st_size


def ingest_day(date_str: str, force: bool = False, batch_size: int = 250_000) -> dict[str, Any]:
    """Stream one day of adsb.lol globe_history into data/raw/adsb/dt=YYYY-MM-DD/."""
    settings = get_settings()
    target_dir = settings.data_dir / "raw" / "adsb" / f"dt={date_str}"
    success_marker = target_dir / "_SUCCESS"
    manifest_file = target_dir / "_manifest.json"

    if success_marker.exists() and not force:
        logger.info("Partition %s already ingested; skipping (idempotent).", date_str)
        return json.loads(manifest_file.read_text(encoding="utf-8"))

    tmp_dir = settings.data_dir / "raw" / "adsb" / f"dt={date_str}.tmp"
    if tmp_dir.exists():
        shutil.rmtree(tmp_dir)
    tmp_dir.mkdir(parents=True, exist_ok=True)

    start_time = time.perf_counter()
    tag, urls = get_release_asset_urls(settings.adsb_repo, date_str)

    trace_files = 0
    total_rows = 0
    total_bytes = 0
    part_idx = 0
    buffer: list[dict[str, Any]] = []

    stream = MultiUrlStream(urls)
    try:
        with tarfile.open(fileobj=stream, mode="r|", bufsize=1024 * 256) as tf:
            for member in tf:
                if not member.isfile() or "trace_full_" not in member.name:
                    continue
                fobj = tf.extractfile(member)
                if fobj is None:
                    continue
                raw_bytes = fobj.read()
                parsed = parse_trace_json(raw_bytes)
                trace_files += 1
                if parsed:
                    buffer.extend(parsed)
                    total_rows += len(parsed)
                if len(buffer) >= batch_size:
                    total_bytes += _flush_batch(buffer, tmp_dir, part_idx)
                    part_idx += 1
                    buffer.clear()
                    if part_idx % 20 == 0:
                        logger.info("Progress: %d trace files, %d rows written...", trace_files, total_rows)
    finally:
        stream.close()

    if buffer:
        total_bytes += _flush_batch(buffer, tmp_dir, part_idx)
        part_idx += 1
        buffer.clear()

    runtime_s = round(time.perf_counter() - start_time, 2)
    manifest = {
        "date_utc": date_str,
        "source_tag": tag,
        "trace_files_processed": trace_files,
        "raw_rows": total_rows,
        "parquet_parts": part_idx,
        "parquet_mb": round(total_bytes / (1024 * 1024), 2),
        "runtime_seconds": runtime_s,
    }
    (tmp_dir / "_manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    (tmp_dir / "_SUCCESS").touch()

    if target_dir.exists():
        shutil.rmtree(target_dir)
    tmp_dir.rename(target_dir)
    logger.info("Completed %s: %s", date_str, manifest)
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description="Stream one day of adsb.lol globe_history to Parquet.")
    parser.add_argument("--date", required=True, help="UTC date in YYYY-MM-DD format")
    parser.add_argument("--force", action="store_true", help="Re-ingest even if _SUCCESS exists")
    args = parser.parse_args()
    ingest_day(args.date, force=args.force)


if __name__ == "__main__":
    main()
