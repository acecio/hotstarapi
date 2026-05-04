"""
Hotstar Stream API
- POST /api/resolve        → give content_id, get M3U8/MPD URL + quality options
- POST /api/download       → give M3U8 URL, downloads HLS to .ts file, returns job_id
- GET  /api/status/{job_id} → check download progress
- GET  /api/file/{job_id}   → download the finished .ts file
- GET  /                    → web UI
"""

import asyncio
import json
import logging
import os
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from queue import PriorityQueue
from typing import Optional
from urllib.parse import urljoin

import requests
import m3u8
from Crypto.Cipher import AES
from Crypto.Util.Padding import unpad
from fastapi import FastAPI, HTTPException, BackgroundTasks
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse
from pydantic import BaseModel

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
logger = logging.getLogger(__name__)

app = FastAPI(title="Hotstar Stream API", version="1.0.0")

DOWNLOAD_DIR = "/tmp/hotstar_downloads"
os.makedirs(DOWNLOAD_DIR, exist_ok=True)

# In-memory job store
jobs: dict[str, dict] = {}

# ─── Hotstar API config ────────────────────────────────────────────────────────

WIDGET_URL = "https://www.hotstar.com/api/internal/bff/v2/pages/666/spaces/334/widgets/244"

CLIENT_CAPABILITIES = json.dumps({
    "ads": ["non_ssai"],
    "audio_channel": ["stereo"],
    "container": ["fmp4", "fmp4br", "ts"],
    "dvr": ["short"],
    "dynamic_range": ["sdr"],
    "encryption": ["plain"],   # plain = no DRM, gives us HLS we can actually use
    "ladder": ["web", "tv", "phone"],
    "package": ["hls"],        # force HLS over DASH
    "resolution": ["sd", "hd", "fhd"],
    "video_codec": ["h264"],
    "video_codec_non_secure": ["h264"]
})

DRM_PARAMETERS = json.dumps({
    "hdcp_version": [],
    "widevine_security_level": [],
    "playready_security_level": []
})

# ─── Pydantic models ───────────────────────────────────────────────────────────

class ResolveRequest(BaseModel):
    content_id: str
    user_token: str          # x-hs-usertoken JWT from browser
    cookies: Optional[dict] = {}

class DownloadRequest(BaseModel):
    m3u8_url: str
    output_name: Optional[str] = "output"
    workers: Optional[int] = 6

# ─── HLS Downloader (from stream.py, adapted) ─────────────────────────────────

class HLSDownloader:
    def __init__(self, url, output_file, workers=6, job_id=None):
        self.url = url
        self.output_file = output_file
        self.workers = workers
        self.job_id = job_id

        self.session = requests.Session()
        self.session.headers.update({
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36 Edg/143.0.0.0',
            'Accept': '*/*',
            'Accept-Language': 'en-US,en;q=0.9,en-IN;q=0.8',
            'Cache-Control': 'no-cache',
            'Origin': 'https://www.hotstar.com',
            'Pragma': 'no-cache',
            'Referer': 'https://www.hotstar.com/',
        })

        self.key_cache = {}
        self.segments_data = {}
        self.segments_lock = threading.Lock()
        self.total_segments = 0
        self.downloaded_count = 0
        self.download_lock = threading.Lock()

    def _update_job(self, **kwargs):
        if self.job_id and self.job_id in jobs:
            jobs[self.job_id].update(kwargs)

    def fetch_url(self, url):
        r = self.session.get(url, timeout=30)
        r.raise_for_status()
        return r.content

    def fetch_m3u8(self, url):
        content = self.fetch_url(url)
        return m3u8.loads(content.decode('utf-8'), uri=url)

    def get_media_playlist(self, playlist):
        if playlist.is_variant:
            variants = sorted(
                playlist.playlists,
                key=lambda p: p.stream_info.bandwidth if p.stream_info else 0,
                reverse=True
            )
            if not variants:
                raise ValueError("No variant streams in master playlist")
            best = variants[0]
            variant_url = urljoin(playlist.base_uri or self.url, best.uri)
            bw = best.stream_info.bandwidth if best.stream_info else 0
            res = best.stream_info.resolution if best.stream_info else "unknown"
            self._update_job(selected_quality=f"{res} @ {bw/1_000_000:.2f} Mbps")
            media = self.fetch_m3u8(variant_url)
            return media, variant_url
        return playlist, self.url

    def get_encryption_key(self, key_info, base_url):
        if not key_info or key_info.method == "NONE":
            return None
        if key_info.method != "AES-128":
            raise ValueError(f"Unsupported encryption: {key_info.method}")
        key_uri = urljoin(base_url, key_info.uri)
        if key_uri in self.key_cache:
            return self.key_cache[key_uri]
        key_data = self.fetch_url(key_uri)
        self.key_cache[key_uri] = key_data
        return key_data

    def get_iv(self, key_info, media_sequence):
        if key_info.iv:
            iv_hex = key_info.iv.lstrip("0xX")
            return bytes.fromhex(iv_hex.zfill(32))
        return media_sequence.to_bytes(16, byteorder='big')

    def decrypt_segment(self, data, key, iv):
        cipher = AES.new(key, AES.MODE_CBC, iv)
        return unpad(cipher.decrypt(data), AES.block_size)

    def download_segment(self, index, segment, base_url, encryption_key, media_sequence):
        seg_url = urljoin(base_url, segment.uri)
        data = self.fetch_url(seg_url)
        if encryption_key and segment.key and segment.key.method == "AES-128":
            iv = self.get_iv(segment.key, media_sequence + index)
            data = self.decrypt_segment(data, encryption_key, iv)
        with self.download_lock:
            self.downloaded_count += 1
            pct = int(self.downloaded_count / self.total_segments * 100)
            self._update_job(
                downloaded=self.downloaded_count,
                total=self.total_segments,
                progress=pct
            )
        return index, data

    def download(self):
        try:
            self._update_job(status="fetching_playlist")
            playlist = self.fetch_m3u8(self.url)
            media_playlist, base_url = self.get_media_playlist(playlist)
            segments = media_playlist.segments

            if not segments:
                raise ValueError("No segments in playlist")

            self.total_segments = len(segments)
            total_duration = sum(s.duration for s in segments if s.duration)
            self._update_job(
                status="downloading",
                total=self.total_segments,
                duration_seconds=round(total_duration, 1)
            )

            media_sequence = media_playlist.media_sequence or 0
            encryption_key = None
            first = segments[0]
            if first.key and first.key.method == "AES-128":
                encryption_key = self.get_encryption_key(first.key, base_url)
                self._update_job(encrypted=True)

            stop_event = threading.Event()

            with open(self.output_file, 'wb') as out:
                next_write = [0]
                buf = {}
                buf_lock = threading.Lock()

                def writer():
                    while next_write[0] < self.total_segments and not stop_event.is_set():
                        with buf_lock:
                            if next_write[0] in buf:
                                out.write(buf.pop(next_write[0]))
                                out.flush()
                                next_write[0] += 1
                            else:
                                pass
                        time.sleep(0.005)

                wt = threading.Thread(target=writer)
                wt.start()

                try:
                    with ThreadPoolExecutor(max_workers=self.workers) as ex:
                        futures = {
                            ex.submit(self.download_segment, i, seg, base_url, encryption_key, media_sequence): i
                            for i, seg in enumerate(segments)
                        }
                        for future in as_completed(futures):
                            idx, data = future.result()
                            with buf_lock:
                                buf[idx] = data
                finally:
                    wt.join(timeout=60)

            self._update_job(status="done", progress=100)
            return True

        except Exception as e:
            self._update_job(status="error", error=str(e))
            logger.error(f"Download failed: {e}")
            return False
        finally:
            self.session.close()


# ─── Background task runner ───────────────────────────────────────────────────

def run_download(job_id, m3u8_url, output_file, workers):
    dl = HLSDownloader(m3u8_url, output_file, workers=workers, job_id=job_id)
    dl.download()


# ─── Routes ───────────────────────────────────────────────────────────────────

@app.post("/api/resolve")
async def resolve(req: ResolveRequest):
    """
    Call Hotstar's widget 244 API with a content_id and user token
    to get the raw stream URL (M3U8 or MPD).
    """
    headers = {
        'authority': 'www.hotstar.com',
        'accept': 'application/json, text/plain, */*',
        'accept-language': 'eng',
        'user-agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/111.0.0.0 Safari/537.36',
        'x-country-code': 'in',
        'x-hs-accept-language': 'eng',
        'x-hs-app': '260306000',
        'x-hs-platform': 'web',
        'x-hs-client': 'platform:web;app_version:26.03.06.0;browser:Chrome;schema_version:0.0.1690;os:Linux;os_version:x86_64;browser_version:111;network_data:3g',
        'x-hs-usertoken': req.user_token,
        'referer': 'https://www.hotstar.com/in',
        'sec-fetch-dest': 'empty',
        'sec-fetch-mode': 'cors',
        'sec-fetch-site': 'same-origin',
    }

    params = {
        'content_id': req.content_id,
        'client_capabilities': CLIENT_CAPABILITIES,
        'drm_parameters': DRM_PARAMETERS,
    }

    try:
        r = requests.get(
            WIDGET_URL,
            params=params,
            headers=headers,
            cookies=req.cookies,
            timeout=15
        )
        r.raise_for_status()
        data = r.json()
    except requests.HTTPError as e:
        raise HTTPException(status_code=502, detail=f"Hotstar API error: {e.response.status_code} {e.response.text[:300]}")
    except Exception as e:
        raise HTTPException(status_code=502, detail=str(e))

    # Navigate the response tree
    try:
        media_asset = data['success']['widget_wrapper']['widget']['data']['media_asset']
        primary = media_asset.get('primary', {})
        content_url = primary.get('content_url', '')
        content_type = primary.get('content_type', '')

        # Also grab any alternate streams if present
        alternates = []
        for key, val in media_asset.items():
            if key != 'primary' and isinstance(val, dict) and 'content_url' in val:
                alternates.append({
                    'type': key,
                    'url': val['content_url'],
                    'content_type': val.get('content_type', '')
                })

        return {
            "content_id": req.content_id,
            "stream_url": content_url,
            "content_type": content_type,
            "alternates": alternates,
            "raw_media_asset": media_asset
        }
    except KeyError as e:
        return JSONResponse(
            status_code=422,
            content={"error": f"Unexpected response structure, missing key: {e}", "raw": data}
        )


@app.post("/api/download")
async def start_download(req: DownloadRequest, background_tasks: BackgroundTasks):
    """
    Queue an HLS download job. Returns job_id immediately.
    """
    job_id = str(uuid.uuid4())[:8]
    output_file = os.path.join(DOWNLOAD_DIR, f"{job_id}_{req.output_name}.ts")

    jobs[job_id] = {
        "job_id": job_id,
        "status": "queued",
        "m3u8_url": req.m3u8_url,
        "output_file": output_file,
        "progress": 0,
        "downloaded": 0,
        "total": 0,
        "created_at": time.time()
    }

    background_tasks.add_task(run_download, job_id, req.m3u8_url, output_file, req.workers)

    return {"job_id": job_id, "status": "queued"}


@app.get("/api/status/{job_id}")
async def job_status(job_id: str):
    if job_id not in jobs:
        raise HTTPException(status_code=404, detail="Job not found")
    job = dict(jobs[job_id])
    job.pop("output_file", None)  # don't expose server paths
    return job


@app.get("/api/file/{job_id}")
async def download_file(job_id: str):
    if job_id not in jobs:
        raise HTTPException(status_code=404, detail="Job not found")
    job = jobs[job_id]
    if job["status"] != "done":
        raise HTTPException(status_code=409, detail=f"Job not ready. Status: {job['status']}")
    fp = job["output_file"]
    if not os.path.exists(fp):
        raise HTTPException(status_code=404, detail="File missing on disk")
    filename = os.path.basename(fp)
    return FileResponse(fp, media_type="video/mp2t", filename=filename)


@app.get("/api/jobs")
async def list_jobs():
    result = []
    for jid, j in jobs.items():
        entry = dict(j)
        entry.pop("output_file", None)
        result.append(entry)
    return sorted(result, key=lambda x: x["created_at"], reverse=True)


@app.delete("/api/jobs/{job_id}")
async def delete_job(job_id: str):
    if job_id not in jobs:
        raise HTTPException(status_code=404, detail="Job not found")
    job = jobs.pop(job_id)
    fp = job.get("output_file")
    if fp and os.path.exists(fp):
        os.remove(fp)
    return {"deleted": job_id}


# ─── Web UI ───────────────────────────────────────────────────────────────────

@app.get("/", response_class=HTMLResponse)
async def ui():
    return open("/app/ui.html").read() if os.path.exists("/app/ui.html") else HTMLResponse("""
<html><body><h2>Hotstar Stream API</h2>
<p>Use POST /api/resolve to get stream URL, POST /api/download to queue download.</p>
<p><a href="/docs">Swagger Docs →</a></p>
</body></html>""")
