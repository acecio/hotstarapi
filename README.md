# Hotstar Stream API

FastAPI service that resolves Hotstar content IDs to stream URLs and downloads HLS streams.

## Deploy to Railway

1. Push this folder to a GitHub repo
2. New project on railway.app → Deploy from GitHub
3. It auto-detects the Dockerfile

## API Endpoints

### POST /api/resolve
Calls Hotstar's internal widget 244 API to get the raw M3U8 stream URL.

**Body:**
```json
{
  "content_id": "1271635183",
  "user_token": "<x-hs-usertoken from browser DevTools>",
  "cookies": {}
}
```

**How to get the token:**
1. Open hotstar.com → DevTools → Network tab
2. Filter by `XHR` or search for `widgets/244`
3. Click any request → Headers → copy `x-hs-usertoken` value

### POST /api/download
Queue an HLS download job.

```json
{
  "m3u8_url": "https://hssportsprepack.akamaized.net/.../index.m3u8",
  "output_name": "ipl_match",
  "workers": 6
}
```

### GET /api/status/{job_id}
Poll job progress.

### GET /api/file/{job_id}
Download finished `.ts` file when status is `done`.

### GET /api/jobs
List all jobs.

### DELETE /api/jobs/{job_id}
Delete a job + its file.

## Notes

- Token expires after ~24h — grab a fresh one from DevTools each session
- Content IDs are in Hotstar URLs: `/in/sports/cricket/live/**1271635183**`
- Output is `.ts` — convert with: `ffmpeg -i output.ts -c copy output.mp4`
- Railway ephemeral disk — download files before restarting the service
