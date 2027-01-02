#!/usr/bin/env python3
"""
PK Archive.org Auto Mirror Worker — GitHub Actions 24/7 Edition
- Zero hardcoded secrets (all credentials loaded from environment / GitHub Secrets)
- Pipelined Downloader (yt-dlp -N 8 + Deno EJS) + Parallel Archive.org Uploaders (multi-key rotation)
- Graceful soft timeout (finishes active uploads cleanly before GitHub's 6h runner limit)
- Auto-syncs completed archive_url straight to GocDa.net (which propagates to all satellites)
"""
import concurrent.futures
import glob
import hashlib
import os
import re
import shutil
import subprocess
import sys
import threading
import time
import unicodedata
import requests

GOCDA_FEED_URL = os.environ.get("GOCDA_FEED_URL", "https://gocda.net/wp-json/pk-hh3d/v1/feed").strip()
GOCDA_SYNC_URL = os.environ.get("GOCDA_SYNC_URL", "https://gocda.net/wp-json/pk-hh3d/v1/archive-sync").strip()
SYNC_TOKEN = os.environ.get("SYNC_TOKEN", "").strip()
ARCHIVE_KEYS_RAW = os.environ.get("ARCHIVE_KEYS", "").strip()
FILEMOON_API_KEY = os.environ.get("FILEMOON_API_KEY", "").strip()
FILEMOON_EMBED_HOST = os.environ.get("FILEMOON_EMBED_HOST", "https://filemoon.sx/e/").strip().rstrip("/") + "/"
STREAMWISH_API_KEY = os.environ.get("STREAMWISH_API_KEY", "").strip()
STREAMWISH_EMBED_HOST = os.environ.get("STREAMWISH_EMBED_HOST", "https://streamwish.to/e/").strip().rstrip("/") + "/"
EARNVIDS_API_KEY = os.environ.get("EARNVIDS_API_KEY", "").strip()
EARNVIDS_EMBED_HOST = os.environ.get("EARNVIDS_EMBED_HOST", "https://smoothpre.com/embed/").strip().rstrip("/") + "/"
VOE_API_KEY = os.environ.get("VOE_API_KEY", "").strip()
VOE_EMBED_HOST = os.environ.get("VOE_EMBED_HOST", "https://voe.sx/e/").strip().rstrip("/") + "/"
COOKIE_FILE = os.environ.get("COOKIE_FILE", "/tmp/cookies.txt").strip()
POT_PROVIDER_URL = os.environ.get("POT_PROVIDER_URL", "http://127.0.0.1:4416").strip()
VN_PROXY = os.environ.get("VN_PROXY", "").strip()

QUALITY = os.environ.get("QUALITY", "720p").strip().lower()
SOURCE_MODE = os.environ.get("SOURCE_MODE", "all").strip().lower()
MAX_EPISODES = int(os.environ.get("MAX_EPISODES", "50"))
ORDER_MODE = os.environ.get("ORDER_MODE", "reverse_newest").strip().lower()
WORKER_ID = int(os.environ.get("WORKER_ID", "0"))
TOTAL_WORKERS = max(1, int(os.environ.get("TOTAL_WORKERS", "1")))
UPLOAD_WORKERS = max(1, int(os.environ.get("UPLOAD_WORKERS", "2")))
CONCURRENT_FRAGMENTS = max(1, int(os.environ.get("CONCURRENT_FRAGMENTS", "8")))
MAX_FILESIZE = os.environ.get("MAX_FILESIZE", "8G").strip()
MAX_RUNTIME_SEC = int(os.environ.get("MAX_RUNTIME_MIN", "300")) * 60

TMP_DIR = "/tmp/pk-gh-mirror"
START_TIME = time.time()
PRINT_LOCK = threading.Lock()
RR_LOCK = threading.Lock()
RR_IDX = [WORKER_ID]
STATS = {"ok": 0, "fail": 0}


def log(msg: str) -> None:
    with PRINT_LOCK:
        print(f"[{time.strftime('%H:%M:%S')}] [S{WORKER_ID}] {msg}", flush=True)


def parse_archive_keys(raw: str):
    keys = []
    for line in raw.splitlines():
        line = line.strip()
        if ":" in line and not line.startswith("#"):
            acc, sec = line.split(":", 1)
            if acc.strip() and sec.strip():
                keys.append({"access": acc.strip(), "secret": sec.strip()})
    return keys


def free_gb(path="/") -> float:
    return shutil.disk_usage(path).free / (1024 ** 3)


def ep_source_url(ep: dict):
    fb = str(ep.get("fb_url") or "").strip()
    if fb:
        m = re.search(r"(?:/(?:videos|reel|reels)/(?:[^/?#]+/)*|[?&]v=)(\d{8,})", fb)
        if m:
            ek = "fb_" + m.group(1)
        else:
            nums = re.findall(r"(\d{8,})", fb.split("?", 1)[0]) or re.findall(r"(\d{8,})", fb)
            ek = ("fb_" + nums[-1]) if nums else hashlib.md5(fb.encode()).hexdigest()[:10]
        return "facebook", fb, ek
    vid = str(ep.get("video_id") or "").strip()
    if vid:
        return "youtube", f"https://www.youtube.com/watch?v={vid}", re.sub(r"[^A-Za-z0-9_-]", "", vid)
    return "", "", ""


def parse_dur(dur_str) -> int:
    s = str(dur_str or "").strip()
    if not s:
        return 1800
    parts = [p for p in s.split(":") if p.isdigit()]
    if len(parts) == 3:
        return int(parts[0]) * 3600 + int(parts[1]) * 60 + int(parts[2])
    if len(parts) == 2:
        return int(parts[0]) * 60 + int(parts[1])
    return 1800


def choose_format(qpref: str):
    if qpref == "best":
        return "bestvideo[ext=mp4]+bestaudio[ext=m4a]/bestvideo+bestaudio/best[ext=mp4]/best", "Best"
    if qpref == "1080p":
        return "bestvideo[height<=1080][ext=mp4]+bestaudio[ext=m4a]/bestvideo[height<=1080]+bestaudio/best[height<=1080][ext=mp4]/best[height<=1080]/best", "1080p"
    return "bestvideo[height<=720][ext=mp4]+bestaudio[ext=m4a]/bestvideo[height<=720]+bestaudio/best[height<=720][ext=mp4]/best[height<=720]/best", "720p"


def fetch_all_movies():
    all_items = []
    page = 1
    total_pages = 1
    while page <= total_pages:
        r = requests.get(
            GOCDA_FEED_URL,
            params={"token": SYNC_TOKEN, "per_page": 300, "page": page, "_t": int(time.time())},
            headers={"User-Agent": "PK-GitHub-Actions-Mirror/1.0"},
            timeout=30,
        )
        r.raise_for_status()
        d = r.json()
        if not d.get("ok"):
            raise RuntimeError(f"Master feed returned error: {d}")
        total_pages = max(1, int(d.get("total_pages", 1)))
        all_items.extend(d.get("items") or [])
        page += 1
    return all_items


def download_video(src_type: str, url: str, out_mp4: str):
    fmt, qlabel = choose_format(QUALITY)
    has_cookies = bool(COOKIE_FILE and os.path.isfile(COOKIE_FILE) and os.path.getsize(COOKIE_FILE) > 50)
    stem = out_mp4[:-4] if out_mp4.endswith(".mp4") else out_mp4
    for p in glob.glob(stem + "*"):
        try:
            os.remove(p)
        except Exception:
            pass

    def _run_ytdlp(use_cookies: bool = False):
        for p in glob.glob(stem + "*"):
            try:
                os.remove(p)
            except Exception:
                pass
        cmd = [
            "yt-dlp",
            "--no-warnings",
            "--no-playlist",
            "--max-filesize", MAX_FILESIZE,
            "--match-filter", "!is_live",
            "-f", fmt,
            "--merge-output-format", "mp4",
            "--concurrent-fragments", str(CONCURRENT_FRAGMENTS),
            "--http-chunk-size", "10M",
            "--retries", "3",
            "--fragment-retries", "3",
            "-o", f"{stem}.%(ext)s",
            url,
        ]
        if src_type == "youtube":
            cmd[1:1] = ["--remote-components", "ejs:github"]
            if use_cookies and has_cookies:
                cmd[1:1] = ["--cookies", COOKIE_FILE]
            elif POT_PROVIDER_URL:
                # 100% Cookieless YouTube download via bgutil PO Token Provider + mweb/tv_embedded!
                cmd[1:1] = ["--extractor-args", f"youtube:player_client=mweb,tv_embedded;youtubepot-bgutilhttp:base_url={POT_PROVIDER_URL}"]
            else:
                cmd[1:1] = ["--extractor-args", "youtube:player_client=android_vr,tv_embedded"]
        elif use_cookies and has_cookies:
            cmd[1:1] = ["--cookies", COOKIE_FILE]

        t0 = time.time()
        proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=2400)
        # Locate actual output video file even if yt-dlp chose .mkv/.webm/.mp4.mkv
        found_path = ""
        if os.path.isfile(out_mp4) and os.path.getsize(out_mp4) >= 50000:
            found_path = out_mp4
        else:
            vid_exts = (".mp4", ".mkv", ".webm", ".mov", ".ts", ".flv", ".m4v")
            cands = [
                p for p in glob.glob(stem + "*")
                if os.path.isfile(p) and os.path.getsize(p) >= 50000 and p.lower().endswith(vid_exts)
            ]
            if cands:
                cands.sort(key=lambda x: os.path.getsize(x), reverse=True)
                found_path = cands[0]
                if found_path != out_mp4:
                    if found_path.lower().endswith(".mp4"):
                        os.replace(found_path, out_mp4)
                        found_path = out_mp4
                    else:
                        conv = subprocess.run(
                            ["ffmpeg", "-y", "-hide_banner", "-loglevel", "error", "-i", found_path, "-c", "copy", out_mp4],
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=600
                        )
                        if conv.returncode == 0 and os.path.isfile(out_mp4) and os.path.getsize(out_mp4) >= 50000:
                            try: os.remove(found_path)
                            except Exception: pass
                            found_path = out_mp4
                        else:
                            os.replace(found_path, out_mp4)
                            found_path = out_mp4

        if proc.returncode == 0 and found_path and os.path.isfile(out_mp4) and os.path.getsize(out_mp4) >= 50000:
            mb = os.path.getsize(out_mp4) / (1024 * 1024)
            dt = max(1.0, time.time() - t0)
            mode = "COOKIES" if (use_cookies and has_cookies) else "POT-COOKIELESS"
            log(f"Downloaded [{mode}] {mb:.1f} MB in {dt:.0f}s ({mb/dt:.1f} MB/s) | {url}")
            return True, ""
        leftover = [f"{os.path.basename(p)}({os.path.getsize(p)//1048576}MB)" for p in glob.glob(stem + "*") if os.path.isfile(p)]
        raw_err = (proc.stderr.decode("utf-8", "replace") or proc.stdout.decode("utf-8", "replace"))[-260:].strip()
        return False, f"rc={proc.returncode} files={leftover} | {raw_err}"

    if src_type == "youtube":
        # Priority 1: Cookieless PO Token (never expires!)
        ok, err = _run_ytdlp(use_cookies=False)
        if ok:
            return qlabel
        # Priority 2: Optional cookies fallback (e.g. age-restricted videos)
        err_low = err.lower()
        if has_cookies and not any(k in err_low for k in ("available in your country", "available in viet nam", "content isn't available", "video unavailable", "private video", "has been removed")):
            log(f"🍪 PO Token retry with optional cookies -> {url}")
            ok_c, err_c = _run_ytdlp(use_cookies=True)
            if ok_c:
                return qlabel
            err = err_c
    else:
        ok, err = _run_ytdlp(use_cookies=has_cookies)
        if ok:
            return qlabel
        # If quality=best exceeded max-filesize (e.g. only audio .m4a downloaded), retry at 720p automatically!
        if QUALITY != "720p" and "rc=0" in err:
            fmt, qlabel = choose_format("720p")
            log(f"📉 {QUALITY} exceeded filesize or missed video track -> retrying at 720p: {url}")
            ok2, err2 = _run_ytdlp(use_cookies=has_cookies)
            if ok2:
                return qlabel
            err = err2

    raise RuntimeError(f"yt-dlp failed ({err})")


def remux_faststart(in_mp4: str, out_mp4: str) -> str:
    cmd = ["ffmpeg", "-y", "-hide_banner", "-loglevel", "error", "-i", in_mp4, "-c", "copy", "-movflags", "+faststart", out_mp4]
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=600)
    if proc.returncode == 0 and os.path.isfile(out_mp4) and os.path.getsize(out_mp4) > 50000:
        return out_mp4
    return in_mp4


def clean_ascii_title(title: str, fallback: str = "") -> str:
    s = str(title or "").replace("đ", "d").replace("Đ", "D")
    s = unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode("ascii")
    s = re.sub(r"\s+", " ", s).strip()
    return s or fallback


def upload_to_archive(mp4_path: str, bucket: str, filename: str, title: str, access_key: str, secret_key: str) -> str:
    url = f"https://s3.us.archive.org/{bucket}/{filename}"
    fsize = os.path.getsize(mp4_path)
    safe_title = clean_ascii_title(title, bucket)
    headers = {
        "Authorization": f"LOW {access_key}:{secret_key}",
        "Content-Type": "video/mp4",
        "Content-Length": str(fsize),
        "x-archive-auto-make-bucket": "1",
        "x-archive-meta-mediatype": "movies",
        "x-archive-meta-title": safe_title[:120],
        "x-archive-meta-collection": "opensource_movies",
        "x-archive-queue-derive": "0",
        "x-amz-auto-make-bucket": "1",
    }
    t0 = time.time()
    mb = fsize / (1024 * 1024)
    with open(mp4_path, "rb") as fp:
        resp = requests.put(url, data=fp, headers=headers, timeout=2400)
    if resp.status_code not in (200, 201, 204):
        raise RuntimeError(f"Archive HTTP {resp.status_code}: {resp.text[:200]}")
    dt = max(1.0, time.time() - t0)
    log(f"Uploaded {mb:.1f} MB in {dt:.0f}s ({mb/dt:.1f} MB/s) -> {bucket}/{filename}")
    return f"https://archive.org/download/{bucket}/{filename}"


def direct_upload_filemoon(mp4_path: str, title: str = ""):
    """Direct 2-step binary upload to Filemoon/Byse (bypasses stalled Remote Upload queue!)."""
    if not FILEMOON_API_KEY or not os.path.isfile(mp4_path):
        return "", ""
    try:
        r = requests.get("https://api.byse.sx/upload/server", params={"key": FILEMOON_API_KEY}, headers={"User-Agent": "Mozilla/5.0"}, timeout=25)
        d = r.json()
        upload_url = str(d.get("result") or "").strip() if isinstance(d, dict) else ""
        if not upload_url.startswith("http"):
            log(f"⚠️ Filemoon /upload/server invalid: {str(d)[:140]}")
            return "", ""

        t0 = time.time()
        mb = os.path.getsize(mp4_path) / (1024 * 1024)
        safe_title = clean_ascii_title(title)[:100]
        # Use curl -F for zero-RAM streaming multipart upload (handles multi-GB files cleanly!)
        cmd = [
            "curl", "-sS", "-m", "2400",
            "-F", f"key={FILEMOON_API_KEY}",
            "-F", f"file=@{mp4_path}",
        ]
        if safe_title:
            cmd += ["-F", f"file_title={safe_title}"]
        cmd.append(upload_url)
        proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=2460)
        raw_out = proc.stdout.decode("utf-8", "replace").strip()
        if proc.returncode != 0 or not raw_out:
            log(f"⚠️ Filemoon direct upload curl err (rc={proc.returncode}): {proc.stderr.decode('utf-8','replace')[:160]}")
            return "", ""
        res_json = __import__("json").loads(raw_out)
        files = res_json.get("files") if isinstance(res_json, dict) else None
        filecode = ""
        if isinstance(files, list) and files and isinstance(files[0], dict):
            filecode = str(files[0].get("filecode") or files[0].get("file_code") or "").strip()
        elif isinstance(res_json, dict) and isinstance(res_json.get("result"), dict):
            filecode = str(res_json["result"].get("filecode") or "").strip()
        if filecode:
            dt = max(1.0, time.time() - t0)
            embed_url = FILEMOON_EMBED_HOST + filecode
            log(f"🚀 Direct Upload [Filemoon] {mb:.1f} MB in {dt:.0f}s ({mb/dt:.1f} MB/s) -> {embed_url}")
            return embed_url, "Server 3 (Filemoon)"
        log(f"⚠️ Filemoon direct upload no filecode: {raw_out[:180]}")
    except Exception as ex:
        log(f"⚠️ Direct Upload [Filemoon] ERR: {str(ex).replace(FILEMOON_API_KEY, '***')[:180]}")
    return "", ""


def remote_upload_srv3(archive_url: str, title: str = ""):
    """Fallback Remote Upload for StreamWish (or Filemoon if direct upload unavailable)."""
    if not archive_url.startswith("http") or not STREAMWISH_API_KEY:
        return "", ""
    try:
        r = requests.get("https://api.streamwish.com/api/upload/url", params={"key": STREAMWISH_API_KEY, "url": archive_url}, headers={"User-Agent": "Mozilla/5.0"}, timeout=25)
        d = r.json()
        res = d.get("result") if isinstance(d, dict) else None
        filecode = str(res.get("filecode") or res.get("file_code") or "").strip() if isinstance(res, dict) else ""
        if filecode:
            embed_url = STREAMWISH_EMBED_HOST + filecode
            log(f"🚀 Remote Upload [StreamWish] OK -> {embed_url}")
            return embed_url, "Server 3 (StreamWish)"
        log(f"⚠️ Remote Upload [StreamWish] no filecode: {str(d)[:140]}")
    except Exception as ex:
        log(f"⚠️ Remote Upload [StreamWish] ERR: {str(ex).replace(STREAMWISH_API_KEY, '***')[:180]}")
    return "", ""


def direct_upload_earnvids(mp4_path: str, title: str = ""):
    """Direct 2-step binary upload to EarnVids/Vidhide (Server 4)."""
    if not EARNVIDS_API_KEY or not os.path.isfile(mp4_path):
        return "", ""
    try:
        r = requests.get("https://earnvidsapi.com/api/upload/server", params={"key": EARNVIDS_API_KEY}, headers={"User-Agent": "Mozilla/5.0"}, timeout=25)
        d = r.json()
        upload_url = str(d.get("result") or "").strip() if isinstance(d, dict) else ""
        if not upload_url.startswith("http"):
            log(f"⚠️ EarnVids /upload/server invalid: {str(d)[:140]}")
            return "", ""
        t0 = time.time()
        mb = os.path.getsize(mp4_path) / (1024 * 1024)
        safe_title = clean_ascii_title(title)[:100]
        cmd = ["curl", "-sS", "-m", "2400", "-F", f"key={EARNVIDS_API_KEY}", "-F", f"file=@{mp4_path}"]
        if safe_title:
            cmd += ["-F", f"file_title={safe_title}"]
        cmd.append(upload_url)
        proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=2460)
        raw_out = proc.stdout.decode("utf-8", "replace").strip()
        if proc.returncode != 0 or not raw_out:
            return "", ""
        res_json = __import__("json").loads(raw_out)
        files = res_json.get("files") if isinstance(res_json, dict) else None
        filecode = ""
        if isinstance(files, list) and files and isinstance(files[0], dict):
            filecode = str(files[0].get("filecode") or files[0].get("file_code") or "").strip()
        if filecode:
            dt = max(1.0, time.time() - t0)
            embed_url = EARNVIDS_EMBED_HOST + filecode
            log(f"🔥 Direct Upload [EarnVids S4] {mb:.1f} MB in {dt:.0f}s ({mb/dt:.1f} MB/s) -> {embed_url}")
            return embed_url, "Server 4 (EarnVids)"
    except Exception as ex:
        log(f"⚠️ Direct Upload [EarnVids] ERR: {str(ex).replace(EARNVIDS_API_KEY, '***')[:180]}")
    return "", ""


def direct_upload_voe(mp4_path: str, title: str = ""):
    """Direct 2-step binary upload to VOE.sx (Server 5)."""
    if not VOE_API_KEY or not os.path.isfile(mp4_path):
        return "", ""
    try:
        r = requests.get("https://voe.sx/api/upload/server", params={"key": VOE_API_KEY}, headers={"User-Agent": "Mozilla/5.0"}, timeout=25)
        d = r.json()
        upload_url = str(d.get("result") or "").strip() if isinstance(d, dict) else ""
        if not upload_url.startswith("http"):
            log(f"⚠️ VOE /upload/server invalid: {str(d)[:140]}")
            return "", ""
        t0 = time.time()
        mb = os.path.getsize(mp4_path) / (1024 * 1024)
        cmd = ["curl", "-sS", "-m", "2400", "-F", f"key={VOE_API_KEY}", "-F", f"file=@{mp4_path}", upload_url]
        proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=2460)
        raw_out = proc.stdout.decode("utf-8", "replace").strip()
        if proc.returncode != 0 or not raw_out:
            return "", ""
        res_json = __import__("json").loads(raw_out)
        filecode = ""
        if isinstance(res_json, dict) and isinstance(res_json.get("file"), dict):
            filecode = str(res_json["file"].get("file_code") or res_json["file"].get("filecode") or "").strip()
        elif isinstance(res_json, dict) and isinstance(res_json.get("files"), list) and res_json["files"]:
            filecode = str(res_json["files"][0].get("file_code") or res_json["files"][0].get("filecode") or "").strip()
        if filecode:
            dt = max(1.0, time.time() - t0)
            embed_url = VOE_EMBED_HOST + filecode
            log(f"💎 Direct Upload [VOE S5] {mb:.1f} MB in {dt:.0f}s ({mb/dt:.1f} MB/s) -> {embed_url}")
            return embed_url, "Server 5 (VOE)"
    except Exception as ex:
        log(f"⚠️ Direct Upload [VOE] ERR: {str(ex).replace(VOE_API_KEY, '***')[:180]}")
    return "", ""


def sync_to_gocda(slug: str, ep: dict, archive_url: str = "", srv3_url: str = "", srv3_name: str = "", srv4_url: str = "", srv4_name: str = "", srv5_url: str = "", srv5_name: str = "") -> bool:
    payload = {
        "token": SYNC_TOKEN,
        "movie_slug": slug,
        "video_id": str(ep.get("video_id") or ""),
        "fb_url": str(ep.get("fb_url") or ""),
        "ep_slug": str(ep.get("slug") or ""),
        "ep_name": str(ep.get("name") or ""),
    }
    if archive_url:
        payload["archive_url"] = archive_url
    if srv3_url:
        payload["srv3_url"] = srv3_url
        payload["srv3_name"] = srv3_name or "Server 3 (Siêu Nhanh)"
    if srv4_url:
        payload["srv4_url"] = srv4_url
        payload["srv4_name"] = srv4_name or "Server 4 (EarnVids)"
    if srv5_url:
        payload["srv5_url"] = srv5_url
        payload["srv5_name"] = srv5_name or "Server 5 (VOE)"
    r = requests.post(GOCDA_SYNC_URL, json=payload, timeout=30)
    log(f"Sync GocDa.net -> HTTP {r.status_code} {r.text[:140]}")
    return r.status_code == 200


def main():
    if not SYNC_TOKEN:
        log("ERROR: Missing SYNC_TOKEN secret!")
        sys.exit(1)
    archive_keys = parse_archive_keys(ARCHIVE_KEYS_RAW)
    if not archive_keys:
        log("ERROR: Missing ARCHIVE_KEYS secret (format: ACCESS_KEY:SECRET_KEY per line)!")
        sys.exit(1)

    os.makedirs(TMP_DIR, exist_ok=True)
    has_cookies = bool(COOKIE_FILE and os.path.isfile(COOKIE_FILE) and os.path.getsize(COOKIE_FILE) > 50)
    log(f"Starting GitHub Actions Turbo Mirror | keys={len(archive_keys)} | cookies={has_cookies} | quality={QUALITY} | source={SOURCE_MODE} | order={ORDER_MODE} | shard={WORKER_ID+1}/{TOTAL_WORKERS} | free={free_gb('/'):.1f}GB")

    movies = fetch_all_movies()

    # Step 0: Optional Remote Upload backfill (only for StreamWish; Filemoon uses Direct Upload on new files to avoid 0% Remote Queue stall)
    if STREAMWISH_API_KEY and WORKER_ID == 0:
        bf_count = 0
        for m in movies:
            slug = str(m.get("slug") or "")
            mname = str(m.get("name") or slug)
            for ei, ep in enumerate(m.get("episodes") or []):
                au = str(ep.get("archive_url") or "").strip()
                s3 = str(ep.get("srv3_url") or "").strip()
                if au.startswith("http") and not s3.startswith("http"):
                    srv3_url, srv3_name = remote_upload_srv3(au, mname)
                    if srv3_url:
                        sync_to_gocda(slug, ep, archive_url=au, srv3_url=srv3_url, srv3_name=srv3_name)
                        bf_count += 1
                        time.sleep(0.4)
                        if bf_count >= 100:
                            break
            if bf_count >= 100:
                break
        if bf_count > 0:
            log(f"🚀 Backfilled {bf_count} existing Archive.org episode(s) -> Server 3!")

    candidates = []
    for m in movies:
        slug = str(m.get("slug") or "")
        mname = str(m.get("name") or slug)
        ts_val = int(m.get("updated_at") or m.get("created_at") or 0)
        for ei, ep in enumerate(m.get("episodes") or []):
            if str(ep.get("archive_url") or "").startswith("http"):
                continue
            src_type, src_url, ep_key = ep_source_url(ep)
            if not src_url:
                continue
            if SOURCE_MODE != "all" and src_type != SOURCE_MODE:
                continue
            candidates.append((parse_dur(ep.get("duration")), ts_val, slug, mname, ei, ep, src_type, src_url, ep_key))

    if ORDER_MODE == "shortest_first":
        candidates.sort(key=lambda x: (0 if x[6] == "facebook" else 1, x[0], -x[1]))
    elif ORDER_MODE == "reverse_newest":
        candidates.sort(key=lambda x: (0 if x[6] == "facebook" else 1, x[1]))
    else:
        # newest_first: ưu tiên Facebook (0% lỗi bot/geo) rồi đến phim YT mới (bỏ qua 15 tập đầu cho VPS phụ)
        fb_cands = [c for c in candidates if c[6] == "facebook"]
        yt_cands = [c for c in candidates if c[6] != "facebook"]
        fb_cands.sort(key=lambda x: -x[1])
        yt_cands.sort(key=lambda x: -x[1])
        if len(yt_cands) > 40:
            yt_cands = yt_cands[15:]
        candidates = fb_cands + yt_cands

    if TOTAL_WORKERS > 1:
        candidates = [c for idx, c in enumerate(candidates) if idx % TOTAL_WORKERS == WORKER_ID]

    log(f"Queue ready: {len(candidates)} pending episodes for shard {WORKER_ID+1}/{TOTAL_WORKERS} (limit={MAX_EPISODES})")

    def upload_worker(task):
        slug, mname, ei, ep, src_type, ep_key, uid, final_mp4 = task
        try:
            filename = f"ep{ei+1}_{ep_key}.mp4"
            with RR_LOCK:
                rr_start = RR_IDX[0] % len(archive_keys)
                RR_IDX[0] = (RR_IDX[0] + 1) % len(archive_keys)

            archive_url = ""
            last_err = None
            for offset in range(len(archive_keys)):
                ki = (rr_start + offset) % len(archive_keys)
                kp = archive_keys[ki]
                ktag = hashlib.md5(kp["access"].encode()).hexdigest()[:4]
                bucket = f"pk-hh3d-{ktag}-" + hashlib.md5(slug.encode()).hexdigest()[:10]
                try:
                    archive_url = upload_to_archive(final_mp4, bucket, filename, mname, kp["access"], kp["secret"])
                    break
                except Exception as ex:
                    last_err = ex
                    log(f"Key #{ki+1} failed: {ex} -> trying next key...")
            if not archive_url:
                raise RuntimeError(f"All keys failed: {last_err}")

            srv3_url, srv3_name = "", ""
            if FILEMOON_API_KEY:
                srv3_url, srv3_name = direct_upload_filemoon(final_mp4, mname)
            if not srv3_url and STREAMWISH_API_KEY:
                srv3_url, srv3_name = remote_upload_srv3(archive_url, mname)
            srv4_url, srv4_name = "", ""
            if EARNVIDS_API_KEY:
                srv4_url, srv4_name = direct_upload_earnvids(final_mp4, mname)
            srv5_url, srv5_name = "", ""
            if VOE_API_KEY:
                srv5_url, srv5_name = direct_upload_voe(final_mp4, mname)
            sync_to_gocda(slug, ep, archive_url=archive_url, srv3_url=srv3_url, srv3_name=srv3_name, srv4_url=srv4_url, srv4_name=srv4_name, srv5_url=srv5_url, srv5_name=srv5_name)
            with PRINT_LOCK:
                STATS["ok"] += 1
            log(f"SUCCESS [{STATS['ok']}/{MAX_EPISODES}] {slug} ep#{ei+1} | S2=OK | S3={'OK' if srv3_url else 'OFF'} | S4={'OK' if srv4_url else 'OFF'} | S5={'OK' if srv5_url else 'OFF'} -> {archive_url}")
        except Exception as ex:
            with PRINT_LOCK:
                STATS["fail"] += 1
            log(f"UPLOAD FAIL {slug} ep#{ei+1}: {ex}")
        finally:
            for p in glob.glob(os.path.join(TMP_DIR, f"*{uid}*")):
                try:
                    os.remove(p)
                except Exception:
                    pass

    pool = concurrent.futures.ThreadPoolExecutor(max_workers=min(UPLOAD_WORKERS, len(archive_keys)))
    pending = []
    dispatched = 0
    consecutive_fails = 0

    try:
        for _, _, slug, mname, ei, ep, src_type, src_url, ep_key in candidates:
            if dispatched >= MAX_EPISODES:
                break
            if (time.time() - START_TIME) >= MAX_RUNTIME_SEC:
                log("Soft runtime limit reached — finishing active uploads gracefully...")
                break
            if consecutive_fails >= 15:
                log("Too many consecutive download failures (check YT_COOKIES secret) — stopping early.")
                break

            while len(pending) >= UPLOAD_WORKERS + 1 or free_gb("/") < 4.0:
                if not pending:
                    break
                _, pending_set = concurrent.futures.wait(pending, return_when=concurrent.futures.FIRST_COMPLETED)
                pending = list(pending_set)

            uid = hashlib.md5(f"{slug}|{ei}|{src_url}".encode()).hexdigest()[:10] + "_" + ep_key
            raw_mp4 = os.path.join(TMP_DIR, f"raw_{uid}.mp4")
            fast_mp4 = os.path.join(TMP_DIR, f"fast_{uid}.mp4")
            try:
                log(f"Processing [{dispatched+1}/{MAX_EPISODES}] {src_type.upper()} | {slug} ep#{ei+1}")
                download_video(src_type, src_url, raw_mp4)
                final_mp4 = remux_faststart(raw_mp4, fast_mp4)
                if final_mp4 == fast_mp4 and os.path.exists(raw_mp4):
                    try:
                        os.remove(raw_mp4)
                    except Exception:
                        pass
                pending.append(pool.submit(upload_worker, (slug, mname, ei, ep, src_type, ep_key, uid, final_mp4)))
                dispatched += 1
                consecutive_fails = 0
            except Exception as ex:
                err_low = str(ex).lower()
                is_dead_video = any(k in err_low for k in (
                    "content isn't available", "video unavailable", "private video",
                    "has been removed", "account associated with this video", "members-only"
                ))
                is_geo_vn = ("available in your country" in err_low) or ("available in viet nam" in err_low)
                if not is_dead_video and not is_geo_vn:
                    consecutive_fails += 1
                with PRINT_LOCK:
                    STATS["fail"] += 1
                tag = "[GEO-VN] " if is_geo_vn else ("[DEAD] " if is_dead_video else "")
                log(f"SKIP {tag}{slug} ep#{ei+1}: {ex}")
                for p in glob.glob(os.path.join(TMP_DIR, f"*{uid}*")):
                    try:
                        os.remove(p)
                    except Exception:
                        pass

        if pending:
            log(f"Waiting for {len(pending)} remaining upload(s)...")
            concurrent.futures.wait(pending)
    finally:
        pool.shutdown(wait=True)

    log(f"FINISHED: mirrored={STATS['ok']}, failed={STATS['fail']}, elapsed={(time.time()-START_TIME)/60:.1f}m")


if __name__ == "__main__":
    main()
