import io
import json
import os
import re
import time
from datetime import datetime, timedelta, timezone

import requests
from google.auth.transport.requests import Request
from google.oauth2 import service_account
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseDownload, MediaIoBaseUpload

IST = timezone(timedelta(hours=5, minutes=30))
GRAPH_BASE = "https://graph.facebook.com/v22.0"
RUPLOAD_BASE = "https://rupload.facebook.com/ig-api-upload/v22.0"
MAX_RETRIES_PER_ROW = 5
YT_DAILY_CAP_PER_PROJECT = 6

SCOPES = [
    "https://www.googleapis.com/auth/spreadsheets",
    "https://www.googleapis.com/auth/drive",
]


def get_google_clients():
    sa_info = json.loads(os.environ["GOOGLE_SERVICE_ACCOUNT_JSON"])
    creds = service_account.Credentials.from_service_account_info(sa_info, scopes=SCOPES)
    sheets = build("sheets", "v4", credentials=creds)
    drive = build("drive", "v3", credentials=creds)
    return sheets, drive


def get_youtube_clients():
    clients = []
    suffixes = ["", "_2", "_3"]
    for sfx in suffixes:
        cid = os.environ.get(f"YT_CLIENT_ID{sfx}", "").strip()
        csec = os.environ.get(f"YT_CLIENT_SECRET{sfx}", "").strip()
        rtok = os.environ.get(f"YT_REFRESH_TOKEN{sfx}", "").strip()
        if cid and csec and rtok:
            creds = Credentials(
                token=None,
                refresh_token=rtok,
                token_uri="https://oauth2.googleapis.com/token",
                client_id=cid,
                client_secret=csec,
                scopes=["https://www.googleapis.com/auth/youtube.upload"],
            )
            creds.refresh(Request())
            yt = build("youtube", "v3", credentials=creds)
            clients.append({"service": yt, "uploads_left": YT_DAILY_CAP_PER_PROJECT})
    return clients


def download_drive_file(drive, file_id: str) -> bytes:
    request = drive.files().get_media(fileId=file_id)
    fh = io.BytesIO()
    downloader = MediaIoBaseDownload(fh, request)
    done = False
    while not done:
        _, done = getattr(downloader, "next_chunk")()
    return fh.getvalue()


def update_ig_row(sheets, spreadsheet_id: str, row_num: int, status: str, ig_id: str = "", posted_at: str = "", error_log: str = ""):
    sheets.spreadsheets().values().update(
        spreadsheetId=spreadsheet_id,
        range=f"Queue!F{row_num}:I{row_num}",
        valueInputOption="RAW",
        body={"values": [[status, ig_id, posted_at, error_log[:500]]]},
    ).execute()


def update_yt_row(sheets, spreadsheet_id: str, row_num: int, yt_status: str, yt_video_id: str = ""):
    sheets.spreadsheets().values().update(
        spreadsheetId=spreadsheet_id,
        range=f"Queue!J{row_num}:K{row_num}",
        valueInputOption="RAW",
        body={"values": [[yt_status[:200], yt_video_id]]},
    ).execute()


def wait_for_container(creation_id: str, token: str, timeout_sec: int = 180):
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        r = requests.request(
            "GET",
            f"{GRAPH_BASE}/{creation_id}",
            params={"fields": "status_code,status", "access_token": token},
            timeout=30,
        )
        data = r.json()
        code = data.get("status_code")
        if code == "FINISHED":
            return
        if code in ("ERROR", "EXPIRED"):
            raise RuntimeError(f"Container processing failed: {data}")
        time.sleep(6)
    raise RuntimeError("Timed out waiting for Instagram container processing")


def publish_container(ig_user_id: str, token: str, creation_id: str) -> str:
    r = requests.request(
        "POST",
        f"{GRAPH_BASE}/{ig_user_id}/media_publish",
        data={"creation_id": creation_id, "access_token": token},
        timeout=60,
    )
    if r.status_code != 200:
        raise RuntimeError(f"Publish failed ({r.status_code}): {r.text}")
    return str(r.json()["id"])


def upload_via_resumable(ig_user_id: str, token: str, caption: str, video_bytes: bytes) -> str:
    r1 = requests.request(
        "POST",
        f"{GRAPH_BASE}/{ig_user_id}/media",
        data={
            "media_type": "REELS",
            "upload_type": "resumable",
            "caption": caption,
            "share_to_feed": "True",
            "access_token": token,
        },
        timeout=60,
    )
    if r1.status_code != 200:
        raise RuntimeError(f"Create container failed ({r1.status_code}): {r1.text}")
    creation_id = r1.json()["id"]

    r2 = requests.request(
        "POST",
        f"{RUPLOAD_BASE}/{creation_id}",
        headers={
            "Authorization": f"OAuth {token}",
            "offset": "0",
            "file_size": str(len(video_bytes)),
            "Content-Type": "application/octet-stream",
        },
        data=video_bytes,
        timeout=180,
    )
    if r2.status_code != 200:
        raise RuntimeError(f"Binary upload failed ({r2.status_code}): {r2.text}")

    wait_for_container(creation_id, token)
    return publish_container(ig_user_id, token, creation_id)


def upload_via_drive_url(drive, file_id: str, ig_user_id: str, token: str, caption: str) -> str:
    perm = drive.permissions().create(
        fileId=file_id,
        body={"type": "anyone", "role": "reader"},
        fields="id",
    ).execute()
    perm_id = perm["id"]
    try:
        video_url = f"https://drive.google.com/uc?export=download&confirm=t&id={file_id}"
        r1 = requests.request(
            "POST",
            f"{GRAPH_BASE}/{ig_user_id}/media",
            data={
                "media_type": "REELS",
                "video_url": video_url,
                "caption": caption,
                "share_to_feed": "True",
                "access_token": token,
            },
            timeout=60,
        )
        if r1.status_code != 200:
            raise RuntimeError(f"video_url container failed ({r1.status_code}): {r1.text}")
        creation_id = r1.json()["id"]
        wait_for_container(creation_id, token, timeout_sec=240)
        return publish_container(ig_user_id, token, creation_id)
    finally:
        try:
            drive.permissions().delete(fileId=file_id, permissionId=perm_id).execute()
        except Exception:
            pass


def post_reel_with_fallback(drive, file_id: str, ig_user_id: str, token: str, caption: str, cached_bytes=None) -> str:
    video_bytes = cached_bytes if cached_bytes is not None else download_drive_file(drive, file_id)
    last_err = None
    for attempt in range(2):
        try:
            return upload_via_resumable(ig_user_id, token, caption, video_bytes)
        except Exception as e:
            last_err = e
            print(f"Resumable attempt {attempt + 1} failed: {e}")
            time.sleep(8)

    print("Switching to Google Drive video_url fallback...")
    try:
        return upload_via_drive_url(drive, file_id, ig_user_id, token, caption)
    except Exception as fallback_err:
        raise RuntimeError(f"Resumable: {last_err} | Fallback: {fallback_err}")


def upload_youtube_short(yt_service, topic: str, caption: str, video_bytes: bytes) -> str:
    clean_title = (topic or "VYRO Telugu News").strip()
    if len(clean_title) > 90:
        clean_title = clean_title[:87] + "..."
    title = f"{clean_title} #Shorts"
    description = f"{caption}\n\n#Shorts #VYROTelugu"

    body = {
        "snippet": {
            "title": title,
            "description": description[:4900],
            "categoryId": "25",
            "defaultLanguage": "te",
        },
        "status": {
            "privacyStatus": "public",
            "selfDeclaredMadeForKids": False,
        },
    }
    media = MediaIoBaseUpload(io.BytesIO(video_bytes), mimetype="video/mp4", chunksize=1024 * 1024, resumable=True)
    request = yt_service.videos().insert(part="snippet,status", body=body, media_body=media)
    response = None
    while response is None:
        _, response = getattr(request, "next_chunk")()
    return str(response["id"])


def parse_retry_count(text: str) -> int:
    matches = re.findall(r"Retry\s+(\d+)/", text or "")
    return int(matches[0]) if matches else 0


def post_to_facebook_page(fb_page_id: str, token: str, caption: str, video_bytes: bytes):
    if not fb_page_id:
        return
    r = requests.request(
        "POST",
        f"{GRAPH_BASE}/{fb_page_id}/videos",
        data={"description": caption, "access_token": token},
        files={"source": ("reel.mp4", video_bytes, "video/mp4")},
        timeout=180,
    )
    if r.status_code != 200:
        raise RuntimeError(f"FB Page publish failed ({r.status_code}): {r.text}")
    print(f"FB Page POSTED: {r.json().get('id')}")


def main():
    sheets, drive = get_google_clients()
    spreadsheet_id = os.environ["SPREADSHEET_ID"]
    max_per_day = int(os.environ.get("MAX_POSTS_PER_PAGE_PER_DAY", "60"))
    post_gap_seconds = int(os.environ.get("POST_GAP_SECONDS", "600"))

    pages = {
        "EN": (os.environ["IG_USER_ID_EN"], os.environ["META_ACCESS_TOKEN_EN"], os.environ.get("FB_PAGE_ID_EN", "").strip()),
        "TE": (os.environ["IG_USER_ID_TE"], os.environ["META_ACCESS_TOKEN_TE"], os.environ.get("FB_PAGE_ID_TE", "").strip()),
    }
    if os.environ.get("IG_USER_ID_HI") and os.environ.get("META_ACCESS_TOKEN_HI"):
        pages["HI"] = (os.environ["IG_USER_ID_HI"], os.environ["META_ACCESS_TOKEN_HI"], os.environ.get("FB_PAGE_ID_HI", "").strip())

    res = sheets.spreadsheets().values().get(
        spreadsheetId=spreadsheet_id,
        range="Queue!A1:K500",
    ).execute()
    rows = res.get("values", [])
    if len(rows) <= 1:
        print("Queue is empty.")
        return

    now_ist = datetime.fromtimestamp(time.time(), IST)
    today_str = now_ist.strftime("%Y-%m-%d")

    posted_today = {p: 0 for p in pages}
    for row in rows[1:]:
        row_padded = row + [""] * (11 - len(row))
        page, status, posted_at = row_padded[0].strip().upper(), row_padded[5].strip().upper(), row_padded[7].strip()
        if page in posted_today and status == "POSTED" and posted_at.startswith(today_str):
            posted_today[page] += 1

    last_posted_at = {p: None for p in pages}
    video_cache = {}

    # 1. Instagram Reels Posting (EN, TE & HI)
    for idx, row in enumerate(rows[1:], start=2):
        row_padded = row + [""] * (11 - len(row))
        page = row_padded[0].strip().upper()
        topic = row_padded[1].strip()
        caption = row_padded[2].strip()
        file_id = row_padded[3].strip()
        sched_str = row_padded[4].strip()
        status = row_padded[5].strip().upper()
        prev_error = row_padded[8].strip()

        if status != "READY" or page not in pages or not file_id:
            continue

        if posted_today[page] >= max_per_day:
            print(f"Row {idx} ({page}): daily IG cap {max_per_day} reached.")
            continue

        if sched_str:
            try:
                sched_dt = datetime.strptime(sched_str[:16], "%Y-%m-%d %H:%M").replace(tzinfo=IST)
                if sched_dt > datetime.fromtimestamp(time.time(), IST):
                    continue
            except ValueError:
                pass

        last_ts = last_posted_at.get(page)
        if last_ts is not None and post_gap_seconds > 0:
            remaining = post_gap_seconds - (time.time() - last_ts)
            if remaining > 0:
                print(f"Waiting {remaining / 60:.1f} min before next {page} IG Reel (Row {idx})...")
                time.sleep(remaining)

        ig_user_id, token, fb_page_id = pages[page]
        print(f"Posting Row {idx} ({page}) to Instagram: {topic}")
        update_ig_row(sheets, spreadsheet_id, idx, "UPLOADING", "", "", prev_error)

        try:
            if file_id not in video_cache:
                video_cache[file_id] = download_drive_file(drive, file_id)
            ig_post_id = post_reel_with_fallback(drive, file_id, ig_user_id, token, caption, cached_bytes=video_cache[file_id])
            posted_at = datetime.fromtimestamp(time.time(), IST).strftime("%Y-%m-%d %H:%M:%S")
            update_ig_row(sheets, spreadsheet_id, idx, "POSTED", ig_post_id, posted_at, "")
            posted_today[page] += 1
            last_posted_at[page] = time.time()
            print(f"Row {idx} IG POSTED: {ig_post_id}")
            try:
                post_to_facebook_page(fb_page_id, token, caption, video_cache[file_id])
            except Exception as fb_err:
                print(f"Row {idx} FB Page warning (IG unaffected): {fb_err}")
        except Exception as e:
            retries = parse_retry_count(prev_error) + 1
            if retries < MAX_RETRIES_PER_ROW:
                err_msg = f"Retry {retries}/{MAX_RETRIES_PER_ROW}: {e}"
                update_ig_row(sheets, spreadsheet_id, idx, "READY", "", "", err_msg)
                print(f"Row {idx} IG failed, auto-requeued ({retries}/{MAX_RETRIES_PER_ROW}): {e}")
            else:
                err_msg = f"Retry {retries}/{MAX_RETRIES_PER_ROW} (Final): {e}"
                update_ig_row(sheets, spreadsheet_id, idx, "FAILED", "", "", err_msg)
                print(f"Row {idx} IG marked FAILED: {e}")

    # 2. YouTube Shorts Auto-Posting (TE only)
    try:
        yt_clients = get_youtube_clients()
    except Exception as e:
        print(f"YouTube client init error (Instagram unaffected): {e}")
        return

    if not yt_clients:
        print("No YouTube credentials configured; skipping YouTube.")
        return

    for idx, row in enumerate(rows[1:], start=2):
        row_padded = row + [""] * (11 - len(row))
        page = row_padded[0].strip().upper()
        topic = row_padded[1].strip()
        caption = row_padded[2].strip()
        file_id = row_padded[3].strip()
        sched_str = row_padded[4].strip()
        ig_status = row_padded[5].strip().upper()
        yt_status = row_padded[9].strip()

        if page != "TE" or ig_status in ("EXAMPLE", "") or not file_id:
            continue
        if yt_status.upper() in ("POSTED", "SKIPPED", "FAILED"):
            continue

        if sched_str:
            try:
                sched_dt = datetime.strptime(sched_str[:16], "%Y-%m-%d %H:%M").replace(tzinfo=IST)
                if sched_dt > datetime.fromtimestamp(time.time(), IST):
                    continue
            except ValueError:
                pass

        active_client = next((c for c in yt_clients if c["uploads_left"] > 0), None)
        if not active_client:
            print("Daily YouTube upload cap reached across configured projects; remaining TE Reels will wait.")
            break

        try:
            if file_id not in video_cache:
                video_cache[file_id] = download_drive_file(drive, file_id)
            print(f"Uploading Row {idx} (TE) to YouTube Shorts: {topic}")
            yt_id = upload_youtube_short(active_client["service"], topic, caption, video_cache[file_id])
            update_yt_row(sheets, spreadsheet_id, idx, "POSTED", yt_id)
            active_client["uploads_left"] -= 1
            print(f"Row {idx} YT POSTED: https://youtube.com/shorts/{yt_id}")
            time.sleep(5)
        except Exception as e:
            err_str = str(e)
            if "quotaExceeded" in err_str or "uploadLimitExceeded" in err_str:
                active_client["uploads_left"] = 0
                print(f"YouTube quota reached on current project: {err_str}")
                continue
            retries = parse_retry_count(yt_status) + 1
            if retries < MAX_RETRIES_PER_ROW:
                update_yt_row(sheets, spreadsheet_id, idx, f"Retry {retries}/{MAX_RETRIES_PER_ROW}: {err_str}", "")
            else:
                update_yt_row(sheets, spreadsheet_id, idx, "FAILED", "")


if __name__ == "__main__":
    main()
