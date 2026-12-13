import json
import os
import time
from datetime import datetime, timedelta, timezone

import requests
from google.auth.transport.requests import Request
from google.oauth2 import service_account
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseDownload, MediaFileUpload

IST = timezone(timedelta(hours=5, minutes=30))
GRAPH_BASE = "https://graph.facebook.com/v21.0"
SHEET_TAB = "Queue"
MAX_POSTS_PER_DAY = int(os.environ.get("MAX_POSTS_PER_DAY", "30"))
POST_GAP_SECONDS = int(os.environ.get("POST_GAP_SECONDS", "600"))
MAX_RETRIES = 5


def now_ist():
    return datetime.fromtimestamp(time.time(), IST)


def parse_ist(ts_str):
    if not ts_str or not ts_str.strip():
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"):
        try:
            return datetime.strptime(ts_str.strip(), fmt).replace(tzinfo=IST)
        except ValueError:
            continue
    return None


def get_google_services():
    sa_info = json.loads(os.environ["GOOGLE_SERVICE_ACCOUNT_JSON"])
    creds = service_account.Credentials.from_service_account_info(
        sa_info,
        scopes=[
            "https://www.googleapis.com/auth/spreadsheets",
            "https://www.googleapis.com/auth/drive",
        ],
    )
    sheets = build("sheets", "v4", credentials=creds)
    drive = build("drive", "v3", credentials=creds)
    return sheets, drive


def download_drive_file(drive, file_id, dest_path):
    request = drive.files().get_media(fileId=file_id)
    with open(dest_path, "wb") as fh:
        downloader = MediaIoBaseDownload(fh, request)
        done = False
        while not done:
            _, done = getattr(downloader, "next_chunk")()


def make_drive_public(drive, file_id):
    perm = drive.permissions().create(
        fileId=file_id,
        body={"type": "anyone", "role": "reader"},
        fields="id",
    ).execute()
    return perm.get("id")


def remove_drive_permission(drive, file_id, perm_id):
    if not perm_id:
        return
    try:
        drive.permissions().delete(fileId=file_id, permissionId=perm_id).execute()
    except Exception:
        pass


def wait_for_ig_container(token, container_id, timeout_sec=240):
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        res = requests.request(
            "GET",
            f"{GRAPH_BASE}/{container_id}",
            params={"fields": "status_code,status", "access_token": token},
            timeout=30,
        ).json()
        code = res.get("status_code")
        if code == "FINISHED":
            return
        if code in ("ERROR", "EXPIRED"):
            raise RuntimeError(f"IG container failed: {res}")
        time.sleep(5)
    raise TimeoutError(f"IG container {container_id} timed out")


def publish_ig_reel(drive, file_id, ig_user_id, token, video_path, caption):
    container_id = None
    try:
        c_res = requests.request(
            "POST",
            f"{GRAPH_BASE}/{ig_user_id}/media",
            data={
                "media_type": "REELS",
                "upload_type": "resumable",
                "caption": caption,
                "share_to_feed": "true",
                "access_token": token,
            },
            timeout=60,
        ).json()
        if "id" not in c_res:
            raise RuntimeError(f"IG container create failed: {c_res}")
        container_id = c_res["id"]

        file_size = os.path.getsize(video_path)
        with open(video_path, "rb") as f:
            up_res = requests.request(
                "POST",
                f"https://rupload.facebook.com/ig-api-upload/v21.0/{container_id}",
                headers={
                    "Authorization": f"OAuth {token}",
                    "offset": "0",
                    "file_size": str(file_size),
                },
                data=f,
                timeout=180,
            ).json()
        if not up_res.get("success"):
            raise RuntimeError(f"IG resumable upload failed: {up_res}")
    except Exception as resumable_err:
        print(f"Resumable upload failed ({resumable_err}), trying Drive video_url fallback...")
        perm_id = make_drive_public(drive, file_id)
        try:
            video_url = f"https://drive.google.com/uc?export=download&id={file_id}"
            c_res = requests.request(
                "POST",
                f"{GRAPH_BASE}/{ig_user_id}/media",
                data={
                    "media_type": "REELS",
                    "video_url": video_url,
                    "caption": caption,
                    "share_to_feed": "true",
                    "access_token": token,
                },
                timeout=60,
            ).json()
            if "id" not in c_res:
                raise RuntimeError(f"video_url container failed: {c_res}")
            container_id = c_res["id"]
            wait_for_ig_container(token, container_id)
        finally:
            remove_drive_permission(drive, file_id, perm_id)
    else:
        wait_for_ig_container(token, container_id)

    pub = requests.request(
        "POST",
        f"{GRAPH_BASE}/{ig_user_id}/media_publish",
        data={"creation_id": container_id, "access_token": token},
        timeout=60,
    ).json()
    if "id" not in pub:
        raise RuntimeError(f"IG publish failed: {pub}")
    return pub["id"]


def upload_yt_short(video_path, title, description):
    creds = Credentials(
        token=None,
        refresh_token=os.environ["CZ_YT_REFRESH_TOKEN"],
        token_uri="https://oauth2.googleapis.com/token",
        client_id=os.environ["YT_CLIENT_ID"],
        client_secret=os.environ["YT_CLIENT_SECRET"],
        scopes=["https://www.googleapis.com/auth/youtube.upload"],
    )
    creds.refresh(Request())
    youtube = build("youtube", "v3", credentials=creds)

    short_title = title.strip()[:90]
    if "#shorts" not in short_title.lower():
        short_title = f"{short_title} #Shorts"[:100]

    body = {
        "snippet": {
            "title": short_title,
            "description": description,
            "categoryId": "22",
        },
        "status": {
            "privacyStatus": "public",
            "selfDeclaredMadeForKids": False,
        },
    }
    media = MediaFileUpload(video_path, mimetype="video/mp4", resumable=True)
    req = youtube.videos().insert(part="snippet,status", body=body, media_body=media)
    resp = None
    while resp is None:
        _, resp = getattr(req, "next_chunk")()
    return resp["id"]


def update_ig_cols(sheets, spreadsheet_id, row_num, status, post_id="", posted_at="", error_log=""):
    sheets.spreadsheets().values().update(
        spreadsheetId=spreadsheet_id,
        range=f"{SHEET_TAB}!F{row_num}:I{row_num}",
        valueInputOption="USER_ENTERED",
        body={"values": [[status, post_id, posted_at, error_log]]},
    ).execute()


def update_yt_cols(sheets, spreadsheet_id, row_num, yt_status, yt_id=""):
    sheets.spreadsheets().values().update(
        spreadsheetId=spreadsheet_id,
        range=f"{SHEET_TAB}!J{row_num}:K{row_num}",
        valueInputOption="USER_ENTERED",
        body={"values": [[yt_status, yt_id]]},
    ).execute()


def post_to_facebook_page(fb_page_id: str, token: str, caption: str, video_path: str):
    if not fb_page_id:
        return
    with open(video_path, "rb") as vf:
        r = requests.request(
            "POST",
            f"https://graph.facebook.com/v22.0/{fb_page_id}/videos",
            data={"description": caption, "access_token": token},
            files={"source": ("reel.mp4", vf, "video/mp4")},
            timeout=180,
        )
    if r.status_code != 200:
        raise RuntimeError(f"FB Page publish failed ({r.status_code}): {r.text}")
    print(f"FB Page POSTED: {r.json().get('id')}")


def main():
    sheets, drive = get_google_services()
    spreadsheet_id = os.environ["CZ_SPREADSHEET_ID"]
    ig_user_id = os.environ["CZ_IG_USER_ID"]
    token = os.environ["CZ_META_ACCESS_TOKEN"]
    fb_page_id = os.environ.get("CZ_FB_PAGE_ID", "").strip()

    rows = sheets.spreadsheets().values().get(
        spreadsheetId=spreadsheet_id,
        range=f"{SHEET_TAB}!A1:K",
    ).execute().get("values", [])
    if len(rows) <= 1:
        print("No rows in ClauseZero Queue.")
        return

    current_dt = now_ist()
    today_str = current_dt.strftime("%Y-%m-%d")
    posted_today = 0
    last_posted_dt = None

    for row in rows[1:]:
        padded = row + [""] * (11 - len(row))
        status, posted_at = padded[5].strip().upper(), padded[7]
        if status == "POSTED":
            p_dt = parse_ist(posted_at)
            if p_dt and p_dt.strftime("%Y-%m-%d") == today_str:
                posted_today += 1
            if p_dt and (last_posted_dt is None or p_dt > last_posted_dt):
                last_posted_dt = p_dt

    for idx, row in enumerate(rows[1:], start=2):
        padded = row + [""] * (11 - len(row))
        _, topic, caption, file_id, sched_str, status, _, _, err_log, yt_status, _ = padded
        status = status.strip().upper()
        yt_status = yt_status.strip().upper()
        file_id = file_id.strip()

        need_ig = status == "READY"
        need_yt = (status in ("READY", "POSTED")) and (yt_status == "")
        if not need_ig and not need_yt:
            continue
        if status == "EXAMPLE" or not file_id or file_id == "PASTE_DRIVE_FILE_ID_HERE":
            continue

        sched_dt = parse_ist(sched_str)
        if need_ig and sched_dt and sched_dt > current_dt:
            continue

        tmp_path = f"/tmp/cz_{idx}.mp4"
        try:
            download_drive_file(drive, file_id, tmp_path)

            if need_ig:
                if posted_today >= MAX_POSTS_PER_DAY:
                    print(f"Row {idx}: daily IG cap reached.")
                elif last_posted_dt and (now_ist() - last_posted_dt).total_seconds() < POST_GAP_SECONDS:
                    print(f"Row {idx}: waiting for 10-min IG gap.")
                else:
                    try:
                        post_id = publish_ig_reel(drive, file_id, ig_user_id, token, tmp_path, caption)
                        ts = now_ist().strftime("%Y-%m-%d %H:%M:%S")
                        update_ig_cols(sheets, spreadsheet_id, idx, "POSTED", str(post_id), ts, "")
                        posted_today += 1
                        last_posted_dt = now_ist()
                        print(f"Row {idx} IG POSTED: {topic} -> {post_id}")
                        try:
                            post_to_facebook_page(fb_page_id, token, caption, tmp_path)
                        except Exception as fb_err:
                            print(f"Row {idx} FB Page warning (IG unaffected): {fb_err}")
                    except Exception as exc:
                        retry_num = 1
                        if "Retry " in err_log:
                            try:
                                retry_num = int(err_log.split("Retry ")[1].split("/")[0]) + 1
                            except Exception:
                                retry_num = 1
                        if retry_num <= MAX_RETRIES:
                            update_ig_cols(sheets, spreadsheet_id, idx, "READY", error_log=f"Retry {retry_num}/{MAX_RETRIES}: {exc}")
                        else:
                            update_ig_cols(sheets, spreadsheet_id, idx, "FAILED", error_log=str(exc))

            if need_yt:
                try:
                    yt_id = upload_yt_short(tmp_path, topic, caption)
                    update_yt_cols(sheets, spreadsheet_id, idx, "POSTED", yt_id)
                    print(f"Row {idx} YT POSTED: {topic} -> {yt_id}")
                except Exception as exc:
                    print(f"Row {idx} YT error (will retry): {exc}")
        finally:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)


if __name__ == "__main__":
    main()
