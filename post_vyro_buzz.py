import json
import os
import time
from datetime import datetime, timedelta, timezone

import requests
from google.oauth2 import service_account
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseDownload

IST = timezone(timedelta(hours=5, minutes=30))
GRAPH_BASE = "https://graph.facebook.com/v21.0"
SHEET_TAB = "Queue"
MAX_POSTS_PER_DAY = int(os.environ.get("MAX_POSTS_PER_DAY", "30"))
POST_GAP_SECONDS = int(os.environ.get("POST_GAP_SECONDS", "3300"))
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
                    "Content-Type": "application/octet-stream",
                },
                data=f,
                timeout=300,
            ).json()
        if not up_res.get("success"):
            raise RuntimeError(f"IG rupload failed: {up_res}")

        wait_for_ig_container(token, container_id)
    except Exception as e:
        print(f"Resumable IG upload failed ({e}), retrying via temporary public Drive URL...")
        perm_id = make_drive_public(drive, file_id)
        try:
            drive_url = f"https://drive.google.com/uc?export=download&id={file_id}"
            c_res = requests.request(
                "POST",
                f"{GRAPH_BASE}/{ig_user_id}/media",
                data={
                    "media_type": "REELS",
                    "video_url": drive_url,
                    "caption": caption,
                    "share_to_feed": "true",
                    "access_token": token,
                },
                timeout=60,
            ).json()
            if "id" not in c_res:
                raise RuntimeError(f"IG URL container create failed: {c_res}")
            container_id = c_res["id"]
            wait_for_ig_container(token, container_id)
        finally:
            remove_drive_permission(drive, file_id, perm_id)

    pub_res = requests.request(
        "POST",
        f"{GRAPH_BASE}/{ig_user_id}/media_publish",
        data={"creation_id": container_id, "access_token": token},
        timeout=60,
    ).json()
    if "id" not in pub_res:
        raise RuntimeError(f"IG media_publish failed: {pub_res}")
    return pub_res["id"]


def update_row(sheets, spreadsheet_id, row_num, values_dict):
    col_map = {
        "Status": f"F{row_num}",
        "Instagram_Post_ID": f"G{row_num}",
        "Posted_At_IST": f"H{row_num}",
        "Error_Log": f"I{row_num}",
    }
    data = []
    for k, v in values_dict.items():
        if k in col_map:
            data.append({"range": f"{SHEET_TAB}!{col_map[k]}", "values": [[v]]})
    if data:
        sheets.spreadsheets().values().batchUpdate(
            spreadsheetId=spreadsheet_id,
            body={"valueInputOption": "USER_ENTERED", "data": data},
        ).execute()


def get_retry_count(error_log):
    if not error_log:
        return 0
    for part in str(error_log).split():
        if part.startswith("Retry") and "/" in part:
            try:
                return int(part.split("/")[0].replace("Retry", ""))
            except ValueError:
                pass
    return 0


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
    spreadsheet_id = os.environ["VB_SPREADSHEET_ID"]
    ig_user_id = os.environ["VB_IG_USER_ID"]
    token = os.environ["VB_META_ACCESS_TOKEN"]
    fb_page_id = os.environ.get("VB_FB_PAGE_ID", "").strip()

    sheets, drive = get_google_services()
    res = sheets.spreadsheets().values().get(
        spreadsheetId=spreadsheet_id,
        range=f"{SHEET_TAB}!A1:I1000",
    ).execute()
    rows = res.get("values", [])
    if len(rows) <= 1:
        print("No rows in VYRO Buzz Queue.")
        return

    now = now_ist()
    today_str = now.strftime("%Y-%m-%d")

    posted_today = 0
    last_posted_dt = None
    for r in rows[1:]:
        r = r + [""] * (9 - len(r))
        status = r[5].strip().upper()
        posted_at = parse_ist(r[7])
        if status == "POSTED" and posted_at:
            if posted_at.strftime("%Y-%m-%d") == today_str:
                posted_today += 1
            if last_posted_dt is None or posted_at > last_posted_dt:
                last_posted_dt = posted_at

    if posted_today >= MAX_POSTS_PER_DAY:
        print(f"Daily cap reached ({posted_today}/{MAX_POSTS_PER_DAY}).")
        return
    if last_posted_dt and (now - last_posted_dt).total_seconds() < POST_GAP_SECONDS:
        wait_rem = int(POST_GAP_SECONDS - (now - last_posted_dt).total_seconds())
        print(f"Spacing active: waiting {wait_rem}s before next VYRO Buzz post.")
        return

    for idx, r in enumerate(rows[1:], start=2):
        r = r + [""] * (9 - len(r))
        topic = r[1].strip()
        caption = r[2].strip()
        file_id = r[3].strip()
        sched_dt = parse_ist(r[4])
        status = r[5].strip().upper()
        err_log = r[8].strip()

        if status != "READY":
            continue
        if sched_dt and sched_dt > now:
            continue
        if not file_id:
            update_row(sheets, spreadsheet_id, idx, {"Status": "FAILED", "Error_Log": "Missing Drive_File_ID"})
            continue

        print(f"Processing Row {idx}: {topic}")
        update_row(sheets, spreadsheet_id, idx, {"Status": "PROCESSING"})
        video_path = f"/tmp/vb_{idx}.mp4"
        try:
            download_drive_file(drive, file_id, video_path)
            ig_id = publish_ig_reel(drive, file_id, ig_user_id, token, video_path, caption)
            posted_ts = now_ist().strftime("%Y-%m-%d %H:%M:%S")
            update_row(sheets, spreadsheet_id, idx, {
                "Status": "POSTED",
                "Instagram_Post_ID": ig_id,
                "Posted_At_IST": posted_ts,
                "Error_Log": "",
            })
            print(f"Row {idx} POSTED to IG ({ig_id}) at {posted_ts} IST.")
            try:
                post_to_facebook_page(fb_page_id, token, caption, video_path)
            except Exception as fb_err:
                print(f"Row {idx} FB Page warning (IG unaffected): {fb_err}")
        except Exception as exc:
            retries = get_retry_count(err_log) + 1
            if retries < MAX_RETRIES:
                update_row(sheets, spreadsheet_id, idx, {
                    "Status": "READY",
                    "Error_Log": f"Retry {retries}/{MAX_RETRIES}: {str(exc)[:200]}",
                })
            else:
                update_row(sheets, spreadsheet_id, idx, {
                    "Status": "FAILED",
                    "Error_Log": f"Failed after {MAX_RETRIES} retries: {str(exc)[:200]}",
                })
            raise
        finally:
            if os.path.exists(video_path):
                os.remove(video_path)
        break


if __name__ == "__main__":
    main()
