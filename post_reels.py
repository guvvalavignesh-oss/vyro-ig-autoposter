import io
import json
import os
import sys
import tempfile
import time
from datetime import datetime, timezone, timedelta

import gspread
import requests
from google.oauth2.service_account import Credentials
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseDownload

IST = timezone(timedelta(hours=5, minutes=30))
GRAPH_VERSION = os.environ.get("META_GRAPH_VERSION", "v27.0")
MAX_POSTS_PER_PAGE_PER_DAY = int(os.environ.get("MAX_POSTS_PER_PAGE_PER_DAY", "15"))
QUEUE_TAB_NAME = os.environ.get("QUEUE_TAB_NAME", "Queue")

SCOPES = [
    "https://www.googleapis.com/auth/spreadsheets",
    "https://www.googleapis.com/auth/drive.readonly",
]


def now_ist() -> datetime:
    return datetime.now(IST)


def get_google_clients():
    sa_json = os.environ["GOOGLE_SERVICE_ACCOUNT_JSON"]
    creds_info = json.loads(sa_json)
    creds = Credentials.from_service_account_info(creds_info, scopes=SCOPES)
    gc = gspread.authorize(creds)
    drive_service = build("drive", "v3", credentials=creds)
    return gc, drive_service


def download_drive_file(drive_service, file_id: str, dest_path: str) -> int:
    request = drive_service.files().get_media(fileId=file_id, supportsAllDrives=True)
    with io.FileIO(dest_path, "wb") as fh:
        downloader = MediaIoBaseDownload(fh, request, chunksize=8 * 1024 * 1024)
        done = False
        while not done:
            _, done = downloader.next_chunk()
    return os.path.getsize(dest_path)


def parse_scheduled_time(val: str):
    val = (val or "").strip()
    if not val:
        return None
    for fmt in ("%Y-%m-%d %H:%M", "%Y-%m-%d %H:%M:%S", "%d-%m-%Y %H:%M", "%Y/%m/%d %H:%M"):
        try:
            return datetime.strptime(val, fmt).replace(tzinfo=IST)
        except ValueError:
            continue
    return None


def publish_reel_resumable(ig_user_id: str, access_token: str, mp4_path: str, caption: str) -> str:
    file_size = os.path.getsize(mp4_path)

    # Step 1: Initialize resumable Reel media container
    init_url = f"https://graph.facebook.com/{GRAPH_VERSION}/{ig_user_id}/media"
    init_params = {
        "media_type": "REELS",
        "upload_type": "resumable",
        "caption": caption,
        "share_to_feed": "true",
        "access_token": access_token,
    }
    r_init = requests.post(init_url, data=init_params, timeout=60)
    if not r_init.ok:
        raise RuntimeError(f"Init container failed ({r_init.status_code}): {r_init.text}")
    init_data = r_init.json()
    container_id = init_data["id"]
    upload_uri = init_data.get(
        "uri",
        f"https://rupload.facebook.com/ig-api-upload/{GRAPH_VERSION}/{container_id}",
    )

    # Step 2: Upload raw MP4 bytes to Meta rupload endpoint
    headers = {
        "Authorization": f"OAuth {access_token}",
        "offset": "0",
        "file_size": str(file_size),
        "Content-Type": "application/octet-stream",
    }
    with open(mp4_path, "rb") as f:
        r_up = requests.post(upload_uri, headers=headers, data=f, timeout=300)
    if not r_up.ok:
        raise RuntimeError(f"Binary upload failed ({r_up.status_code}): {r_up.text}")

    # Step 3: Poll container status until FINISHED
    status_url = f"https://graph.facebook.com/{GRAPH_VERSION}/{container_id}"
    for attempt in range(30):  # up to 5 minutes
        time.sleep(10)
        r_st = requests.get(
            status_url,
            params={"fields": "status_code,status", "access_token": access_token},
            timeout=30,
        )
        if not r_st.ok:
            raise RuntimeError(f"Status poll failed ({r_st.status_code}): {r_st.text}")
        st_data = r_st.json()
        code = st_data.get("status_code")
        print(f"  [Poll {attempt + 1}] container={container_id} status={code}")
        if code == "FINISHED":
            break
        if code in ("ERROR", "EXPIRED"):
            raise RuntimeError(f"Meta processing failed: {st_data}")
    else:
        raise TimeoutError(f"Container {container_id} did not finish processing in time")

    # Step 4: Publish the container
    pub_url = f"https://graph.facebook.com/{GRAPH_VERSION}/{ig_user_id}/media_publish"
    r_pub = requests.post(
        pub_url,
        data={"creation_id": container_id, "access_token": access_token},
        timeout=60,
    )
    if not r_pub.ok:
        raise RuntimeError(f"Publish failed ({r_pub.status_code}): {r_pub.text}")
    return r_pub.json()["id"]


def main():
    spreadsheet_id = os.environ["SPREADSHEET_ID"]
    page_configs = {
        "EN": {
            "ig_user_id": os.environ.get("IG_USER_ID_EN", "").strip(),
            "access_token": os.environ.get("META_ACCESS_TOKEN_EN", "").strip(),
        },
        "TE": {
            "ig_user_id": os.environ.get("IG_USER_ID_TE", "").strip(),
            "access_token": os.environ.get("META_ACCESS_TOKEN_TE", "").strip(),
        },
    }

    gc, drive_service = get_google_clients()
    sheet = gc.open_by_key(spreadsheet_id).worksheet(QUEUE_TAB_NAME)
    all_values = sheet.get_all_values()
    if len(all_values) < 2:
        print("Queue is empty. Nothing to post.")
        return

    headers = [h.strip() for h in all_values[0]]
    col = {name: idx + 1 for idx, name in enumerate(headers)}
    required = [
        "Page",
        "Topic",
        "Caption_And_Hashtags",
        "Drive_File_ID",
        "Scheduled_Time_IST",
        "Status",
        "Instagram_Post_ID",
        "Posted_At_IST",
        "Error_Log",
    ]
    missing = [c for c in required if c not in col]
    if missing:
        raise ValueError(f"Missing required columns in '{QUEUE_TAB_NAME}': {missing}")

    current_time = now_ist()
    today_prefix = current_time.strftime("%Y-%m-%d")

    # Count already-posted Reels today per page
    posted_today = {"EN": 0, "TE": 0}
    for row in all_values[1:]:
        row_padded = row + [""] * (len(headers) - len(row))
        pg = row_padded[col["Page"] - 1].strip().upper()
        st = row_padded[col["Status"] - 1].strip().upper()
        posted_at = row_padded[col["Posted_At_IST"] - 1].strip()
        if pg in posted_today and st == "POSTED" and posted_at.startswith(today_prefix):
            posted_today[pg] += 1

    print(f"Current IST: {current_time.strftime('%Y-%m-%d %H:%M')} | Posted today: {posted_today}")

    for page_code in ("EN", "TE"):
        cfg = page_configs[page_code]
        if not cfg["ig_user_id"] or not cfg["access_token"]:
            print(f"[{page_code}] Skipping — IG_USER_ID_{page_code} or META_ACCESS_TOKEN_{page_code} not configured.")
            continue

        if posted_today[page_code] >= MAX_POSTS_PER_PAGE_PER_DAY:
            print(f"[{page_code}] Daily cap reached ({posted_today[page_code]}/{MAX_POSTS_PER_PAGE_PER_DAY}).")
            continue

        # Find first READY row for this page whose scheduled time has arrived (or is blank)
        target_row_idx = None
        target_row = None
        for idx, row in enumerate(all_values[1:], start=2):
            row_padded = row + [""] * (len(headers) - len(row))
            pg = row_padded[col["Page"] - 1].strip().upper()
            st = row_padded[col["Status"] - 1].strip().upper()
            file_id = row_padded[col["Drive_File_ID"] - 1].strip()
            if pg != page_code or st != "READY" or not file_id:
                continue
            sched_dt = parse_scheduled_time(row_padded[col["Scheduled_Time_IST"] - 1])
            if sched_dt is None or sched_dt <= current_time:
                target_row_idx = idx
                target_row = row_padded
                break

        if not target_row:
            print(f"[{page_code}] No READY Reels due right now.")
            continue

        topic = target_row[col["Topic"] - 1].strip()
        caption = target_row[col["Caption_And_Hashtags"] - 1].strip()
        file_id = target_row[col["Drive_File_ID"] - 1].strip()
        print(f"[{page_code}] Publishing row {target_row_idx}: {topic} (Drive ID: {file_id})")

        # Mark UPLOADING to prevent duplicate posts
        sheet.update_cell(target_row_idx, col["Status"], "UPLOADING")

        tmp_path = None
        try:
            with tempfile.NamedTemporaryFile(suffix=".mp4", delete=False) as tmp:
                tmp_path = tmp.name
            size_bytes = download_drive_file(drive_service, file_id, tmp_path)
            print(f"  Downloaded {size_bytes / (1024 * 1024):.2f} MB")

            post_id = publish_reel_resumable(
                ig_user_id=cfg["ig_user_id"],
                access_token=cfg["access_token"],
                mp4_path=tmp_path,
                caption=caption,
            )
            posted_ts = now_ist().strftime("%Y-%m-%d %H:%M")
            sheet.update_cell(target_row_idx, col["Status"], "POSTED")
            sheet.update_cell(target_row_idx, col["Instagram_Post_ID"], str(post_id))
            sheet.update_cell(target_row_idx, col["Posted_At_IST"], posted_ts)
            sheet.update_cell(target_row_idx, col["Error_Log"], "")
            print(f"  SUCCESS [{page_code}] Instagram Post ID: {post_id}")
        except Exception as exc:
            err_msg = str(exc)[:500]
            print(f"  FAILED [{page_code}] Row {target_row_idx}: {err_msg}", file=sys.stderr)
            sheet.update_cell(target_row_idx, col["Status"], "FAILED")
            sheet.update_cell(target_row_idx, col["Error_Log"], err_msg)
        finally:
            if tmp_path and os.path.exists(tmp_path):
                os.remove(tmp_path)


if __name__ == "__main__":
    main()
