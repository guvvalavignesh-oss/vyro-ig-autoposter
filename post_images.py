import json
import os
import time
from datetime import datetime, timedelta, timezone

import requests
from google.oauth2 import service_account
from googleapiclient.discovery import build

IST = timezone(timedelta(hours=5, minutes=30))
GRAPH_BASE = "https://graph.facebook.com/v21.0"
SHEET_TAB = "Posts_Queue"
MAX_POSTS_PER_PAGE_PER_DAY = int(os.environ.get("MAX_POSTS_PER_PAGE_PER_DAY", "30"))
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


def wait_for_container(ig_user_id, token, container_id, timeout_sec=120):
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        resp = requests.request(
            "GET",
            f"{GRAPH_BASE}/{container_id}",
            params={"fields": "status_code,status", "access_token": token},
            timeout=30,
        )
        data = resp.json()
        code = data.get("status_code")
        if code == "FINISHED":
            return
        if code in ("ERROR", "EXPIRED"):
            raise RuntimeError(f"Container {container_id} failed: {data}")
        time.sleep(3)
    raise TimeoutError(f"Container {container_id} timed out")


def publish_image_post(ig_user_id, token, image_urls, caption):
    if len(image_urls) == 1:
        r = requests.request(
            "POST",
            f"{GRAPH_BASE}/{ig_user_id}/media",
            data={
                "image_url": image_urls[0],
                "caption": caption,
                "access_token": token,
            },
            timeout=60,
        )
        res = r.json()
        if "id" not in res:
            raise RuntimeError(f"Single media create failed: {res}")
        creation_id = res["id"]
        wait_for_container(ig_user_id, token, creation_id)
    else:
        if len(image_urls) > 10:
            raise ValueError("Instagram carousels support at most 10 images")
        child_ids = []
        for url in image_urls:
            r = requests.request(
                "POST",
                f"{GRAPH_BASE}/{ig_user_id}/media",
                data={
                    "image_url": url,
                    "is_carousel_item": "true",
                    "access_token": token,
                },
                timeout=60,
            )
            res = r.json()
            if "id" not in res:
                raise RuntimeError(f"Carousel item create failed: {res}")
            cid = res["id"]
            wait_for_container(ig_user_id, token, cid)
            child_ids.append(cid)

        r = requests.request(
            "POST",
            f"{GRAPH_BASE}/{ig_user_id}/media",
            data={
                "media_type": "CAROUSEL",
                "children": ",".join(child_ids),
                "caption": caption,
                "access_token": token,
            },
            timeout=60,
        )
        res = r.json()
        if "id" not in res:
            raise RuntimeError(f"Carousel container create failed: {res}")
        creation_id = res["id"]
        wait_for_container(ig_user_id, token, creation_id)

    pub = requests.request(
        "POST",
        f"{GRAPH_BASE}/{ig_user_id}/media_publish",
        data={"creation_id": creation_id, "access_token": token},
        timeout=60,
    ).json()
    if "id" not in pub:
        raise RuntimeError(f"Publish failed: {pub}")
    return pub["id"]


def update_row(sheets, spreadsheet_id, row_num, status, post_id="", posted_at="", error_log=""):
    sheets.spreadsheets().values().update(
        spreadsheetId=spreadsheet_id,
        range=f"{SHEET_TAB}!F{row_num}:I{row_num}",
        valueInputOption="USER_ENTERED",
        body={"values": [[status, post_id, posted_at, error_log]]},
    ).execute()


def main():
    sheets, drive = get_google_services()
    spreadsheet_id = os.environ["SPREADSHEET_ID"]
    channels = {
        "EN": (os.environ["IG_USER_ID_EN"], os.environ["META_ACCESS_TOKEN_EN"]),
        "TE": (os.environ["IG_USER_ID_TE"], os.environ["META_ACCESS_TOKEN_TE"]),
    }

    result = sheets.spreadsheets().values().get(
        spreadsheetId=spreadsheet_id,
        range=f"{SHEET_TAB}!A1:I",
    ).execute()
    rows = result.get("values", [])
    if len(rows) <= 1:
        print("No rows found in Posts_Queue.")
        return

    current_dt = now_ist()
    today_str = current_dt.strftime("%Y-%m-%d")
    posted_today = {"EN": 0, "TE": 0}
    last_posted_dt = {"EN": None, "TE": None}

    for row in rows[1:]:
        padded = row + [""] * (9 - len(row))
        page, _, _, _, _, status, _, posted_at, _ = padded
        if page in posted_today and status.strip().upper() == "POSTED":
            p_dt = parse_ist(posted_at)
            if p_dt and p_dt.strftime("%Y-%m-%d") == today_str:
                posted_today[page] += 1
            if p_dt and (last_posted_dt[page] is None or p_dt > last_posted_dt[page]):
                last_posted_dt[page] = p_dt

    for idx, row in enumerate(rows[1:], start=2):
        padded = row + [""] * (9 - len(row))
        page, topic, caption, file_ids_raw, sched_str, status, _, _, err_log = padded
        page = page.strip().upper()
        status = status.strip().upper()

        if status != "READY" or page not in channels:
            continue

        sched_dt = parse_ist(sched_str)
        if sched_dt and sched_dt > current_dt:
            continue

        if posted_today[page] >= MAX_POSTS_PER_PAGE_PER_DAY:
            print(f"Row {idx} ({page}): daily cap reached.")
            continue

        if last_posted_dt[page]:
            elapsed = (now_ist() - last_posted_dt[page]).total_seconds()
            if elapsed < POST_GAP_SECONDS:
                print(f"Row {idx} ({page}): waiting for 10-min gap ({int(POST_GAP_SECONDS - elapsed)}s left).")
                continue

        file_ids = [fid.strip() for fid in file_ids_raw.split(",") if fid.strip()]
        if not file_ids:
            update_row(sheets, spreadsheet_id, idx, "FAILED", error_log="Missing Drive_File_IDs")
            continue

        ig_user_id, token = channels[page]
        temp_perms = []
        try:
            image_urls = []
            for fid in file_ids:
                pid = make_drive_public(drive, fid)
                temp_perms.append((fid, pid))
                image_urls.append(f"https://drive.google.com/uc?export=download&id={fid}")

            post_id = publish_image_post(ig_user_id, token, image_urls, caption)
            ts = now_ist().strftime("%Y-%m-%d %H:%M:%S")
            update_row(sheets, spreadsheet_id, idx, "POSTED", post_id=str(post_id), posted_at=ts, error_log="")
            posted_today[page] += 1
            last_posted_dt[page] = now_ist()
            print(f"Row {idx} ({page}) POSTED: {topic} -> {post_id}")
        except Exception as exc:
            retry_num = 1
            if "Retry " in err_log:
                try:
                    retry_num = int(err_log.split("Retry ")[1].split("/")[0]) + 1
                except Exception:
                    retry_num = 1
            if retry_num <= MAX_RETRIES:
                update_row(sheets, spreadsheet_id, idx, "READY", error_log=f"Retry {retry_num}/{MAX_RETRIES}: {exc}")
                print(f"Row {idx} ({page}) retry {retry_num}/{MAX_RETRIES}: {exc}")
            else:
                update_row(sheets, spreadsheet_id, idx, "FAILED", error_log=str(exc))
                print(f"Row {idx} ({page}) FAILED: {exc}")
        finally:
            for fid, pid in temp_perms:
                remove_drive_permission(drive, fid, pid)


if __name__ == "__main__":
    main()
