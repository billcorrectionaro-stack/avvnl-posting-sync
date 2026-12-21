import base64
import hashlib
import json
import os
import re
import time
from datetime import datetime, date, timezone, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests
import gspread
from google.oauth2.service_account import Credentials
from Crypto.Cipher import AES
from Crypto.Util.Padding import pad, unpad

# ================= CONFIGURATION =================
SHEET_ID = os.environ["SHEET_ID"]
GOOGLE_CREDENTIALS_JSON = os.environ["GOOGLE_CREDENTIALS"]
WORKSHEET_NAME = "KNO list"

API_URL = "https://jansoochna.rajasthan.gov.in/api/api/GenericApi/CallGenricApi"
ENCRYPTION_KEY = hashlib.sha256(b"jansoochnaportal").digest()
MAX_WORKERS = 25
BATCH_SIZE = 500
SYNC_INTERVAL_SECONDS = 300        # Har 5 minute mein naya cycle
ERROR_RETRY_SECONDS = 60
MAX_RUN_SECONDS = 5 * 3600 + 40 * 60  # 5 ghante 40 min baad cleanly exit karega

IST = timezone(timedelta(hours=5, minutes=30))

SAMPLE_REQ_DATA = (
    "7Wp50wOYYiF2gI7eFR9AdUiG5jNsphhM1KVuMr5XL9UNBdcr7BEq3XFT/wZtxjipBwiGsORTZfjoc7swq4e6lRMLvTMbdxkRdvVwGi/"
    "OQ7Fte19Z4hqGZg5bWCZNNVhGNOwXduaLrVwvAygTYmC4y31j54Eg3BVL765rV/3AhyQ5q9XQrXz2XmlpHI2tYwwvTULxAUnW8yg6f5F1"
    "xoXS1c1/hgq3hRynV0sA3a1dhRj9VaQ7zrWqahvOluqadxidwULkocjwX+vGbaKbENYtRuQrzWZ4XsUww2Kk0aVeCO3vIZW2NYAy9xQbV"
    "ENSsIHaOjwBuAkNUDhscvALbPssP+6xvIpGsfTQzMozQIVz/Bg="
)

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:161.0) Gecko/20100101 Firefox/161.0",
    "Accept": "application/json, text/plain, */*",
    "Content-Type": "application/json",
    "Origin": "https://jansoochna.rajasthan.gov.in",
    "Referer": "https://jansoochna.rajasthan.gov.in/information/dynamiccontrol",
    "X-Encrypted": "true",
}

def now_ist():
    return datetime.now(IST)

# ================= ENCRYPTION / DECRYPTION =================
def encrypt_obj(obj) -> str:
    raw = json.dumps(obj, separators=(",", ":")).encode("utf-8")
    iv = os.urandom(16)
    cipher = AES.new(ENCRYPTION_KEY, AES.MODE_CBC, iv)
    ct = cipher.encrypt(pad(raw, AES.block_size))
    return base64.b64encode(iv + ct).decode("utf-8")

def decrypt_obj(b64_str: str):
    raw = base64.b64decode(b64_str)
    iv = raw[:16]
    ct = raw[16:]
    cipher = AES.new(ENCRYPTION_KEY, AES.MODE_CBC, iv)
    pt = unpad(cipher.decrypt(ct), AES.block_size)
    return json.loads(pt.decode("utf-8"))

# ================= DATE PARSER =================
def parse_date(date_str: str):
    if not date_str:
        return None
    s = str(date_str).strip()
    if "T" in s:
        s = s.split("T")[0]
    elif " " in s and re.match(r"^\d{2,4}[-/]\d{2}[-/]\d{2,4}", s):
        s = s.split(" ")[0]

    for fmt in ("%d-%m-%Y", "%d/%m/%Y", "%Y-%m-%d", "%Y/%m/%d", "%d-%b-%Y", "%d.%m.%Y"):
        try:
            return datetime.strptime(s, fmt).date()
        except ValueError:
            continue
    return None

# ================= PAYLOAD BUILDER =================
BASE_PAYLOAD = decrypt_obj(SAMPLE_REQ_DATA)
BASE_PAYLOAD_STR = json.dumps(BASE_PAYLOAD)
KNO_MATCH = re.search(r"\b\d{12}\b", BASE_PAYLOAD_STR)
SAMPLE_KNO = KNO_MATCH.group(0) if KNO_MATCH else None

def build_payload_for_kno(kno: str):
    return json.loads(BASE_PAYLOAD_STR.replace(SAMPLE_KNO, str(kno).strip()))

def find_records(data):
    if isinstance(data, list) and len(data) > 0 and isinstance(data[0], dict):
        return data
    if isinstance(data, dict):
        for v in data.values():
            if isinstance(v, list) and len(v) > 0 and isinstance(v[0], dict):
                return v
            if isinstance(v, str) and (v.strip().startswith("[") or v.strip().startswith("{")):
                try:
                    res = find_records(json.loads(v))
                    if res:
                        return res
                except Exception:
                    pass
            elif isinstance(v, dict):
                res = find_records(v)
                if res:
                    return res
    return []

# ================= API FETCHER =================
session = requests.Session()
adapter = requests.adapters.HTTPAdapter(pool_connections=MAX_WORKERS, pool_maxsize=MAX_WORKERS)
session.mount("https://", adapter)
session.headers.update(HEADERS)

def fetch_kno_payment(row_idx: int, kno: str, cutoff_date: date):
    kno_clean = str(kno).strip()
    if not kno_clean or not kno_clean.isdigit():
        return row_idx, None

    try:
        payload_obj = build_payload_for_kno(kno_clean)
        enc_payload = {"data": encrypt_obj(payload_obj)}

        resp = session.post(API_URL, json=enc_payload, timeout=20)
        if resp.status_code != 200:
            return row_idx, None

        resp_json = resp.json()
        if isinstance(resp_json, dict) and isinstance(resp_json.get("data"), str):
            decrypted = decrypt_obj(resp_json["data"])
        else:
            decrypted = resp_json

        records = find_records(decrypted)
        if not records:
            return row_idx, None

        valid_payments = []
        for rec in records:
            r_date_str = str(rec.get("RDATE", "")).strip()
            r_date_obj = parse_date(r_date_str)
            if r_date_obj and r_date_obj >= cutoff_date:
                valid_payments.append((r_date_obj, r_date_str, rec))

        if not valid_payments:
            return row_idx, None

        valid_payments.sort(key=lambda x: x[0], reverse=True)
        _, pay_date, latest = valid_payments[0]

        amount = latest.get("AMOUNT", "")
        if amount != "":
            try:
                f_amt = float(amount)
                amount = int(f_amt) if f_amt.is_integer() else f_amt
            except Exception:
                amount = str(amount)

        rec_no = str(latest.get("RECNO", "")).strip()
        mode = str(latest.get("MODEOFPAYMENT", "")).strip()
        status = str(latest.get("STATUS", "")).strip()
        remark = f"{mode} ({status})" if mode and status else (mode or status or "Posted")

        return row_idx, [pay_date, amount, rec_no, remark]

    except Exception:
        return row_idx, None

# ================= SINGLE SYNC CYCLE =================
def sync_once():
    start_time = time.time()
    print(f"\n[{now_ist().strftime('%d-%m-%Y %H:%M:%S IST')}] Naya sync cycle shuru...")

    scopes = [
        "https://www.googleapis.com/auth/spreadsheets",
        "https://www.googleapis.com/auth/drive",
    ]
    creds_info = json.loads(GOOGLE_CREDENTIALS_JSON)
    creds = Credentials.from_service_account_info(creds_info, scopes=scopes)
    client = gspread.authorize(creds)
    sheet = client.open_by_key(SHEET_ID).worksheet(WORKSHEET_NAME)

    g1_raw = sheet.acell("G1").value
    cutoff_date = parse_date(g1_raw)
    if not cutoff_date:
        print(f"ERROR: G1 cell ('{g1_raw}') mein valid date nahi mili.")
        return

    print(f"Filter Date (G1): {cutoff_date.strftime('%d-%m-%Y')}")

    rows_ab = sheet.get("A2:B")
    pending_rows = []
    already_updated = 0

    for idx, row in enumerate(rows_ab, start=2):
        kno = row[0].strip() if len(row) > 0 else ""
        existing_date = row[1].strip() if len(row) > 1 else ""
        if not kno:
            continue
        if existing_date:
            already_updated += 1
        else:
            pending_rows.append((idx, kno))

    total_pending = len(pending_rows)
    print(f"Already Updated (Skipped): {already_updated} | Pending: {total_pending}")

    if total_pending == 0:
        sync_time = now_ist().strftime("Last Sync: %H:%M:%S")
        sheet.update(values=[[f"{sync_time} (All Done: {already_updated})"]], range_name="G2")
        return

    new_found = 0

    for start_i in range(0, total_pending, BATCH_SIZE):
        chunk = pending_rows[start_i : start_i + BATCH_SIZE]
        batch_updates = []

        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = {
                executor.submit(fetch_kno_payment, r_idx, kno, cutoff_date): r_idx
                for r_idx, kno in chunk
            }
            for future in as_completed(futures):
                r_idx, row_vals = future.result()
                if row_vals:
                    new_found += 1
                    batch_updates.append({
                        "range": f"B{r_idx}:E{r_idx}",
                        "values": [row_vals]
                    })

        if batch_updates:
            sheet.batch_update(batch_updates)

        done_count = min(start_i + BATCH_SIZE, total_pending)
        sync_status = (
            f"Syncing {done_count}/{total_pending} | New: {new_found} | "
            f"Total: {already_updated + new_found} | {now_ist().strftime('%H:%M:%S')}"
        )
        sheet.update(values=[[sync_status]], range_name="G2")
        print(f"Progress -> {sync_status}")

    final_time = now_ist().strftime("Last Sync: %H:%M:%S")
    sheet.update(
        values=[[f"{final_time} (Total: {already_updated + new_found})"]],
        range_name="G2"
    )
    print(f"Done! {round(time.time() - start_time, 2)}s | New: {new_found} | Total: {already_updated + new_found}")

# ================= 5.5-HOUR CLOUD LOOP =================
def main():
    job_start = time.time()
    print("GitHub Actions Cloud Sync shuru ho gaya hai...")

    while (time.time() - job_start) < MAX_RUN_SECONDS:
        try:
            sync_once()
            remaining = MAX_RUN_SECONDS - (time.time() - job_start)
            if remaining <= SYNC_INTERVAL_SECONDS:
                print("Job time limit ke paas hai, agla scheduled run aage sambhalega.")
                break
            print(f"Agla sync {SYNC_INTERVAL_SECONDS} seconds baad hoga...")
            time.sleep(SYNC_INTERVAL_SECONDS)
        except Exception as e:
            print(f"[ERROR] Cycle fail hua: {e}")
            time.sleep(ERROR_RETRY_SECONDS)

if __name__ == "__main__":
    main()
