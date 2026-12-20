#!/usr/bin/env python3
"""
Upload tous les fichiers de lake/bronze/ et lake/silver/orders_history/
dans MinIO via l'API S3 standard (compatible MinIO v2 / XL meta) sans dépendance externe.
"""

import hashlib
import hmac
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ENDPOINT = "http://localhost:9000"
ACCESS_KEY = "minioadmin"
SECRET_KEY = "minioadmin"
REGION = "us-east-1"
SERVICE = "s3"
BUCKET = "lake"


def sign(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def get_signature_key(key: str, date_stamp: str, region_name: str, service_name: str) -> bytes:
    k_date = sign(("AWS4" + key).encode("utf-8"), date_stamp)
    k_region = sign(k_date, region_name)
    k_service = sign(k_region, service_name)
    k_signing = sign(k_service, "aws4_request")
    return k_signing


def s3_put(object_key: str, payload: bytes):
    now = datetime.now(timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")

    encoded_key = "/".join(urllib.parse.quote(part, safe="") for part in object_key.split("/"))
    canonical_uri = f"/{BUCKET}/{encoded_key}" if encoded_key else f"/{BUCKET}"

    payload_hash = hashlib.sha256(payload).hexdigest()
    host = "localhost:9000"

    canonical_headers = (
        f"host:{host}\n"
        f"x-amz-content-sha256:{payload_hash}\n"
        f"x-amz-date:{amz_date}\n"
    )
    signed_headers = "host;x-amz-content-sha256;x-amz-date"
    canonical_request = f"PUT\n{canonical_uri}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}"

    algorithm = "AWS4-HMAC-SHA256"
    credential_scope = f"{date_stamp}/{REGION}/{SERVICE}/aws4_request"
    string_to_sign = (
        f"{algorithm}\n{amz_date}\n{credential_scope}\n"
        f"{hashlib.sha256(canonical_request.encode('utf-8')).hexdigest()}"
    )

    signing_key = get_signature_key(SECRET_KEY, date_stamp, REGION, SERVICE)
    signature = hmac.new(signing_key, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()

    authorization_header = (
        f"{algorithm} Credential={ACCESS_KEY}/{credential_scope}, "
        f"SignedHeaders={signed_headers}, Signature={signature}"
    )

    url = f"{ENDPOINT}{canonical_uri}"
    req = urllib.request.Request(url, data=payload, method="PUT")
    req.add_header("Host", host)
    req.add_header("x-amz-date", amz_date)
    req.add_header("x-amz-content-sha256", payload_hash)
    req.add_header("Authorization", authorization_header)
    req.add_header("Content-Length", str(len(payload)))

    try:
        with urllib.request.urlopen(req) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        if e.code == 409:  # BucketAlreadyOwnedByYou
            return 409
        raise


def main():
    # Nettoyer le dossier /data/lake créé manuellement s'il empêche la création du bucket S3
    print("[S3] Création/Vérification du bucket S3 'lake'...")
    s3_put("", b"")

    # 1. Upload bronze/history/orders_history.jsonl et bronze/reference/restaurants.json
    s3_put("bronze/history/orders_history.jsonl", Path("data/orders_history.jsonl").read_bytes())
    print("[OK] bronze/history/orders_history.jsonl uploadé.")

    s3_put("bronze/reference/restaurants.json", Path("data/restaurants.json").read_bytes())
    print("[OK] bronze/reference/restaurants.json uploadé.")

    # 2. Upload tous les fichiers Parquet partitionnés de lake/silver/orders_history/
    silver_root = Path("lake/silver/orders_history")
    count = 0
    for fpath in sorted(silver_root.rglob("*")):
        if fpath.is_file() and not fpath.name.endswith(".crc"):
            rel = fpath.relative_to(Path("lake")).as_posix()
            s3_put(rel, fpath.read_bytes())
            count += 1
            print(f"[OK] {rel}")

    print(f"[TERMINÉ] {count} fichiers Parquet uploadés dans MinIO (lake/silver/orders_history/).")


if __name__ == "__main__":
    main()
