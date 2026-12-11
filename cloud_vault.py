import os
import shutil

LOCAL_VAULT = os.path.abspath("r2_vault")
os.makedirs(LOCAL_VAULT, exist_ok=True)


def _get_r2_client():
    account_id = os.getenv("R2_ACCOUNT_ID", "").strip()
    access_key = os.getenv("R2_ACCESS_KEY_ID", "").strip()
    secret_key = os.getenv("R2_SECRET_ACCESS_KEY", "").strip()
    bucket = os.getenv("R2_BUCKET_NAME", "").strip()

    if not all([account_id, access_key, secret_key, bucket]):
        return None, None

    try:
        import boto3
        client = boto3.client(
            "s3",
            endpoint_url=f"https://{account_id}.r2.cloudflarestorage.com",
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            region_name="auto",
        )
        return client, bucket
    except Exception:
        return None, None


def sync_checkpoint(job_id: str, local_file_path: str) -> str:
    """Uploads checkpoint to Cloudflare R2 if configured, otherwise local vault."""
    if not os.path.exists(local_file_path):
        return "none"

    filename = os.path.basename(local_file_path)
    client, bucket = _get_r2_client()
    if client and bucket:
        key = f"checkpoints/{job_id}/{filename}"
        client.upload_file(local_file_path, bucket, key)
        return f"r2://{bucket}/{key}"

    vdir = os.path.join(LOCAL_VAULT, job_id)
    os.makedirs(vdir, exist_ok=True)
    dst = os.path.join(vdir, filename)
    shutil.copy2(local_file_path, dst)
    return f"local://{dst}"