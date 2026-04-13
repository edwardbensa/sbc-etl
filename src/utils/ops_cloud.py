"""Google Cloud utility functions"""

# Imports
import time
from typing import Tuple
from datetime import datetime, timezone
import requests
from requests.exceptions import RequestException
from google.cloud.exceptions import GoogleCloudError
from loguru import logger
from .ops_mongo import load_sync_state, update_sync_state



def wipe_bucket(storage_client, bucket_name: str, 
                raise_on_error: bool = True) -> Tuple[bool, int]:
    """Wipe Google CLoud storage bucket."""
    if not bucket_name or not bucket_name.strip():
        raise ValueError("Bucket name cannot be empty or None")

    deleted_count = 0
    try:
        bucket = storage_client.bucket(bucket_name)

        if not bucket.exists():
            logger.warning(f"Bucket '{bucket_name}' does not exist")
            return False, 0

        logger.info(f"Starting deletion of blobs from bucket '{bucket_name}'...")

        # list_blobs() is a generator, memory efficient by default
        blobs = bucket.list_blobs()

        for blob in blobs:
            try:
                blob.delete()
                deleted_count += 1
                logger.debug(f"Deleted blob: {blob.name}")
            except Exception as e: # pylint: disable=W0718
                logger.error(f"Failed to delete blob '{blob.name}': {e}")
                if raise_on_error:
                    raise

        logger.info(f"Successfully deleted {deleted_count} blobs from '{bucket_name}'")
        return True, deleted_count

    except GoogleCloudError as e:
        logger.error(f"GCS error: {e}")
        if raise_on_error:
            raise
        return False, deleted_count


def sync_images(etl_db, storage_client, img_type, bucket_name):
    """
    Incrementally sync images to Azure Blob Storage based on per-file inventory docs.

    Uploads:
        inventory_images where:
            img_type = img_type AND
            deleted = False AND
            updated_at > last_sync_time

    Deletions:
        inventory_images where:
            img_type = img_type AND
            deleted = True AND
            updated_at > last_sync_time
    """

    # Load sync state
    sync_id = f"sync_{img_type}"
    lst = load_sync_state(etl_db, sync_id)

    bucket = storage_client.bucket(bucket_name)

    # Query inventory for uploads
    to_upload = list(etl_db["inventory_images"].find({
        "img_type": img_type,
        "deleted": False,
        "updated_at": {"$gt": lst}
    }))

    # Query inventory for deletions
    to_delete = list(etl_db["inventory_images"].find({
        "img_type": img_type,
        "deleted": True,
        "updated_at": {"$gt": lst}
    }))

    logger.info(f"{len(to_upload)} uploads, {len(to_delete)} deletions pending for {img_type}")

    # Perform deletions
    for item in to_delete:
        filename = item["_id"]
        blob = bucket.blob(filename)
        try:
            blob.delete()
            logger.info(f"Deleted blob: {filename}")
        except Exception: # pylint: disable=W0718
            pass

    # Perform uploads
    for item in to_upload:
        filename = item["_id"]
        source_url = item["source_url"]

        try:
            response = requests.get(source_url, stream=True, timeout=15)
            if response.status_code != 200:
                continue

            # In GCS, we create a blob object then upload to it
            blob = bucket.blob(filename)
            # Use upload_from_file for streaming raw response content
            blob.upload_from_file(response.raw, content_type=response.headers.get('Content-Type'))
            logger.success(f"Uploaded: {filename}")

        except (RequestException, GoogleCloudError) as e:
            logger.error(f"Upload error for {filename}: {e}")

    # Update sync state
    update_sync_state(
        etl_db,
        sync_id,
        timestamp=datetime.now(timezone.utc),
        batch_id=time.strftime("%Y%m%d-%H%M%S"))

    logger.success(f"Sync complete for {img_type}. Updated sync state.")
