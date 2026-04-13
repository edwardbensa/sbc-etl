"""Container wipe script"""

# Imports
from loguru import logger
from src.utils.connect import connect_gcs
from src.utils.ops_cloud import wipe_bucket


# Connect to Azure Blob Storage
blob_service_client = connect_gcs()
CONTAINER_NAME = 'covers'


if __name__ == "__main__":
    logger.info("Wiping Azure container...")
    wipe_bucket(blob_service_client, CONTAINER_NAME)
    logger.info("Wiped Azure container.")
