"""Connection utility functions"""

# Imports
import sys
import time
import functools
import gspread
from requests.exceptions import (
    ConnectionError as RequestsConnectionError, Timeout, HTTPError
)
from google.cloud import storage
from google.cloud.exceptions import GoogleCloudError
from pymongo import MongoClient
from pymongo.errors import (
    PyMongoError, AutoReconnect, NetworkTimeout, ExecutionTimeout,
    ConnectionFailure, ConfigurationError
    )
from neo4j import GraphDatabase
from neo4j.exceptions import (
    AuthError, ServiceUnavailable, TransientError, SessionExpired,
    DatabaseUnavailable
)
from loguru import logger
from src.config import (
    gcloud_pid, mongodb_uri, neo4j_uri, neo4j_user, neo4j_pwd
    )


class MongoDBConnection:
    """Singleton MongoDB connection manager."""
    _instances = {}  # {db_name: client}

    @classmethod
    def get_client(cls, db_name="main"):
        """Get or create MongoDB client for the specified database."""
        if db_name not in ["main", "staging", "etl_metadata"]:
            raise ValueError(f"Invalid db_name: {db_name}")

        if db_name not in cls._instances:
            try:
                client = MongoClient(mongodb_uri)
                client.admin.command('ping')
                cls._instances[db_name] = client
                logger.info(f"Created MongoDB connection: {db_name}")
            except (ConnectionFailure, ConfigurationError) as e:
                logger.error(f"Failed to connect to MongoDB: {e}")
                sys.exit(1)

        return cls._instances[db_name]

    @classmethod
    def get_database(cls, db_name="main"):
        """Get database object."""
        client = cls.get_client(db_name)
        return client[db_name]

    @classmethod
    def close_all(cls):
        """Close all open connections."""
        for db_name, client in cls._instances.items():
            try:
                client.close()
                logger.info(f"Closed MongoDB connection: {db_name}")
            except Exception as e: # pylint: disable=W0718
                logger.error(f"Error closing {db_name}: {e}")
        cls._instances.clear()


def connect_mongodb(db_name="main"):
    """Connects to MongoDB and returns specified database object."""
    return MongoDBConnection.get_database(db_name)


def close_mongodb():
    """Close all MongoDB connections."""
    MongoDBConnection.close_all()


def connect_auradb():
    """
    Connects to Neo4j AuraDB and creates a driver.
    """
    if neo4j_uri is None or neo4j_user is None or neo4j_pwd is None:
        raise ValueError("neo4j_user and neo4j_pwd must not be None")
    uri = neo4j_uri
    auth = (neo4j_user, neo4j_pwd)

    try:
        driver = GraphDatabase.driver(uri, auth=auth)
        with driver.session() as session:
            session.run("RETURN 1")
        logger.info("Successfully connected to AuraDB")
        return driver
    except (ServiceUnavailable, AuthError) as e:
        logger.error(f"Failed to connect to AuraDB: {e}")
        sys.exit()


def connect_gcs():
    """
    Connects to GCS using Application Default Credentials (ADC).
    Works locally after 'gcloud auth application-default login'
    and works automatically on GCP resources.
    """
    try:
        client = storage.Client(project=gcloud_pid)
        logger.info(f"Successfully connected to GCS. Project: {client.project}")
        return client
    except Exception as e: # pylint: disable=W0718
        logger.error(f"Failed to connect to GCS: {e}")
        sys.exit(1)


RETRYABLE_ERRORS = (
    # MongoDB
    PyMongoError,
    AutoReconnect,
    NetworkTimeout,
    ExecutionTimeout,

    # Neo4j / AuraDB
    ServiceUnavailable,
    TransientError,
    SessionExpired,
    DatabaseUnavailable,

    # Google Sheets
    gspread.exceptions.APIError,

    # Google Cloud
    GoogleCloudError,

    # HTTP / Network
    ConnectionError,
    RequestsConnectionError,
    TimeoutError,
    Timeout,
    HTTPError,  # Only retry on 5xx errors

    # OS-level
    OSError,  # Socket errors, file descriptor issues
)

def retry(max_attempts=3, backoff=1.5):
    """Retry function decorator with smart HTTP error handling."""
    def decorator(func):
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            attempt = 1
            retry_count = 0

            while True:
                try:
                    result = func(*args, **kwargs)
                    if isinstance(result, dict):
                        result["_retry_count"] = retry_count
                    return result

                except HTTPError as exc:
                    # Only retry server errors (5xx), not client errors (4xx)
                    if exc.response is not None and 500 <= exc.response.status_code < 600:
                        if attempt >= max_attempts:
                            raise
                        # Proceed to retry logic below
                    else:
                        # Don't retry 4xx errors (bad request, auth, etc.)
                        raise

                except RETRYABLE_ERRORS as exc:
                    if attempt >= max_attempts:
                        raise

                    retry_count += 1
                    wait = backoff ** attempt

                    logger.warning(
                        f"Retryable error in {func.__name__}: {exc}. "
                        f"Retrying in {wait:.1f}s (attempt {attempt}/{max_attempts})"
                    )

                    time.sleep(wait)
                    attempt += 1

        return wrapper
    return decorator
