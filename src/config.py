"""Project config"""

# Imports
import os
from pathlib import Path
from dotenv import load_dotenv

# Load environment variables
load_dotenv()
gcloud_pid = os.getenv("GCLOUD_PROJECT_ID")
mongodb_uri = os.getenv("MONGODB_URI")
neo4j_uri = os.getenv("NEO4J_URI")
neo4j_user = os.getenv("NEO4J_USERNAME")
neo4j_pwd = os.getenv("NEO4J_PASSWORD")
key_registry_path = os.getenv("ENCRYPTION_KEYS")
hf_token = os.getenv("HUGGINGFACE_HUB_TOKEN")
sheets_acct = os.getenv("SHEETS_SERVICE_ACCOUNT")
gcloud_key = os.getenv("GCLOUD_K1")
gb_key = os.getenv("GOOGLE_BOOKS_API_KEY")
nyt_key = os.getenv("NYT_API_KEY")

# Paths
PROJ_ROOT = Path(__file__).resolve().parents[1]
SRC = PROJ_ROOT / "src"
DATA_DIR = PROJ_ROOT / "data"

STAGING_COLL_DIR = DATA_DIR / "staging"
MAIN_COLL_DIR = DATA_DIR / "main"
AURA_COLL_DIR = DATA_DIR / "aura"
EXT_DATA_DIR = DATA_DIR / "external"
EXTERNAL_DIR = Path(os.getenv("EXT_DIR")) # type: ignore

REPORTS_DIR = PROJ_ROOT / "reports"
FIGURES_DIR = REPORTS_DIR / "figures"

SECRETS_DIR = SRC / "secrets"
