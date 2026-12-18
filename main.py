import os
import sys
from pathlib import Path
ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[0]
sys.path.append(str(ROOT_FOLDER_LOCATION))

from datetime import (
    datetime,
    timedelta
)
from zoneinfo import ZoneInfo
import traceback

from google.cloud import secretmanager
from google.api_core.client_options import ClientOptions

from dags.dags_facebook_ads import dags_facebook_ads

COMPANY = os.getenv("COMPANY")
PROJECT = os.getenv("PROJECT")
DEPARTMENT = os.getenv("DEPARTMENT")
ACCOUNT = os.getenv("ACCOUNT")
MODE = os.getenv("MODE")

if not all([
    COMPANY,
    PROJECT,
    DEPARTMENT,
    ACCOUNT,
    MODE,
]):

    raise EnvironmentError(
        "❌ [MAIN] Failed to execute Facebook Ads main entrypoint due to missing required environment variables."
    )

def main() -> None:
    """
    Main Facebook Ads entrypoint
    ---
    Principles:
        1. Resolve time window from MODE
        2. Validate OS environment variables
        3. Load secrets from GCP Secret Manager
        4. Resolve account_id and access_token
        5. Dispatch execution to DAG orchestrator
    ---
    Returns:
        None
    """

    print(
        "🔄 [MAIN] Trigger to execute Facebook Ads main entrypoint from "
        f"{ACCOUNT} account of "
        f"{DEPARTMENT} department in "
        f"{COMPANY} company with "
        f"{MODE} mode to Google Cloud project "
        f"{PROJECT}..."
    )

    # Resolve input time range
    ICT = ZoneInfo("Asia/Ho_Chi_Minh")

    today = datetime.now(ICT)

    if MODE == "today":

        start_date = end_date = today.strftime("%Y-%m-%d")

    elif MODE == "last3days":

        start_date = (today - timedelta(days=3)).strftime("%Y-%m-%d")

        end_date = (today - timedelta(days=1)).strftime("%Y-%m-%d")

    elif MODE == "last7days":

        start_date = (today - timedelta(days=7)).strftime("%Y-%m-%d")

        end_date = (today - timedelta(days=1)).strftime("%Y-%m-%d")

    elif MODE == "thismonth":

        start_date = today.replace(day=1).strftime("%Y-%m-%d")

        end_date = today.strftime("%Y-%m-%d")

    elif MODE == "lastmonth":

        last_month_end = today.replace(day=1) - timedelta(days=1)

        start_date = last_month_end.replace(day=1).strftime("%Y-%m-%d")

        end_date = last_month_end.strftime("%Y-%m-%d")

    else:

        raise ValueError(
            "❌ [MAIN] Failed to trigger Facebook Ads main entrypoint due to unsupported mode "
            f"{MODE}."
        )

    print(
        "✅ [MAIN] Successfully resolved "
        f"{MODE} mode to date range from "
        f"{start_date} to "
        f"{end_date}."
    )

    # Initialize Google Secret Manager
    try:

        print(
            "🔍 [MAIN] Initializing Google Secret Manager client..."
        )

        google_secret_client = secretmanager.SecretManagerServiceClient(
            client_options=ClientOptions(
                api_endpoint="secretmanager.googleapis.com"
            )
        )

        print(
            "✅ [MAIN] Successfully initialized Google Secret Manager client."
        )

    except Exception as e:

        raise RuntimeError(
            "❌ [MAIN] Failed to initialize Google Secret Manager client due to "
            f"{e}."
        ) from e

    # Resolve account_id from Google Secret Manager
    secret_account_id = (
        f"{COMPANY}_secret_{DEPARTMENT}_facebook_account_id_{ACCOUNT}"
    )

    secret_account_name = (
        f"projects/{PROJECT}/secrets/{secret_account_id}/versions/latest"
    )

    try:

        print(
            "🔍 [MAIN] Retrieving Facebook Ads secret_account_id "
            f"{secret_account_name} from Google Secret Manager..."
        )

        secret_account_response = google_secret_client.access_secret_version(
            name=secret_account_name,
            timeout=10.0,
        )

        account_id = secret_account_response.payload.data.decode("utf-8")

        print(
            "✅ [MAIN] Successfully retrieved Facebook Ads account_id "
            f"{account_id} from Google Secret Manager."
        )

    except Exception as e:

        raise RuntimeError(
            "❌ [MAIN] Failed to retrieve Facebook Ads account_id from Google Secret Manager due to "
            f"{e}."
        ) from e

    # Resolve access_token from Google Secret Manager
    secret_token_id = (
        f"{COMPANY}_secret_all_facebook_token_access_user"
    )

    secret_token_name = (
        f"projects/{PROJECT}/secrets/{secret_token_id}/versions/latest"
    )

    try:

        print(
            "🔍 [MAIN] Retrieving Facebook Ads access token with secret_token_name "
            f"{secret_token_name} from Google Secret Manager..."
        )

        secret_token_response = google_secret_client.access_secret_version(
            name=secret_token_name
        )

        access_token = secret_token_response.payload.data.decode("utf-8")

        print(
            "✅ [MAIN] Successfully retrieved Facebook Ads access token from Google Secret Manager."
        )

    except Exception as e:

        raise RuntimeError(
            "❌ [MAIN] Failed to retrieve Facebook Ads access token from Google Secret Manager due to "
            f"{e}."
        ) from e

    # Execute DAGS
    dags_facebook_ads(
        access_token=access_token,
        account_id=account_id,
        start_date=start_date,
        end_date=end_date,
    )

    # Entrypoint
if __name__ == "__main__":

    try:

        main()

    except Exception:

        print(
            "❌ [MAIN] Failed to execute Facebook Ads main entrypoint due to..."
        )

        traceback.print_exc()

        sys.exit(1)
