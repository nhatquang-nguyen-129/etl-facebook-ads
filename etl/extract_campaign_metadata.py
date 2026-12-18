import sys
from pathlib import Path
ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT_FOLDER_LOCATION))

import pandas as pd

from facebook_business.api import FacebookAdsApi
from facebook_business.session import FacebookSession
from facebook_business.adobjects.campaign import Campaign
from facebook_business.adobjects.adaccount import AdAccount
from facebook_business.exceptions import (
    FacebookBadObjectError,
    FacebookRequestError,
)
from requests.exceptions import RequestException

def extract_campaign_metadata(
    access_token: str,
    account_id: str,
    campaign_ids: list[str],
) -> pd.DataFrame:
    """
    Extract Facebook Ads campaign metadata
    ---
    Principles:
        1. Initialize Facebook Ads client
        2. Make API call for AdAccount endpoint
        3. Make API call for Campaign(campaign_id) endpoint
        4. Append extracted data to list[dict]
        5. Convert list[dict] to DataFrame
    ---
    Returns:
        1. pandas.DataFrame:
            Flattened Facebook Ads campaign metadata records
    """

    # Validate input
    if not campaign_ids:

        print(
            "⚠️ [EXTRACT] Failed to extract Facebook Ads campaign metadata for account_id "
            f"{account_id} due to no input campaign_ids then extraction will be suspended."
        )

        return pd.DataFrame()

    # Initialize Facebook Ads client
    try:

        print(
            "🔍 [EXTRACT] Initializing Facebook Ads client for account_id "
            f"{account_id}..."
        )

        campaign_metadata_session = FacebookSession(
            access_token=access_token,
            timeout=180,
        )

        campaign_metadata_api = FacebookAdsApi(campaign_metadata_session)

        print(
            "✅ [EXTRACT] Successfully initialized Facebook Ads client for account_id "
            f"{account_id}."
        )

    except Exception as e:

        error = RuntimeError(
            "❌ [EXTRACT] Failed to initialize Facebook Ads client for account_id "
            f"{account_id} due to "
            f"{type(e).__name__}."
        )

        error.retryable = False

        raise error from None

    # Make Facebook Ads API call for ad account information
    try:

        print(
            "🔍 [EXTRACT] Extracting Facebook Ads account_name, currency and time_zone for account_id "
            f"{account_id}..."
        )

        account_id_prefixed = (
            account_id if account_id.startswith("act_")
            else f"act_{account_id}"
        )

        account_fields = [
            "name",
            "currency",
            "timezone_name",
        ]

        account_info = AdAccount(
            account_id_prefixed,
            api=campaign_metadata_api,
        ).api_get(fields=account_fields)

        account_name = account_info.get("name")

        currency = account_info.get("currency")

        time_zone = account_info.get("timezone_name")

        print(
            "✅ [EXTRACT] Successfully extracted Facebook Ads account_name "
            f"{account_name} with currency "
            f"{currency} and time_zone "
            f"{time_zone} for account_id "
            f"{account_id}."
        )

    except FacebookRequestError as e:

        api_error_code = None

        api_error_message = None

        http_status = None

        try:

            api_error_code = e.api_error_code()

            http_status = e.http_status()

            api_error_message = str(e.api_error_message()).replace(access_token.strip(), "***")

        except Exception:

            pass

        # Expired token
        if api_error_code == 190:

            error = RuntimeError(
                "❌ [EXTRACT] Failed to extract Facebook Ads account_name for account_id "
                f"{account_id} due to expired or invalid access token then manual re-authentication is required."
            )

            error.retryable = False

            raise error from None

        # Retryable API error
        if (
            (http_status and http_status >= 500)
            or api_error_code in {
                1,
                2,
                4,
                17,
                80000,
            }
        ):

            print(
                "⚠️ [EXTRACT] Failed to extract Facebook Ads account_name for account_id "
                f"{account_id} due to API error "
                f"{http_status} with code "
                f"{api_error_code} and message "
                f"{api_error_message} then this request is eligible to retry."
            )

            df = pd.DataFrame()

            df.attrs["failed_campaign_ids"] = list(campaign_ids)

            df.attrs["retryable"] = True

            return df

        # Non-retryable API error
        error = RuntimeError(
            "❌ [EXTRACT] Failed to extract Facebook Ads account_name for account_id "
            f"{account_id} due to API error "
            f"{http_status} with code "
            f"{api_error_code} and message "
            f"{api_error_message} then this request is not eligible to retry."
        )

        error.retryable = False

        raise error from None

        # Retryable connection error
    except (RequestException, FacebookBadObjectError, TypeError) as e:

        print(
            "⚠️ [EXTRACT] Failed to extract Facebook Ads account_name for account_id "
            f"{account_id} due to connection error "
            f"{type(e).__name__} then this request is eligible to retry."
        )

        df = pd.DataFrame()

        df.attrs["failed_campaign_ids"] = list(campaign_ids)

        df.attrs["retryable"] = True

        return df

        # Unknown non-retryable error
    except Exception as e:

        error = RuntimeError(
            "❌ [EXTRACT] Failed to extract Facebook Ads account_name for account_id "
            f"{account_id} due to "
            f"{type(e).__name__}."
        )

        error.retryable = False

        raise error from None

    # Make Facebook Ads API call for campaign metadata
    EXTRACT_FAILED_LIMIT = 3

    rows: list[dict] = []

    failed_campaign_ids: list[str] = []

    print(
        "🔍 [EXTRACT] Extracting Facebook Ads campaign metadata for account_id "
        f"{account_id} with "
        f"{len(campaign_ids)} campaign_id(s)..."
    )

    campaign_fields = [
        "id",
        "name",
        "status",
        "account_id",
    ]

    for campaign_id in campaign_ids:

        try:

            campaign = Campaign(
                campaign_id,
                api=campaign_metadata_api,
            ).api_get(fields=campaign_fields)

            rows.append(
                {
                    "campaign_id": campaign.get("id"),
                    "campaign_name": campaign.get("name"),
                    "status": campaign.get("status"),
                    "account_id": account_id,
                    "account_name": account_name,
                    "currency": currency,
                    "time_zone": time_zone,
                }
            )

        except FacebookRequestError as e:

            api_error_code = None

            api_error_message = None

            http_status = None

            try:

                api_error_code = e.api_error_code()

                http_status = e.http_status()

                api_error_message = str(e.api_error_message()).replace(access_token.strip(), "***")

            except Exception:

                pass

        # Expired token
            if api_error_code == 190:

                error = RuntimeError(
                    "❌ [EXTRACT] Failed to extract Facebook Ads campaign metadata for account_id "
                    f"{account_id} due to expired or invalid access token then manual re-authentication is required."
                )

                error.retryable = False

                raise error from None

        # Retryable API error
            if (
                (http_status and http_status >= 500)
                or api_error_code in {
                    1,
                    2,
                    4,
                    17,
                    80000,
                }
            ):

                print(
                    "⚠️ [EXTRACT] Failed to extract Facebook Ads campaign metadata for campaign_id "
                    f"{campaign_id} due to API error "
                    f"{http_status} with code "
                    f"{api_error_code} and message "
                    f"{api_error_message} then this request is eligible to retry."
                )

                failed_campaign_ids.append(campaign_id)

                if (
                    api_error_code in {
                        4,
                        17,
                        80000,
                    }
                    or len(failed_campaign_ids) >= EXTRACT_FAILED_LIMIT
                ):

                    print(
                        "⚠️ [EXTRACT] Deferring "
                        f"{len(campaign_ids) - campaign_ids.index(campaign_id) - 1} remaining campaign_id(s) of Facebook Ads campaign metadata to next attempt..."
                    )

                    failed_campaign_ids = campaign_ids[campaign_ids.index(campaign_id) + 1:] + failed_campaign_ids

                    break

                continue

        # Non-retryable API error
            print(
                "⚠️ [EXTRACT] Failed to extract Facebook Ads campaign metadata for campaign_id "
                f"{campaign_id} due to API error "
                f"{http_status} with code "
                f"{api_error_code} and message "
                f"{api_error_message} then this campaign_id will be skipped."
            )

        # Retryable connection error
        except (RequestException, FacebookBadObjectError, TypeError) as e:

            print(
                "⚠️ [EXTRACT] Failed to extract Facebook Ads campaign metadata for campaign_id "
                f"{campaign_id} due to connection error "
                f"{type(e).__name__} then this request is eligible to retry."
            )

            failed_campaign_ids.append(campaign_id)

            if len(failed_campaign_ids) >= EXTRACT_FAILED_LIMIT:

                print(
                    "⚠️ [EXTRACT] Deferring "
                    f"{len(campaign_ids) - campaign_ids.index(campaign_id) - 1} remaining campaign_id(s) of Facebook Ads campaign metadata to next attempt..."
                )

                failed_campaign_ids = campaign_ids[campaign_ids.index(campaign_id) + 1:] + failed_campaign_ids

                break

        # Unknown non-retryable error
        except Exception as e:

            print(
                "⚠️ [EXTRACT] Failed to extract Facebook Ads campaign metadata for campaign_id "
                f"{campaign_id} due to "
                f"{type(e).__name__} then this campaign_id will be skipped."
            )

    df = pd.DataFrame(rows)

    df.attrs["failed_campaign_ids"] = failed_campaign_ids

    df.attrs["retryable"] = bool(failed_campaign_ids)

    print(
        "✅ [EXTRACT] Successfully extracted Facebook Ads campaign metadata for account_id "
        f"{account_id} with "
        f"{len(df)}/{len(campaign_ids)} row(s)."
    )

    return df
