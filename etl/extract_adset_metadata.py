import sys
from pathlib import Path
ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT_FOLDER_LOCATION))

import pandas as pd

from facebook_business.api import FacebookAdsApi
from facebook_business.session import FacebookSession
from facebook_business.adobjects.adset import AdSet
from facebook_business.adobjects.adaccount import AdAccount
from facebook_business.exceptions import (
    FacebookBadObjectError,
    FacebookRequestError,
)
from requests.exceptions import RequestException

def extract_adset_metadata(
    access_token: str,
    account_id: str,
    adset_ids: list[str],
) -> pd.DataFrame:
    """
    Extract Facebook Ads adset metadata
    ---
    Principles:
        1. Initialize Facebook Ads client
        2. Make API call for AdAccount endpoint
        3. Make API call for AdSet(adset_id) endpoint
        4. Append extracted data to list[dict]
        5. Convert list[dict] to DataFrame
    ---
    Returns:
        1. pandas.DataFrame:
            Flattened Facebook Ads adset metadata records
    """

    # Validate input
    if not adset_ids:

        print(
            "⚠️ [EXTRACT] Failed to extract Facebook Ads adset metadata for account_id "
            f"{account_id} due to no input adset_ids then extraction will be suspended."
        )

        return pd.DataFrame()

    # Initialize Facebook Ads client
    try:

        print(
            "🔍 [EXTRACT] Initializing Facebook Ads client for account_id "
            f"{account_id}..."
        )

        adset_metadata_session = FacebookSession(
            access_token=access_token,
            timeout=180,
        )

        adset_metadata_api = FacebookAdsApi(adset_metadata_session)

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
            api=adset_metadata_api,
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

            df.attrs["failed_adset_ids"] = list(adset_ids)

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

        df.attrs["failed_adset_ids"] = list(adset_ids)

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

    # Make Facebook Ads API call for adset metadata
    EXTRACT_FAILED_LIMIT = 3

    rows: list[dict] = []

    failed_adset_ids: list[str] = []

    print(
        "🔍 [EXTRACT] Extracting Facebook Ads adset metadata for account_id "
        f"{account_id} with "
        f"{len(adset_ids)} adset_id(s)..."
    )

    adset_fields = [
        "id",
        "name",
        "campaign_id",
        "account_id",
    ]

    for adset_id in adset_ids:

        try:

            adset = AdSet(
                adset_id,
                api=adset_metadata_api,
            ).api_get(fields=adset_fields)

            rows.append(
                {
                    "adset_id": adset.get("id"),
                    "adset_name": adset.get("name"),
                    "campaign_id": adset.get("campaign_id"),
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
                    "❌ [EXTRACT] Failed to extract Facebook Ads adset metadata for account_id "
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
                    "⚠️ [EXTRACT] Failed to extract Facebook Ads adset metadata for adset_id "
                    f"{adset_id} due to API error "
                    f"{http_status} with code "
                    f"{api_error_code} and message "
                    f"{api_error_message} then this request is eligible to retry."
                )

                failed_adset_ids.append(adset_id)

                if (
                    api_error_code in {
                        4,
                        17,
                        80000,
                    }
                    or len(failed_adset_ids) >= EXTRACT_FAILED_LIMIT
                ):

                    print(
                        "⚠️ [EXTRACT] Deferring "
                        f"{len(adset_ids) - adset_ids.index(adset_id) - 1} remaining adset_id(s) of Facebook Ads adset metadata to next attempt..."
                    )

                    failed_adset_ids = adset_ids[adset_ids.index(adset_id) + 1:] + failed_adset_ids

                    break

                continue

        # Non-retryable API error
            print(
                "⚠️ [EXTRACT] Failed to extract Facebook Ads adset metadata for adset_id "
                f"{adset_id} due to API error "
                f"{http_status} with code "
                f"{api_error_code} and message "
                f"{api_error_message} then this adset_id will be skipped."
            )

        # Retryable connection error
        except (RequestException, FacebookBadObjectError, TypeError) as e:

            print(
                "⚠️ [EXTRACT] Failed to extract Facebook Ads adset metadata for adset_id "
                f"{adset_id} due to connection error "
                f"{type(e).__name__} then this request is eligible to retry."
            )

            failed_adset_ids.append(adset_id)

            if len(failed_adset_ids) >= EXTRACT_FAILED_LIMIT:

                print(
                    "⚠️ [EXTRACT] Deferring "
                    f"{len(adset_ids) - adset_ids.index(adset_id) - 1} remaining adset_id(s) of Facebook Ads adset metadata to next attempt..."
                )

                failed_adset_ids = adset_ids[adset_ids.index(adset_id) + 1:] + failed_adset_ids

                break

        # Unknown non-retryable error
        except Exception as e:

            print(
                "⚠️ [EXTRACT] Failed to extract Facebook Ads adset metadata for adset_id "
                f"{adset_id} due to "
                f"{type(e).__name__} then this adset_id will be skipped."
            )

    df = pd.DataFrame(rows)

    df.attrs["failed_adset_ids"] = failed_adset_ids

    df.attrs["retryable"] = bool(failed_adset_ids)

    print(
        "✅ [EXTRACT] Successfully extracted Facebook Ads adset metadata for account_id "
        f"{account_id} with "
        f"{len(df)}/{len(adset_ids)} row(s)."
    )

    return df
