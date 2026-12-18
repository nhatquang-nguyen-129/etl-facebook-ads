import sys
from pathlib import Path
ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT_FOLDER_LOCATION))

import pandas as pd

from facebook_business.api import FacebookAdsApi
from facebook_business.session import FacebookSession
from facebook_business.adobjects.ad import Ad
from facebook_business.adobjects.adaccount import AdAccount
from facebook_business.exceptions import (
    FacebookBadObjectError,
    FacebookRequestError,
)
from requests.exceptions import RequestException

def extract_ad_metadata(
    access_token: str,
    account_id: str,
    ad_ids: list[str],
) -> pd.DataFrame:
    """
    Extract Facebook Ads ad metadata
    ---
    Principles:
        1. Initialize Facebook Ads client
        2. Make API call for AdAccount endpoint
        3. Make API call for Ad(ad_id) endpoint
        4. Append extracted data to list[dict]
        5. Convert list[dict] to DataFrame
    ---
    Returns:
        1. pandas.DataFrame:
            Flattened Facebook Ads ad metadata records
    """

    # Validate input
    if not ad_ids:

        print(
            "⚠️ [EXTRACT] Failed to extract Facebook Ads ad metadata for account_id "
            f"{account_id} due to no input ad_ids then extraction will be suspended."
        )

        return pd.DataFrame()

    # Initialize Facebook Ads client
    try:

        print(
            "🔍 [EXTRACT] Initializing Facebook Ads client for account_id "
            f"{account_id}..."
        )

        ad_metadata_session = FacebookSession(
            access_token=access_token,
            timeout=180,
        )

        ad_metadata_api = FacebookAdsApi(ad_metadata_session)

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
            api=ad_metadata_api,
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

            df.attrs["failed_ad_ids"] = list(ad_ids)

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

        df.attrs["failed_ad_ids"] = list(ad_ids)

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

    # Make Facebook Ads API call for ad metadata
    EXTRACT_FAILED_LIMIT = 3

    rows: list[dict] = []

    failed_ad_ids: list[str] = []

    print(
        "🔍 [EXTRACT] Extracting Facebook Ads ad metadata for account_id "
        f"{account_id} with "
        f"{len(ad_ids)} ad_id(s)..."
    )

    ad_fields = [
        "id",
        "name",
        "adset_id",
        "campaign_id",
        "status",
        "account_id",
    ]

    for ad_id in ad_ids:

        try:

            ad = Ad(
                ad_id,
                api=ad_metadata_api,
            ).api_get(fields=ad_fields)

            rows.append(
                {
                    "ad_id": ad.get("id"),
                    "ad_name": ad.get("name"),
                    "adset_id": ad.get("adset_id"),
                    "campaign_id": ad.get("campaign_id"),
                    "status": ad.get("status"),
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
                    "❌ [EXTRACT] Failed to extract Facebook Ads ad metadata for account_id "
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
                    "⚠️ [EXTRACT] Failed to extract Facebook Ads ad metadata for ad_id "
                    f"{ad_id} due to API error "
                    f"{http_status} with code "
                    f"{api_error_code} and message "
                    f"{api_error_message} then this request is eligible to retry."
                )

                failed_ad_ids.append(ad_id)

                if (
                    api_error_code in {
                        4,
                        17,
                        80000,
                    }
                    or len(failed_ad_ids) >= EXTRACT_FAILED_LIMIT
                ):

                    print(
                        "⚠️ [EXTRACT] Deferring "
                        f"{len(ad_ids) - ad_ids.index(ad_id) - 1} remaining ad_id(s) of Facebook Ads ad metadata to next attempt..."
                    )

                    failed_ad_ids = ad_ids[ad_ids.index(ad_id) + 1:] + failed_ad_ids

                    break

                continue

        # Non-retryable API error
            print(
                "⚠️ [EXTRACT] Failed to extract Facebook Ads ad metadata for ad_id "
                f"{ad_id} due to API error "
                f"{http_status} with code "
                f"{api_error_code} and message "
                f"{api_error_message} then this ad_id will be skipped."
            )

        # Retryable connection error
        except (RequestException, FacebookBadObjectError, TypeError) as e:

            print(
                "⚠️ [EXTRACT] Failed to extract Facebook Ads ad metadata for ad_id "
                f"{ad_id} due to connection error "
                f"{type(e).__name__} then this request is eligible to retry."
            )

            failed_ad_ids.append(ad_id)

            if len(failed_ad_ids) >= EXTRACT_FAILED_LIMIT:

                print(
                    "⚠️ [EXTRACT] Deferring "
                    f"{len(ad_ids) - ad_ids.index(ad_id) - 1} remaining ad_id(s) of Facebook Ads ad metadata to next attempt..."
                )

                failed_ad_ids = ad_ids[ad_ids.index(ad_id) + 1:] + failed_ad_ids

                break

        # Unknown non-retryable error
        except Exception as e:

            print(
                "⚠️ [EXTRACT] Failed to extract Facebook Ads ad metadata for ad_id "
                f"{ad_id} due to "
                f"{type(e).__name__} then this ad_id will be skipped."
            )

    df = pd.DataFrame(rows)

    df.attrs["failed_ad_ids"] = failed_ad_ids

    df.attrs["retryable"] = bool(failed_ad_ids)

    print(
        "✅ [EXTRACT] Successfully extracted Facebook Ads ad metadata for account_id "
        f"{account_id} with "
        f"{len(df)}/{len(ad_ids)} row(s)."
    )

    return df
