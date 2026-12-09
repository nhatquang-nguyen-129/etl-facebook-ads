import sys
from pathlib import Path
ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT_FOLDER_LOCATION))

import pandas as pd

from facebook_business.api import FacebookAdsApi
from facebook_business.session import FacebookSession
from facebook_business.adobjects.ad import Ad
from facebook_business.adobjects.adcreative import AdCreative
from facebook_business.exceptions import (
    FacebookBadObjectError,
    FacebookRequestError,
)
from requests.exceptions import RequestException

def extract_ad_creative(
    access_token: str,
    account_id: str,
    ad_ids: list[str],
) -> pd.DataFrame:
    """
    Extract Facebook Ads ad creative
    ---
    Principles:
        1. Initialize Facebook Ads client
        2. Loop each ad_id
        3. Make API call for Ad(ad_id) endpoint
        4. Append extracted data to list[dict]
        5. Convert list[dict] to DataFrame
    ---
    Returns:
        1. pandas.DataFrame:
            Flattened Facebook Ads ad creative records
    """

    # Validate input
    if not ad_ids:

        print(
            "⚠️ [EXTRACT] Failed to extract Facebook Ads ad creative for account_id "
            f"{account_id} due to no input ad_ids then extraction will be suspended."
        )

        return pd.DataFrame()

    # Initialize Facebook Ads client
    try:

        print(
            "🔍 [EXTRACT] Initializing Facebook Ads client for account_id "
            f"{account_id}..."
        )

        ad_creative_session = FacebookSession(
            access_token=access_token,
            timeout=180,
        )

        ad_creative_api = FacebookAdsApi(ad_creative_session)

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

    # Make Facebook Ads API call for ad creative
    EXTRACT_FAILED_LIMIT = 3

    rows: list[dict] = []

    failed_ad_ids: list[str] = []

    print(
        "🔍 [EXTRACT] Extracting Facebook Ads ad creative for account_id "
        f"{account_id} with "
        f"{len(ad_ids)} ad_id(s)..."
    )

    ad_fields = [
        "creative",
    ]

    creative_fields = [
        "thumbnail_url",
    ]

    for ad_id in ad_ids:

        try:

            ad = Ad(
                ad_id,
                api=ad_creative_api,
            ).api_get(fields=ad_fields)

            creative_id = ad.get("creative", {}).get("id")

            if not creative_id:

                rows.append(
                    {
                        "account_id": account_id,
                        "ad_id": ad_id,
                        "creative_id": None,
                        "thumbnail_url": None,
                    }
                )

                continue

            creative = AdCreative(
                creative_id,
                api=ad_creative_api,
            ).api_get(fields=creative_fields)

            rows.append(
                {
                    "account_id": account_id,
                    "ad_id": ad_id,
                    "creative_id": creative_id,
                    "thumbnail_url": creative.get("thumbnail_url"),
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
                    "❌ [EXTRACT] Failed to extract Facebook Ads ad creative for account_id "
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
                    "⚠️ [EXTRACT] Failed to extract Facebook Ads ad creative for ad_id "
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
                        f"{len(ad_ids) - ad_ids.index(ad_id) - 1} remaining ad_id(s) of Facebook Ads ad creative to next attempt..."
                    )

                    failed_ad_ids = ad_ids[ad_ids.index(ad_id) + 1:] + failed_ad_ids

                    break

                continue

        # Non-retryable API error
            print(
                "⚠️ [EXTRACT] Failed to extract Facebook Ads ad creative for ad_id "
                f"{ad_id} due to API error "
                f"{http_status} with code "
                f"{api_error_code} and message "
                f"{api_error_message} then this ad_id will be skipped."
            )

        # Retryable connection error
        except (RequestException, FacebookBadObjectError, TypeError) as e:

            print(
                "⚠️ [EXTRACT] Failed to extract Facebook Ads ad creative for ad_id "
                f"{ad_id} due to connection error "
                f"{type(e).__name__} then this request is eligible to retry."
            )

            failed_ad_ids.append(ad_id)

            if len(failed_ad_ids) >= EXTRACT_FAILED_LIMIT:

                print(
                    "⚠️ [EXTRACT] Deferring "
                    f"{len(ad_ids) - ad_ids.index(ad_id) - 1} remaining ad_id(s) of Facebook Ads ad creative to next attempt..."
                )

                failed_ad_ids = ad_ids[ad_ids.index(ad_id) + 1:] + failed_ad_ids

                break

        # Unknown non-retryable error
        except Exception as e:

            print(
                "⚠️ [EXTRACT] Failed to extract Facebook Ads ad creative for ad_id "
                f"{ad_id} due to "
                f"{type(e).__name__} then this ad_id will be skipped."
            )

    df = pd.DataFrame(rows)

    df.attrs["failed_ad_ids"] = failed_ad_ids

    df.attrs["retryable"] = bool(failed_ad_ids)

    print(
        "✅ [EXTRACT] Successfully extracted Facebook Ads ad creative for account_id "
        f"{account_id} with "
        f"{len(df)}/{len(ad_ids)} row(s)."
    )

    return df
