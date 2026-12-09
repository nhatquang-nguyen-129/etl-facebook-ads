import sys
from pathlib import Path
ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT_FOLDER_LOCATION))

import pandas as pd

from plugins.google_bigquery import InternalGoogleBigqueryLoader

def load_adset_metadata(
    *,
    df: pd.DataFrame,
    direction: str,
) -> None:
    """
    Load Facebook Ads adset metadata
    ---
    Principles:
        1. Validate input DataFrame
        2. Validate Google BigQuery direction
        3. Set account_id and adset_id keys
        4. Use UPSERT with temporary table
        5. Call InternalGoogleBigqueryLoader to load
    ---
    Returns:
        None
    """

    if df.empty:

        print(
            "⚠️ [LOADER] Failed to load Facebook Ads adset metadata due to no input DataFrame then loading will be suspended."
        )

        return

    print(
        "🔄 [LOADER] Loading Facebook Ads adset metadata with "
        f"{len(df)} row(s) to Google BigQuery table "
        f"{direction}..."
    )

    loader = InternalGoogleBigqueryLoader()

    loader.load(
        df=df,
        direction=direction,
        mode="upsert",
        keys=[
            "account_id",
            "adset_id",
        ],
        partition=None,
        cluster=[
            "adset_id"
        ],
    )
