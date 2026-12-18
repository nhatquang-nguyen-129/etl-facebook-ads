import os
import sys
from pathlib import Path
ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT_FOLDER_LOCATION))

import subprocess

def dbt_facebook_ads(
    *,
    google_cloud_project: str,
    select: str,
) -> None:
    """
    dbt Execution for Facebook Ads
    ---
    Principles:
        1. Initialize dbt CLI environment
        2. Construct dbt build command
        3. Execute dbt build in project directory
        4. Surface subprocess failures
        5. Confirm successful execution
    ---
    Returns:
        None
    """

    cmd = [
        "dbt",
        "build",
        "--profiles-dir",
        ".",
        "--select",
        select,
        "--no-write-json",
    ]

    print(
        "🔄 [DBT] Executing dbt build for Facebook Ads "
        f"{select} selector to Google Cloud Project "
        f"{google_cloud_project}..."
    )

    try:

        process = subprocess.Popen(
            cmd,
            cwd="dbt",
            env=os.environ,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )

        for line in process.stdout:

            print(line, end="")

        process.wait()

        if process.returncode != 0:

            raise RuntimeError(
                "❌ [DBT] Failed to execute dbt build for Facebook Ads "
                f"{select} selector to Google Cloud Project "
                f"{google_cloud_project} with return code "
                f"{process.returncode}."
            )

        print(
            "✅ [DBT] Successfully executed dbt build for Facebook Ads "
            f"{select} selector to Google Cloud Project "
            f"{google_cloud_project}."
        )

    except Exception as e:

        raise RuntimeError(
            "❌ [DBT] Failed to execute dbt build for Facebook Ads "
            f"{select} selector to Google Cloud Project "
            f"{google_cloud_project} due to "
            f"{e}."
        ) from e
