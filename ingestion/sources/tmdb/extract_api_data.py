import json
import logging
import os
from datetime import datetime, timezone
from uuid import uuid4

from botocore.exceptions import ClientError
from dotenv import load_dotenv
from dlt.sources.helpers.rest_client import RESTClient
from requests.exceptions import HTTPError
from ingestion.common.config import S3_CONFIG
from ingestion.common.utils import create_s3_client


load_dotenv()

logger = logging.getLogger(__name__)

MOVIE_BASE_URL = os.getenv("MOVIE_BASE_URL", "https://api.themoviedb.org/3")
MOVIE_BASE_API_KEY = os.getenv("MOVIE_BASE_API_KEY")
MOVIE_ENDPOINT = "/movie/popular"
S3_PREFIX = "bronze/tmdb/movie/popular"
CHECKPOINT_KEY = "bronze/tmdb/checkpoint/movie/popular.json"


def get_archive_key(run_id: str, page_number: int, s3_prefix) -> str:
    """Return a run-specific S3 key for a raw TMDB response page."""
    return f"{s3_prefix}/run_id={run_id}/page={page_number:04d}.json"


def load_checkpoint(s3_client, checkpoint_key) -> dict | None:
    """Load the latest extraction checkpoint, if one exists."""
    try:
        response = s3_client.get_object(
            Bucket=S3_CONFIG["bucket"],
            Key=checkpoint_key,
        )
    except ClientError as exc:
        error_code = exc.response.get("Error", {}).get("Code")
        if error_code in {"404", "NoSuchKey", "NotFound"}:
            return None
        raise

    checkpoint = json.loads(response["Body"].read().decode("utf-8"))
    if not isinstance(checkpoint, dict):
        raise ValueError("TMDB checkpoint must contain a JSON object.")
    return checkpoint


def save_checkpoint(s3_client, checkpoint: dict, checkpoint_key) -> None:
    """Persist the checkpoint as a small JSON object in S3."""
    body = json.dumps(checkpoint).encode("utf-8")
    s3_client.put_object(
        Bucket=S3_CONFIG["bucket"],
        Key=checkpoint_key,
        Body=body,
        ContentType="application/json",
    )


def archive_page(s3_client, run_id: str, page_number: int, payload: dict, s3_prefix) -> str:
    """Write the complete API response envelope to S3 as JSON."""
    object_key = get_archive_key(run_id, page_number, s3_prefix)
    body = json.dumps(
        payload,
        ensure_ascii=False,
    ).encode("utf-8")

    s3_client.put_object(
        Bucket=S3_CONFIG["bucket"],
        Key=object_key,
        Body=body,
        ContentType="application/json",
    )
    logger.info(
        "Archived TMDB page %s to s3://%s/%s",
        page_number,
        S3_CONFIG["bucket"],
        object_key,
    )
    return object_key


def start_run(s3_client, url, endpoint, checkpoint_key) -> dict:
    """Create and persist an active run before requesting its first page."""
    checkpoint = {
        "source": f"{url}{endpoint}",
        "endpoint": endpoint,
        "run_id": datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid4().hex[:8],
        "status": "running",
        "last_completed_page": 0,
        "total_pages": None,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    save_checkpoint(s3_client, checkpoint, checkpoint_key)
    return checkpoint


def get_api_data(
        s3_client,
        s3_prefix,
        MOVIE_BASE_API_KEY,
        MOVIE_BASE_URL,
        MOVIE_ENDPOINT,
        CHECKPOINT_KEY,
        ARRAY_KEY,
        ):
    """Fetch and archive every page, resuming an interrupted run from S3."""
    if not MOVIE_BASE_API_KEY:
        raise ValueError("MOVIE_BASE_API_KEY is required to call TMDB.")

    client = RESTClient(
        base_url=MOVIE_BASE_URL,
        headers={"Authorization": f"Bearer {MOVIE_BASE_API_KEY}"},
    )

    checkpoint = load_checkpoint(s3_client, checkpoint_key=CHECKPOINT_KEY, )
    if checkpoint is None or checkpoint.get("status") == "complete":
        checkpoint = start_run(s3_client, MOVIE_BASE_URL, MOVIE_ENDPOINT, CHECKPOINT_KEY)
    elif checkpoint.get("status") != "running" or not checkpoint.get("run_id"):
        raise ValueError("TMDB checkpoint is invalid; expected an active run with a run_id.")

    run_id = checkpoint["run_id"]
    page_number = int(checkpoint.get("last_completed_page", 0)) + 1
    total_pages = checkpoint.get("total_pages")
    restarted_for_page_drift = False

    while total_pages is None or page_number <= total_pages:
        try:
            response = client.get(
                MOVIE_ENDPOINT,
                params={"page": page_number},
            )
            response.raise_for_status()
            payload = response.json()
            print(payload)
        except (HTTPError) as e:
            logger.exception(e.response.text)
            break

        results = payload.get(ARRAY_KEY)
        reported_page = payload.get("page")
        reported_total_pages = payload.get("total_pages")

        if not isinstance(results, list):
            raise ValueError(f"Unexpected TMDB response on page {page_number}: 'results' must be a list.")
        if reported_page != page_number:
            raise ValueError(
                f"TMDB returned page {reported_page!r} when page {page_number} was requested."
            )
        if not isinstance(reported_total_pages, int) or reported_total_pages < 0:
            raise ValueError(f"Unexpected TMDB response on page {page_number}: invalid 'total_pages'.")
        if total_pages is not None and reported_total_pages != total_pages:
            if restarted_for_page_drift:
                raise ValueError("TMDB total_pages changed again after restarting the extraction run.")
            logger.warning(
                "TMDB total_pages changed from %s to %s; starting a new archive run.",
                total_pages,
                reported_total_pages,
            )
            checkpoint = start_run(s3_client, url=MOVIE_BASE_URL, endpoint=MOVIE_ENDPOINT)
            run_id = checkpoint["run_id"]
            page_number = 1
            total_pages = None
            restarted_for_page_drift = True
            continue

        total_pages = reported_total_pages
        archive_page(s3_client, run_id, page_number, payload, s3_prefix)

        # Advance only after the page archive has been written successfully.
        checkpoint.update(
            {
                "last_completed_page": page_number,
                "total_pages": total_pages,
                "updated_at": datetime.now(timezone.utc).isoformat(),
            }
        )
        if page_number >= total_pages:
            checkpoint["status"] = "complete"
        save_checkpoint(s3_client, checkpoint, CHECKPOINT_KEY)

        logger.info(
            "Fetched and archived TMDB page %s/%s (%s records)",
            page_number,
            total_pages,
            len(results),
        )
        yield from results
        page_number += 1

    # TMDB normally reports at least one page, but handle an empty result set too.
    if total_pages == 0 and checkpoint.get("status") != "complete":
        checkpoint["status"] = "complete"
        checkpoint["updated_at"] = datetime.now(timezone.utc).isoformat()
        save_checkpoint(s3_client, checkpoint)
    

    return "Success"


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    s3_client = create_s3_client()
    movie_count = sum(1 for _ in get_api_data(s3_client))
    logger.info("Finished archiving %s popular movies", movie_count)
