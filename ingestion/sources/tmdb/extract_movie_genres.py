import json
import logging
import os
from uuid import uuid4


from dotenv import load_dotenv
from datetime import datetime, timezone
from requests.exceptions import HTTPError
from botocore.exceptions import ClientError
from dlt.sources.helpers.rest_client import RESTClient
from ingestion.common.config import S3_CONFIG
from ingestion.common.utils import create_s3_client

load_dotenv()

logger = logging.getLogger(__name__)

MOVIE_BASE_URL = os.getenv("MOVIE_BASE_URL")
MOVIE_BASE_API_KEY = os.getenv("MOVIE_BASE_API_KEY")
MOVIE_ENDPOINT = "genre/movie/list"
S3_PREFIX = "bronze/tmdb/genre/movie/genres"
CHECKPOINT_KEY = "bronze/tmdb/checkpoint/genre/movie/genre.json"

def get_archive_key(run_id: str, s3_prefix) -> str:
    """Return a run-specific S3 key for a raw TMDB response page."""
    return f"{s3_prefix}/run_id={run_id}/genres.json"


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


def archive_page(s3_client, run_id: str, payload: dict, s3_prefix) -> str:
    """Write the complete API response envelope to S3 as JSON."""
    object_key = get_archive_key(run_id, s3_prefix)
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
        "Archived TMDB genres to s3://%s/%s",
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

    checkpoint = load_checkpoint(s3_client, checkpoint_key=CHECKPOINT_KEY)
    if checkpoint is None or checkpoint.get("status") == "complete":
        checkpoint = start_run(s3_client, MOVIE_BASE_URL, MOVIE_ENDPOINT, CHECKPOINT_KEY)
    elif checkpoint.get("status") != "running" or not checkpoint.get("run_id"):
        raise ValueError("TMDB checkpoint is invalid; expected an active run with a run_id.")

    run_id = checkpoint["run_id"]

    try:
        response = client.get(
                MOVIE_ENDPOINT,
            )
        response.raise_for_status()
        payload = response.json()
    except (HTTPError) as e:
            logger.exception(e.response.text)


    results = payload.get(ARRAY_KEY)


    archive_page(s3_client, run_id, payload, s3_prefix)

        # Advance only after the page archive has been written successfully.
    checkpoint.update(
            {
                "updated_at": datetime.now(timezone.utc).isoformat(),
                "status": "complete",
            }
        )

    save_checkpoint(s3_client, checkpoint, CHECKPOINT_KEY)
    
    logger.info(
            "Fetched and archived TMDB %s genres",
            len(results),
        )



if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    s3_client = create_s3_client()
    get_api_data(
        s3_client=s3_client, MOVIE_BASE_API_KEY=MOVIE_BASE_API_KEY, 
        MOVIE_BASE_URL=MOVIE_BASE_URL, MOVIE_ENDPOINT=MOVIE_ENDPOINT, 
        s3_prefix=S3_PREFIX, CHECKPOINT_KEY=CHECKPOINT_KEY, ARRAY_KEY="genres")