
import json
import logging

from datetime import datetime, timezone

import boto3
import dlt
import requests

from botocore.config import Config
from botocore.exceptions import ClientError
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from dlt.sources.helpers.rest_client import RESTClient
from dlt.sources.helpers.rest_client.paginators import PageNumberPaginator


from ingestion.common.config import (
    CLICKHOUSE_CONFIG,
    S3_CONFIG,
    WORLD_BANK_BASE_URL,
    WORLD_BANK_END_YEAR,
    WORLD_BANK_PER_PAGE,
    WORLD_BANK_SOURCE_ID,
    WORLD_BANK_START_YEAR,
)

from ingestion.sources.world_bank.source_bank import INDICATORS

# 1. Configuration and logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)

PIPELINE_NAME = "world_bank_ingestion_gdp"
TABLE_NAME = "world_bank_indicators_gdp"

PRIMARY_KEY = [
    "source_id",
    "country_id",
    "indicator_code",
    "year",
]
# 2. Deterministic Silo object keys
BASE_PREFIX = (
    "bronze/world_bank/"
    f"source_id={WORLD_BANK_SOURCE_ID}/"
    f"years={WORLD_BANK_START_YEAR}-{WORLD_BANK_END_YEAR}/"
    f"per_page={WORLD_BANK_PER_PAGE}"
)

CHECKPOINT_PREFIX = (
    "bronze/world_bank/_checkpoints/"
    f"source_id={WORLD_BANK_SOURCE_ID}/"
    f"years={WORLD_BANK_START_YEAR}-{WORLD_BANK_END_YEAR}/"
    f"per_page={WORLD_BANK_PER_PAGE}"
)


def get_archive_key(indicator_code, page_number):
    return (
        f"{BASE_PREFIX}/"
        f"indicator={indicator_code}/"
        f"page={page_number:04d}.json"
    )


def get_checkpoint_key(indicator_code):
    return (
        f"{CHECKPOINT_PREFIX}/"
        f"{indicator_code}.json"
    )

# 3. Silo client
def create_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=S3_CONFIG["endpoint_url"],
        aws_access_key_id=S3_CONFIG["access_key"],
        aws_secret_access_key=S3_CONFIG["secret_key"],
        region_name=S3_CONFIG["region"],
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
        ),
    )


def ensure_bucket_exists(s3_client):
    bucket = S3_CONFIG["bucket"]

    try:
        s3_client.head_bucket(Bucket=bucket)
        logger.info("S3 bucket exists: %s", bucket)

    except ClientError as exc:
        status = exc.response.get(
            "ResponseMetadata", {}
        ).get("HTTPStatusCode")

        if status == 404:
            logger.info("Creating S3 bucket: %s", bucket)
            s3_client.create_bucket(Bucket=bucket)
        else:
            raise

# 4. Generic Silo JSON operations
def put_json(s3_client, object_key, payload):
    body = json.dumps(
        payload,
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")

    s3_client.put_object(
        Bucket=S3_CONFIG["bucket"],
        Key=object_key,
        Body=body,
        ContentType="application/json",
    )


def get_json_if_exists(s3_client, object_key):
    try:
        response = s3_client.get_object(
            Bucket=S3_CONFIG["bucket"],
            Key=object_key,
        )

        payload = json.loads(
            response["Body"].read().decode("utf-8")
        )

        last_modified = response["LastModified"]

        return payload, last_modified

    except ClientError as exc:
        error_code = exc.response.get(
            "Error", {}
        ).get("Code")

        if error_code in ("404", "NoSuchKey", "NotFound"):
            return None

        raise

# 5. Archive API response
def archive_json(
    s3_client,
    payload,
    indicator_code,
    page_number,
):
    object_key = get_archive_key(
        indicator_code,
        page_number,
    )

    put_json(
        s3_client,
        object_key,
        payload,
    )

    logger.info("Archived JSON: %s", object_key)

    return object_key


def get_or_fetch_page(
    s3_client,
    client,
    indicator_code,
    page_number,
    params,
):
    object_key = get_archive_key(
        indicator_code,
        page_number,
    )

    # First try to reuse the archived API response.
    archived = get_json_if_exists(
        s3_client,
        object_key,
    )

    if archived is not None:
        payload, archived_at = archived

        logger.info(
            "%s | Page %s | Reusing Silo archive",
            indicator_code,
            page_number,
        )

        return payload, archived_at, object_key

    # Otherwise, fetch the page from World Bank.
    logger.info(
        "%s | Page %s | Fetching from World Bank",
        indicator_code,
        page_number,
    )

    response = client.get(
        path=(
            f"/country/all/indicator/{indicator_code}"
        ),
        params={
            **params,
            "page": page_number,
        },
        timeout=60,
    )

    response.raise_for_status()

    payload = response.json()

    if not isinstance(payload, list) or len(payload) < 2:
        raise ValueError(
            f"Unexpected World Bank response: "
            f"{indicator_code}, page {page_number}"
        )

    archive_json(
        s3_client=s3_client,
        payload=payload,
        indicator_code=indicator_code,
        page_number=page_number,
    )

    # Use Silo's object timestamp as the stable fetch timestamp.
    archived = get_json_if_exists(
        s3_client,
        object_key,
    )

    if archived is None:
        raise RuntimeError(
            f"Archive could not be read after writing: {object_key}"
        )

    archived_payload, archived_at = archived

    return archived_payload, archived_at, object_key

# 6. Checkpoint manifest
def load_manifest(s3_client, indicator_code):
    checkpoint_key = get_checkpoint_key(indicator_code)

    result = get_json_if_exists(
        s3_client,
        checkpoint_key,
    )

    if result is None:
        logger.info(
            "%s | No checkpoint manifest found",
            indicator_code,
        )
        return None

    manifest, _ = result

    return manifest


def save_manifest(
    s3_client,
    indicator_code,
    manifest,
):
    checkpoint_key = get_checkpoint_key(indicator_code)

    manifest["updated_at"] = (
        datetime.now(timezone.utc).isoformat()
    )

    put_json(
        s3_client,
        checkpoint_key,
        manifest,
    )

    logger.info(
        "%s | Checkpoint updated",
        indicator_code,
    )


def create_manifest(indicator_code, total_pages):
    return {
        "schema_version": 1,
        "source_id": WORLD_BANK_SOURCE_ID,
        "indicator_code": indicator_code,
        "start_year": WORLD_BANK_START_YEAR,
        "end_year": WORLD_BANK_END_YEAR,
        "per_page": WORLD_BANK_PER_PAGE,
        "total_pages": total_pages,
        "pages": {},
        "created_at": datetime.now(
            timezone.utc
        ).isoformat(),
    }


def mark_page_archived(
    s3_client,
    indicator_code,
    manifest,
    page_number,
    object_key,
):
    manifest["pages"][str(page_number)] = {
        "status": "archived",
        "archive_key": object_key,
        "archived_at": datetime.now(
            timezone.utc
        ).isoformat(),
    }

    save_manifest(
        s3_client,
        indicator_code,
        manifest,
    )


def mark_page_complete(
    s3_client,
    indicator_code,
    manifest,
    page_number,
    object_key,
):
    manifest["pages"][str(page_number)] = {
        "status": "complete",
        "archive_key": object_key,
        "completed_at": datetime.now(
            timezone.utc
        ).isoformat(),
    }

    save_manifest(
        s3_client,
        indicator_code,
        manifest,
    )


def is_page_complete(manifest, page_number):
    page_state = manifest["pages"].get(
        str(page_number),
        {},
    )

    return page_state.get("status") == "complete"

# 7. HTTP client with retries
def create_http_client():
    retry_strategy = Retry(
        total=5,
        connect=5,
        read=5,
        backoff_factor=1,
        status_forcelist=[
            429,
            500,
            502,
            503,
            504,
        ],
        allowed_methods=frozenset(["GET"]),
        respect_retry_after_header=True,
    )

    session = requests.Session()

    adapter = HTTPAdapter(
        max_retries=retry_strategy
    )

    session.mount("https://", adapter)
    session.mount("http://", adapter)

    return RESTClient(
        base_url=WORLD_BANK_BASE_URL,
        session=session,
    ), session

# 8. Normalize observations
def normalize_observation(
    observation,
    indicator_code,
    indicator_name,
    page_number,
    object_key,
    fetched_at,
):
    country = observation.get("country") or {}
    region = country.get("region") or {}
    indicator = observation.get("indicator") or {}

    raw_value = observation.get("value")

    value = (
        float(raw_value)
        if raw_value is not None
        else None
    )

    raw_decimal = observation.get("decimal")

    decimal = (
        int(raw_decimal)
        if raw_decimal is not None
        else None
    )

    region_id = region.get("id") or ""

    return {
        "country_id": country.get("id") or "",
        "country_iso3": (
            observation.get("countryiso3code") or ""
        ),
        "country_name": country.get("value") or "",

        "indicator_code": (
            indicator.get("id") or indicator_code
        ),
        "indicator_name": (
            indicator.get("value") or indicator_name
        ),

        "year": int(observation["date"]),
        "value": value,

        "unit": observation.get("unit") or "",
        "obs_status": observation.get("obs_status") or "",
        "decimal": decimal,

        "source_id": WORLD_BANK_SOURCE_ID,

        # Region ID NA identifies aggregates.
        "is_aggregate": 1 if region_id == "NA" else 0,

        "api_page": page_number,
        "raw_object_key": object_key,
        "fetched_at": fetched_at,
    }

# 9. dlt resource for one page
def create_page_resource(records):

    @dlt.resource(
        name=TABLE_NAME,
        write_disposition="merge",
        primary_key=PRIMARY_KEY,
        columns={
            "country_id": {"data_type": "text"},
            "country_iso3": {"data_type": "text"},
            "country_name": {"data_type": "text"},

            "indicator_code": {"data_type": "text"},
            "indicator_name": {"data_type": "text"},

            "year": {
                "data_type": "bigint",
                "nullable": False,
            },
            "value": {
                "data_type": "double",
                "nullable": True,
            },

            "unit": {"data_type": "text"},
            "obs_status": {"data_type": "text"},
            "decimal": {
                "data_type": "bigint",
                "nullable": True,
            },

            "source_id": {"data_type": "bigint"},
            "is_aggregate": {"data_type": "bigint"},

            "api_page": {"data_type": "bigint"},
            "raw_object_key": {"data_type": "text"},
            "fetched_at": {"data_type": "timestamp"},
        },
    )
    def page_resource():
        yield from records

    return page_resource()

# 10. Process one indicator
def process_indicator(
    s3_client,
    client,
    pipeline,
    indicator_code,
    indicator_name,
):
    logger.info(
        "Starting indicator: %s",
        indicator_code,
    )

    params = {
        "date": (
            f"{WORLD_BANK_START_YEAR}:"
            f"{WORLD_BANK_END_YEAR}"
        ),
        "format": "json",
        "per_page": WORLD_BANK_PER_PAGE,
        "source": WORLD_BANK_SOURCE_ID,
    }

    manifest = load_manifest(
        s3_client,
        indicator_code,
    )

    # If no manifest exists, discover total_pages.
    # First try an existing page-1 archive.
    if manifest is None:

        payload, fetched_at, object_key = get_or_fetch_page(
            s3_client=s3_client,
            client=client,
            indicator_code=indicator_code,
            page_number=1,
            params=params,
        )

        metadata = payload[0]

        total_pages = int(
            metadata.get("pages") or 1
        )

        manifest = create_manifest(
            indicator_code,
            total_pages,
        )

        save_manifest(
            s3_client,
            indicator_code,
            manifest,
        )

        cached_page_1 = (
            payload,
            fetched_at,
            object_key,
        )

    else:
        cached_page_1 = None

        total_pages = int(
            manifest["total_pages"]
        )

    total_rows = 0
    skipped_pages = 0
    loaded_pages = 0

    # Process each page independently.
    for page_number in range(1, total_pages + 1):

        # 1. Check checkpoint.
        if is_page_complete(manifest, page_number):

            logger.info(
                "%s | Page %s/%s | Already complete. Skipping.",
                indicator_code,
                page_number,
                total_pages,
            )

            skipped_pages += 1
            continue

        # 2. Get archived JSON or fetch from API.
        if page_number == 1 and cached_page_1 is not None:

            payload, fetched_at, object_key = cached_page_1

        else:

            payload, fetched_at, object_key = get_or_fetch_page(
                s3_client=s3_client,
                client=client,
                indicator_code=indicator_code,
                page_number=page_number,
                params=params,
            )

        metadata = payload[0]
        observations = payload[1] or []

        # Protect against pagination changing during extraction.
        actual_total_pages = int(
            metadata.get("pages") or 1
        )

        if actual_total_pages != total_pages:
            raise RuntimeError(
                f"Pagination changed for {indicator_code}: "
                f"expected {total_pages}, "
                f"received {actual_total_pages}"
            )

        # 3. Record that the archive is available.
        mark_page_archived(
            s3_client=s3_client,
            indicator_code=indicator_code,
            manifest=manifest,
            page_number=page_number,
            object_key=object_key,
        )

        logger.info(
            "%s | Page %s/%s | Observations: %s",
            indicator_code,
            page_number,
            total_pages,
            len(observations),
        )

        # 4. Normalize the page.
        records = [
            normalize_observation(
                observation=observation,
                indicator_code=indicator_code,
                indicator_name=indicator_name,
                page_number=page_number,
                object_key=object_key,
                fetched_at=fetched_at,
            )
            for observation in observations
        ]

        # 5. Load this page into ClickHouse.
        if records:

            load_info = pipeline.run(
                create_page_resource(records)
            )

            logger.info(
                "%s | Page %s | dlt load completed",
                indicator_code,
                page_number,
            )

            logger.info("%s", load_info)

        else:
            logger.info(
                "%s | Page %s | No observations to load",
                indicator_code,
                page_number,
            )

        # 6. Only mark complete after successful loading.
        mark_page_complete(
            s3_client=s3_client,
            indicator_code=indicator_code,
            manifest=manifest,
            page_number=page_number,
            object_key=object_key,
        )

        total_rows += len(records)
        loaded_pages += 1

    logger.info(
        "Completed indicator: %s | "
        "Rows processed: %s | "
        "Pages loaded: %s | "
        "Pages skipped: %s",
        indicator_code,
        total_rows,
        loaded_pages,
        skipped_pages,
    )

# 11. Main pipeline
def main():

    logger.info("Starting World Bank ingestion")

    s3_client = create_s3_client()

    ensure_bucket_exists(s3_client)

    client, session = create_http_client()

    destination = dlt.destinations.clickhouse(
        credentials={
            "host": CLICKHOUSE_CONFIG["host"],
            "port": 9000,
            "http_port": CLICKHOUSE_CONFIG["port"],
            "username": CLICKHOUSE_CONFIG["username"],
            "password": CLICKHOUSE_CONFIG["password"],
            "database": "raw",
            "secure": 0,
        }
    )

    pipeline = dlt.pipeline(
        pipeline_name=PIPELINE_NAME,
        destination=destination,
    )

    try:

        for indicator_code, indicator_name in INDICATORS.items():

            process_indicator(
                s3_client=s3_client,
                client=client,
                pipeline=pipeline,
                indicator_code=indicator_code,
                indicator_name=indicator_name,
            )

        logger.info(
            "World Bank ingestion completed successfully"
        )

    finally:
        session.close()


if __name__ == "__main__":
    main()
