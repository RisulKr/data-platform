import json
import logging
import os
from uuid import uuid4

from dotenv import load_dotenv

from ingestion.common.config import S3_CONFIG
from ingestion.common.utils import create_s3_client
from ingestion.sources.tmdb.extract_api_data import get_api_data

load_dotenv()

logger = logging.getLogger(__name__)

MOVIE_BASE_URL = os.getenv("MOVIE_BASE_URL")
MOVIE_BASE_API_KEY = os.getenv("MOVIE_BASE_API_KEY")
MOVIE_ENDPOINT = "/person/popular"
S3_PREFIX = "bronze/tmdb/person/popular"
CHECKPOINT_KEY = "bronze/tmdb/checkpoint/person/popular_persons.json"


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    s3_client = create_s3_client()
    popular_actor_count = sum(1 for _ in get_api_data(
        s3_client=s3_client, MOVIE_BASE_API_KEY=MOVIE_BASE_API_KEY, 
        MOVIE_BASE_URL=MOVIE_BASE_URL, MOVIE_ENDPOINT=MOVIE_ENDPOINT, 
        s3_prefix=S3_PREFIX, CHECKPOINT_KEY=CHECKPOINT_KEY, ARRAY_KEY="results"))
    logger.info("Finished archiving %s popular actors", popular_actor_count)