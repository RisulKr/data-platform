
import json
from pathlib import Path

from openai import AsyncOpenAI

from ai_analyst.app.config import settings
from ai_analyst.app.schemas.chat import SQLGenerationResponse
from ai_analyst.app.services.sql_validator import validate_sql


PROMPT_PATH = (
    Path(__file__).resolve().parents[1]
    / "prompts"
    / "analyst_system_prompt.txt"
)

SYSTEM_PROMPT = PROMPT_PATH.read_text(encoding="utf-8")

client = AsyncOpenAI(
    api_key=settings.openai_api_key,
    timeout=30.0,
    max_retries=2,
)


OUTPUT_SCHEMA = {
    "type": "object",
    "properties": {
        "sql": {"type": "string"},
        "explanation": {"type": "string"},
        "assumptions": {
            "type": "array",
            "items": {"type": "string"},
        },
    },
    "required": ["sql", "explanation", "assumptions"],
    "additionalProperties": False,
}


async def generate_sql(
    question: str,
) -> SQLGenerationResponse:

    instructions = SYSTEM_PROMPT.format(
        database=settings.clickhouse_database,
        table_name=settings.clickhouse_table,
        max_rows=settings.ai_max_rows,
    )

    response = await client.responses.create(
        model=settings.openai_model,
        instructions=instructions,
        input=question,
        text={
            "format": {
                "type": "json_schema",
                "name": "sql_generation",
                "strict": True,
                "schema": OUTPUT_SCHEMA,
            }
        },
        max_output_tokens=1500,
    )

    if not response.output_text:
        raise ValueError("The AI returned an empty response.")

    result = json.loads(response.output_text)

    generated = SQLGenerationResponse(**result)

    if generated.sql.strip():
        validated_sql = validate_sql(
            sql=generated.sql,
            database=settings.clickhouse_database,
            table_name=settings.clickhouse_table,
        )

        generated.sql = validated_sql

    return generated
