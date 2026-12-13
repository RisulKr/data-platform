
from fastapi import FastAPI, HTTPException

from openai import APIError, AuthenticationError, RateLimitError

from ai_analyst.app.schemas.chat import (
    SQLGenerationRequest,
    SQLGenerationResponse,
)
from ai_analyst.app.services.sql_generator import generate_sql
from ai_analyst.app.services.sql_validator import SQLValidationError


app = FastAPI(
    title="Global Data Intelligence API",
    description="AI-powered analytical SQL generation",
    version="0.1.0",
)


@app.get("/health")
async def health():
    return {
        "status": "healthy",
        "service": "ai-analyst",
    }


@app.post(
    "/api/v1/generate-sql",
    response_model=SQLGenerationResponse,
)
async def generate_sql_endpoint(
    request: SQLGenerationRequest,
):
    try:
        return await generate_sql(request.question)

    except SQLValidationError as exc:
        raise HTTPException(
            status_code=422,
            detail=str(exc),
        ) from exc

    except AuthenticationError as exc:
        raise HTTPException(
            status_code=502,
            detail="OpenAI API authentication failed.",
        ) from exc

    except RateLimitError as exc:
        raise HTTPException(
            status_code=503,
            detail="OpenAI API rate limit reached.",
        ) from exc

    except APIError as exc:
        raise HTTPException(
            status_code=502,
            detail="OpenAI API request failed.",
        ) from exc

    except ValueError as exc:
        raise HTTPException(
            status_code=502,
            detail="AI response could not be processed.",
        ) from exc
