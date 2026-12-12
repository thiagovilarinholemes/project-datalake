
import os
from pathlib import Path
from dotenv import load_dotenv

from google.auth.credentials import AnonymousCredentials
from google.cloud import bigquery

ROOT_DIR = Path(__file__).resolve().parent.parent

load_dotenv(ROOT_DIR / ".env")


def get_bigquery_client():
    mode = os.getenv("BIGQUERY_MODE", "local")
    project = os.getenv("GOOGLE_CLOUD_PROJECT")

    if mode == "local":
        endpoint = os.getenv("BIGQUERY_EMULATOR_HOST")

        if not endpoint:
            raise ValueError(
                "BIGQUERY_EMULATOR_HOST não configurado"
            )

        return bigquery.Client(
            project=project,
            credentials=AnonymousCredentials(),
            client_options={
                "api_endpoint": endpoint
            }
        )

    if mode == "production":
        return bigquery.Client(
            project=project
        )

    raise ValueError(f"Modo inválido: {mode}")
