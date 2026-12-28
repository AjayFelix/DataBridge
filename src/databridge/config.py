"""Settings, read from environment variables or a .env file."""
import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import find_dotenv, load_dotenv

# usecwd: look for .env where the command is run, not where the package lives.
load_dotenv(find_dotenv(usecwd=True))


@dataclass(frozen=True)
class Settings:
    postgres_dsn: str
    postgres_schema: str
    mapping_path: Path
    data_dir: Path

    @property
    def duckdb_path(self) -> Path:
        return self.data_dir / "databridge.duckdb"

    @property
    def staging_dir(self) -> Path:
        return self.data_dir / "staging"


def get_settings() -> Settings:
    return Settings(
        postgres_dsn=os.environ.get("POSTGRES_DSN") or "postgresql://localhost:5432/databridge",
        postgres_schema=os.environ.get("POSTGRES_SCHEMA") or "public",
        mapping_path=Path(os.environ.get("DATABRIDGE_MAPPING") or "mapping/banking.xlsx"),
        data_dir=Path(os.environ.get("DATABRIDGE_DATA_DIR") or "data"),
    )
