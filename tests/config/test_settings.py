from property_finder_ingestion.config.settings import Settings


def test_settings_reads_database_url(monkeypatch) -> None:
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/app")
    settings = Settings.from_env()
    assert settings.database_url.startswith("postgresql://")
