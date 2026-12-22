from app.core.config import Settings


def test_settings_load_neon_env_local_and_preserve_env_precedence(
    monkeypatch,
    tmp_path,
) -> None:
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".env.local").write_text("DATABASE_URL=postgresql://neon/db\n")
    (tmp_path / ".env").write_text("DATABASE_URL=postgresql://existing/db\n")

    settings = Settings()

    assert settings.database_url == "postgresql://existing/db"


def test_settings_load_neon_env_local_when_dotenv_is_absent(monkeypatch, tmp_path) -> None:
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".env.local").write_text("DATABASE_URL=postgresql://neon/db\n")

    settings = Settings()

    assert settings.database_url == "postgresql://neon/db"
