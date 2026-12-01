from __future__ import annotations

import os
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


class Settings:
    """Configuración centralizada compatible con ejecución local y Render.com."""

    def __init__(self) -> None:
        self.data_dir: Path = Path(os.getenv("DATA_DIR", "./data")).resolve()
        self.sessions_dir: Path = self.data_dir / "sessions"
        self.media_dir: Path = self.data_dir / "media"
        self.db_path: Path = self.data_dir / "app.db"
        self.port: int = int(os.getenv("PORT", "8000"))
        self.timezone_name: str = os.getenv("APP_TIMEZONE", "America/Bogota")
        self.max_upload_mb: int = int(os.getenv("MAX_UPLOAD_MB", "50"))
        self.watchdog_interval_sec: int = int(os.getenv("WATCHDOG_INTERVAL_SEC", "15"))

        try:
            self.tz = ZoneInfo(self.timezone_name)
        except ZoneInfoNotFoundError:
            self.timezone_name = "UTC"
            self.tz = timezone.utc

    def ensure_directories(self) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.sessions_dir.mkdir(parents=True, exist_ok=True)
        self.media_dir.mkdir(parents=True, exist_ok=True)

    def session_dir(self, session_id: str) -> Path:
        path = self.sessions_dir / session_id
        path.mkdir(parents=True, exist_ok=True)
        return path

    def session_db_path(self, session_id: str) -> Path:
        return self.session_dir(session_id) / "neonize.db"

    def session_media_dir(self, session_id: str) -> Path:
        path = self.media_dir / session_id
        path.mkdir(parents=True, exist_ok=True)
        return path

    def now_utc(self) -> datetime:
        return datetime.now(timezone.utc)

    def now_local(self) -> datetime:
        return datetime.now(self.tz)

    def today_str(self) -> str:
        return self.now_local().strftime("%Y-%m-%d")

    def to_local_date_str(self, dt: datetime | None = None) -> str:
        target = dt or self.now_utc()
        if target.tzinfo is None:
            target = target.replace(tzinfo=timezone.utc)
        return target.astimezone(self.tz).strftime("%Y-%m-%d")


settings = Settings()
