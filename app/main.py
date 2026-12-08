from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from app.config import settings
from app.database import init_db
from app.routes import (
    auto_replies_router,
    chat_router,
    contacts_router,
    health_router,
    media_router,
    remarketing_router,
    sessions_router,
    ws_router,
)
from app.services.remarketing_service import remarketing_manager
from app.services.storage_service import emergency_startup_cleanup
from app.whatsapp_manager.manager import whatsapp_manager

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)

APP_DIR = Path(__file__).resolve().parent
TEMPLATES_DIR = APP_DIR / "templates"
STATIC_DIR = APP_DIR / "static"


@asynccontextmanager
async def lifespan(_app: FastAPI):
    logger.info("Iniciando plataforma WhatsApp Multi-Sesión (DATA_DIR=%s)", settings.data_dir)
    settings.ensure_directories()
    # Liberar espacio antes de escribir en SQLite si el disco persistente quedó lleno
    emergency_startup_cleanup()
    init_db()
    await remarketing_manager.startup()
    await whatsapp_manager.startup()
    yield
    logger.info("Apagando servicios de WhatsApp y Remarketing...")
    await remarketing_manager.shutdown()
    await whatsapp_manager.shutdown()


app = FastAPI(
    title="WhatsApp Multi-Sesión CRM & Remarketing",
    version="1.0.0",
    lifespan=lifespan,
)

STATIC_DIR.mkdir(parents=True, exist_ok=True)
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")
templates = Jinja2Templates(directory=str(TEMPLATES_DIR))

# Registrar routers
app.include_router(health_router)
app.include_router(sessions_router)
app.include_router(contacts_router)
app.include_router(chat_router)
app.include_router(auto_replies_router)
app.include_router(remarketing_router)
app.include_router(media_router)
app.include_router(ws_router)


@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    return templates.TemplateResponse(
        request=request,
        name="index.html",
        context={
            "timezone_name": settings.timezone_name,
            "today_str": settings.today_str(),
        },
    )


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "app.main:app",
        host="0.0.0.0",
        port=int(os.getenv("PORT", "8000")),
        workers=1,
        proxy_headers=True,
        forwarded_allow_ips="*",
    )
