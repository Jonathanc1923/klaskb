from app.routes.auto_replies import router as auto_replies_router
from app.routes.chat import router as chat_router
from app.routes.contacts import router as contacts_router
from app.routes.health import router as health_router
from app.routes.media import router as media_router
from app.routes.remarketing import router as remarketing_router
from app.routes.sessions import router as sessions_router
from app.routes.ws import router as ws_router

__all__ = [
    "health_router",
    "sessions_router",
    "contacts_router",
    "chat_router",
    "auto_replies_router",
    "remarketing_router",
    "media_router",
    "ws_router",
]
