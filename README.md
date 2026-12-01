# WA Suite 24/7 — WhatsApp Multisesión, Auto-Respuestas & Remarketing

Aplicación web completa en **Python (FastAPI + WebSockets + SQLite WAL + Neonize/whatsmeow)** diseñada para operar **24/7 en Render.com** dentro de un único contenedor Docker con almacenamiento persistente (`Persistent Disk`).

## Características Principales
- **Multisesión 100% Aislada:** Crea, nombra, vincula por QR en tiempo real, pausa, reanuda y elimina múltiples cuentas de WhatsApp independientes. Todos los datos (tablas SQLite, credenciales `neonize` y archivos multimedia) están segmentados por `session_id`.
- **Persistencia 24/7 + Watchdog:** Al iniciar o redesplegar desde GitHub, la app lee `{DATA_DIR}/sessions/` y reconecta automáticamente todas las sesiones activas sin volver a pedir QR. Incluye un *watchdog* automático con backoff exponencial.
- **Respuestas Automáticas Inteligentes:** CRUD completo por sesión, palabras clave insensibles a mayúsculas/tildes (*contiene*, *exacta*, *empieza con*), texto + uno o varios archivos adjuntos (imagen, video, audio, PDF, DOCX) y delay aleatorio simulando *"escribiendo..."*.
- **Registro Automático de Clientes por Día:** Captura automáticamente cada número que escribe agrupado por fecha (`YYYY-MM-DD`) con exportación CSV.
- **Remarketing Anti-baneo con Historial:** Crea campañas por un día, múltiples días o rango de fechas, con texto/multimedia opcional, cola asíncrona con delay aleatorio configurable, pausa/reanudación sin duplicados y registro detallado de éxitos/fallos.
- **Chat en Vivo (WebSockets):** Interfaz estilo WhatsApp Web en tiempo real por sesión con vista previa/descarga de multimedia y envío manual de texto o archivos.

## Estructura del Proyecto
```text
├── app/
│   ├── config.py                  # DATA_DIR, PORT, APP_TIMEZONE y rutas aisladas
│   ├── database.py                # SQLite en modo WAL + Foreign Keys ON
│   ├── main.py                    # FastAPI app + lifespan (auto-reconexión + watchdog)
│   ├── models/                    # Esquema relacional aislado por session_id
│   ├── services/                  # WebSockets, Media, Contactos, Auto-Reply, Remarketing
│   ├── whatsapp_manager/          # Workers neonize en hilos dedicados + Watchdog 24/7
│   ├── routes/                    # Endpoints REST, Media, WebSockets y GET /health
│   ├── templates/index.html       # Frontend SPA (Tailwind CSS + Alpine.js)
│   └── static/                    # app.js + styles.css
├── Dockerfile                     # Python 3.11-slim + libmagic1 + ffmpeg (--workers 1)
├── render.yaml                    # Render Blueprint (env: docker + Persistent Disk /var/data)
├── requirements.txt
└── .gitignore
```

## Despliegue en Render.com vía GitHub (Blueprint)
1. **Subir a GitHub:**
   ```bash
   git init
   git add .
   git commit -m "Initial commit: WA Suite 24/7 Multisesion & Remarketing"
   git branch -M main
   git remote add origin https://github.com/Jonathanc1923/klaskb.git
   git push -u origin main
   ```
2. **Conectar a Render:**
   - Entra a [Render Dashboard](https://dashboard.render.com) → **New +** → **Blueprint**.
   - Selecciona tu repositorio de GitHub.
   - Render detectará automáticamente `render.yaml`, configurará el servicio Docker con `DATA_DIR=/var/data`, `healthCheckPath: /health` y montará el **Persistent Disk** de 5 GB en `/var/data`.
   - Haz clic en **Apply** y espera a que termine el build.
3. **Notas importantes para Render:**
   - Los *Persistent Disks* requieren plan **Starter** (o superior) en Render y operan con 1 instancia (`--workers 1`), ideal para sesiones persistentes de WhatsApp y SQLite WAL.
   - Ajusta `APP_TIMEZONE` en `render.yaml` o en el panel de Render (por defecto `America/Bogota`) para que el corte diario `YYYY-MM-DD` coincida con tu zona horaria.

## Ejecución Local
```bash
python -m venv .venv
# Windows: .venv\Scripts\activate  |  Linux/Mac: source .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000 --workers 1
```
Luego abre `http://localhost:8000` (los datos locales se guardan en `./data/`).
