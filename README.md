# ReguGuard Web App

ReguGuard is now a Flask-served web app:

- Frontend: `frontend/index.html`
- Backend API: `backend/app.py`
- Local vector store: `backend/chroma_db`
- Realtime updates: `GET /api/events` using Server-Sent Events

## Run Locally

From `E:\projects\reguGuard\backend`:

```powershell
pip install -r requirements.txt
python chroma_setup.py
python app.py
```

For local login, copy `backend/.env.example` to `backend/.env` and set:

```env
FLASK_SECRET_KEY=change-this
COMPANY_EMAIL=admin@company.com
COMPANY_PASSWORD=admin123
```

Open:

```text
http://localhost:5000
```

The dashboard calls the API from the same origin, so it can also be deployed behind one domain.

## Current API

- `GET /api/health`
- `GET, POST /api/regulations`
- `GET /api/regulations/<id>`
- `GET, POST /api/tasks`
- `PUT, DELETE /api/tasks/<id>`
- `GET /api/agents`
- `POST /api/agents/<id>/trigger`
- `GET /api/activity`
- `GET /api/search?q=...`
- `GET /api/dashboard-stats`
- `GET, PUT /api/compliance-score`
- `POST /api/scan`
- `GET /api/scan/history`
- `GET /api/events`

## What You Need For A Real Realtime Product

For an MVP, keep Flask plus Server-Sent Events and use PostgreSQL for durable records. Keep ChromaDB only for semantic search over regulations and policy text.

For production, use:

- Primary database: PostgreSQL, preferably Supabase Postgres or Neon.
- Realtime transport: Supabase Realtime, Firebase, or WebSockets with Redis Pub/Sub.
- Vector database: ChromaDB for local/dev, or pgvector/Pinecone/Weaviate for hosted production.
- Background jobs: Celery/RQ plus Redis for scheduled regulatory scans.
- External regulatory APIs/sources: EUR-Lex, Federal Register, SEC, RBI notifications, FTC, ICO, MeitY, and any jurisdiction-specific feeds you need.
- Auth: Supabase Auth, Auth0, Clerk, or Firebase Auth.

Recommended stack for this project: Supabase Postgres + Supabase Realtime + pgvector. It gives you database, auth, realtime subscriptions, storage, and vector search in one platform.
