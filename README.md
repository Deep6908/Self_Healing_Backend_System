# Self‑Healing Microservices Platform

Resilience demo that simulates real‑world failure modes (DB down, latency) and
automatically adapts using retry, circuit breaker, and self‑healing logic. Includes
an ML anomaly detection service and a live monitoring dashboard.

## Highlights (Resume‑ready)
- Built a **resilience brain** (Service‑B) with retry, circuit breaker, and auto‑recovery
- Added **self‑healing automation**: detect → recover → isolate → probe
- Integrated **ML anomaly detection** (Isolation Forest) with live UI
- Delivered **real‑time observability**: structured logs, metrics, Prometheus endpoints

## Why this project
- Showcases **fault tolerance**, **self‑healing**, and **observability**
- Demonstrates a practical **resilience brain** (Service‑B)
- Clear, resume‑ready architecture with real‑time UI

---

## Architecture (System Diagram)

![System Architecture](assets/system-architecture.png)

```mermaid
flowchart LR
  client[Client / Browser] -->|/api| A[Service A\nGateway]
  A -->|/process| B[Service B\nResilience Brain]
  B -->|/query| C[Service C\nDB Simulator]
  B -->|/predict| ML[ML Service\nAnomaly Detection]
  B -->|/metrics /logs /self-heal| UI[Dashboard]

  subgraph Chaos
    UI -->|Chaos Controls| B
    B -->|Forward Chaos| C
  end

  subgraph Self-Healing
    B -->|Auto‑recover or isolate| C
  end
```

---

## Features

### Resilience & Self‑Healing
- Retry with exponential backoff
- Circuit breaker (closed → open → half‑open)
- Auto‑recover (clear chaos) and isolate on persistence
- Rule‑based + ML anomaly detection

### Observability
- Structured logs
- Prometheus metrics endpoints
- Self‑healing timeline & status card

### Dashboard
- Live health, metrics, logs
- Chaos controls
- ML anomaly status
- Self‑healing state (human‑readable)
- **Auth & account isolation** — Supabase (Google/GitHub); per‑user logs and self‑heal events

---

## Quickstart (Docker)

```bash
docker compose up --build
```

Open:
- Dashboard: `http://localhost:3000`
- Service A: `http://localhost:8000/api`

---

## Environment

Copy `dashboard/.env.example` to `dashboard/.env` and fill in your values.

**Required:**
- `REACT_APP_ADMIN_KEY` — admin key for chaos actions (match `ADMIN_API_KEY` in docker-compose)
- `REACT_APP_SUPABASE_URL`, `REACT_APP_SUPABASE_ANON_KEY` — Supabase project (auth)
- `SUPABASE_URL` — same as above; used by service‑b to verify tokens

**Optional:** `REACT_APP_AUTH_DISABLED=true` — bypass auth for local dev without Supabase

**docker-compose.yml** — set `ADMIN_API_KEY=change-me` (or your value).  
Service‑b loads `dashboard/.env` for Supabase credentials.

---

## Deployment (Render + Vercel)

### Step 1 — Supabase
1. Create a project at [supabase.com](https://supabase.com).
2. **Authentication** → **Providers** → enable **Google** and/or **GitHub**.
3. **Authentication** → **URL Configuration** → add to **Redirect URLs**:
   ```
   https://your-app.vercel.app
   https://your-app.vercel.app/
   ```
4. Copy **Project URL** and **anon public** key from **Settings** → **API**.

---

### Step 2 — Render (Backend)
1. Push this repo to GitHub.
2. In [Render](https://dashboard.render.com) → **New** → **Blueprint**.
3. Connect the repo and use the default `render.yaml`.
4. For each service that shows **"sync: false"**, set these **Environment** values:

   **sh-service-b** (required):
   - `ADMIN_API_KEY` — pick a secret value (e.g. `openssl rand -hex 24`)
   - `SUPABASE_URL` — your Supabase Project URL
   - `SUPABASE_ANON_KEY` — your Supabase anon key
   - `CORS_ALLOW_ORIGINS` — `https://your-app.vercel.app` (replace with your Vercel URL)

   **sh-service-a**:
   - `CORS_ALLOW_ORIGINS` — `https://your-app.vercel.app`

   **sh-service-c**, **sh-service-ml**:
   - `ADMIN_API_KEY` — same value as sh-service-b
   - `CORS_ALLOW_ORIGINS` — `https://your-app.vercel.app`

5. Deploy. Note the public URL for **sh-service-b** (e.g. `https://sh-service-b-xxxx.onrender.com`).

---

### Step 3 — Vercel (Frontend)
1. In [Vercel](https://vercel.com) → **Add New** → **Project**.
2. Import the same repo. Set **Root Directory** to `dashboard`.
3. Add **Environment Variables**:
   | Variable | Value |
   |----------|-------|
   | `REACT_APP_API_BASE_URL` | `https://sh-service-b-xxxx.onrender.com` (your service-b URL) |
   | `REACT_APP_ADMIN_KEY` | Same as `ADMIN_API_KEY` |
   | `REACT_APP_SUPABASE_URL` | Your Supabase Project URL |
   | `REACT_APP_SUPABASE_ANON_KEY` | Your Supabase anon key |
4. Deploy. Copy the Vercel URL (e.g. `https://your-app.vercel.app`).

---

### Step 4 — Link URLs
1. In **Render** → **sh-service-b** → **Environment** → set `CORS_ALLOW_ORIGINS` to your Vercel URL.
2. In **Supabase** → add your Vercel URL to **Redirect URLs** if not already added.

---

> **Public vs private services:** `sh-service-a` and `sh-service-b` are web (public). `sh-service-c` and `sh-service-ml` are private and reachable only via Render’s internal network.

---

## Key Endpoints

### Service B
- `/process` — core processing with retry + circuit breaker
- `/self-heal/status` — human‑readable self‑healing state
- `/logs` — structured logs
- `/metrics` — service metrics
- `/metrics/prometheus` — Prometheus format
- `/anomaly` — rule + ML anomaly status

### ML Service
- `/predict` — anomaly prediction
- `/retrain` — retrain model (admin‑only)

---

## Self‑Healing Logic (Option C)

1. **Detect anomaly** (rule + ML)
2. **Recover**: clear injected faults
3. **If anomaly persists**: isolate by opening circuit
4. **Probe recovery** (half‑open)

---

## Tech Stack

- **Backend**: FastAPI, Requests
- **Resilience**: Circuit breaker + retry
- **ML**: Isolation Forest (scikit‑learn)
- **Observability**: Prometheus client, structured logs
- **Frontend**: React
- **Infra**: Docker Compose

---

## Demo Tip

Break DB, generate traffic, watch auto‑recovery:

```powershell
1..20 | ForEach-Object { Invoke-RestMethod http://localhost:8000/api | Out-Null }
```

Or use the **Generate Load** button in the dashboard for one‑click demos.

---

## Repository Layout

```
backend/
  service-a/         # Gateway
  service-b/         # Resilience brain
  service-c/         # Chaos target
  service-ml/        # ML anomaly detection
dashboard/           # React UI
```
