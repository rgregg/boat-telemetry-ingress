# ingress-api

Central HTTP API that authenticates each source by API key, applies the
source's default tags, and writes line protocol to that source's InfluxDB
bucket. Holds the only InfluxDB credentials.

## Configure
1. `cp .env.example .env` and set `INFLUXDB_TOKEN`. Optional:
   `INFLUXDB_QUERY_TIMEOUT` (seconds, default 20) bounds the highwater query;
   keep it below the sync agent's 60 s HTTP timeout.
2. `cp sources.example.yaml sources.yaml` and add each source. Generate a key
   hash with: `printf '%s' 'THE-API-KEY' | sha256sum`.

## Run
```bash
docker compose up -d --build
```

## Endpoints
- `GET /v1/highwater` (Bearer key) → `{"highwater": "<iso8601>"|null}`. Computed
  with `range() |> last()` (pushed down to storage, one point per series) over
  widening lookbacks (1 d, 30 d, all time), so its cost does not grow with
  bucket size.
- `POST /v1/ingest` (Bearer key, body=line protocol, optional `Content-Encoding: gzip`) → `{"written": true}`
- `GET /health` → `{"status":"ok","influxdb":true|false}`

## Test
```bash
python3 -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt && pytest
```
