# tap-pa-wizard

A [Singer](https://www.singer.io/) tap for the **PA Wizard** (Vertex Home)
reporting export API, built with the
[Meltano Singer SDK](https://sdk.meltano.com).

PA Wizard is the Vertex estimate → ServiceTitan job wizard. Its data lives in a
Postgres database on a DigitalOcean droplet that is **not** publicly reachable —
so instead of opening the DB, this tap pulls row-level data over HTTPS from the
token-protected `/api/reporting/*` export endpoints and lands it in the Vertex
warehouse (Snowflake `ARCH_RAW`, via `target-snowflake`, once wired into
`dagster-vertex`).

## Streams

| Stream                  | Endpoint                              | Replication              | Primary key |
|-------------------------|---------------------------------------|--------------------------|-------------|
| `user_tenant_data`      | `GET /api/reporting/user-tenant-data` | full table (snapshot)    | `id`        |
| `tenant_users_settings` | `GET /api/reporting/tenant-users-settings` | full table (snapshot) | `id`     |
| `wizard_completions`    | `GET /api/reporting/wizard-completions?days=N` | full table (rolling `days` window) | `id` |

> **Full-table, not incremental.** None of the export endpoints accept a
> `modifiedOnOrAfter`-style filter, so every run pulls the full snapshot (or, for
> `wizard_completions`, the last `days` window). `target-snowflake` MERGEs on the
> primary key, so this is idempotent and completions already landed stay in the
> warehouse even after they age past the `days` window.
>
> **`wizard_completions` history is capped at 365 days** — the API clamps `days`
> to 1–365, so anything older than a year is unreachable via this endpoint.
>
> **Schema note:** all three schemas are **doc-derived** (from
> `reporting-export-api.md`) and not yet validated against live data — at the
> time of writing the `/api/reporting/*` routes returned `404` (not deployed).
> Re-verify once they're live: the SDK logs `not found in catalog schema` for
> any live field missing from a schema. Fields documented only as `json` /
> `json[]` (roles, permissions, trades, `po_data`, `created_job_ids`) are
> JSON-encoded to string columns so the SDK can't silently strip their nested
> keys — `TRY_PARSE_JSON` them downstream in dbt.

## Configuration

| Setting                   | Required | Default                                        | Description |
|---------------------------|----------|------------------------------------------------|-------------|
| `api_token`               | yes      | —                                              | Bearer token for the reporting API (**secret**). Same token as the weekly usage-metrics email. |
| `api_url`                 | no       | `https://schedule.vertexservicepartners.com`   | Base URL of the PA Wizard host (no trailing `/api`). |
| `page_size`               | no       | `1000`                                         | Pagination `limit` per request (API max 5000). |
| `wizard_completions_days` | no       | `365`                                          | Look-back window for `wizard_completions` (clamped 1–365). |

### The token

Do **not** mint a new secret. This tap reuses the existing PA Wizard metrics
token — Key Vault **`kv-vertex-ops`** secret **`pa-wizard-metrics-token`**
(the droplet's `USAGE_METRICS_TOKEN`). Provide it via the environment so it never
lands on disk:

```bash
export TAP_PA_WIZARD_API_TOKEN="$(az keyvault secret show \
  --vault-name kv-vertex-ops --name pa-wizard-metrics-token --query value -o tsv)"
```

## API notes

* **Auth:** single Bearer token (`Authorization: Bearer <token>`).
* **Envelope:** every export endpoint returns
  `{"dataset", "count", "limit", "offset", "has_more", "results": [...]}`.
  Records live in `results`.
* **Pagination:** `limit`/`offset`; keep going while `has_more` is `true`.
* **`tenant_id` is two different things:** an **int** Vertex DB PK in
  `user_tenant_data`/`tenant_users_settings`, but a **string** ServiceTitan
  tenant id in `wizard_completions`. The schemas reflect this — don't "fix" it.
* **`tenant_password` is never returned** by the API. Never expect or request it.

### Route status (deploy gate)

The `/api/reporting/*` routes are only live after Vertex Home is deployed to
`schedule.vertexservicepartners.com` and Django is restarted. Check before
running:

```bash
curl -sS -o /dev/null -w "%{http_code}\n" \
  "https://schedule.vertexservicepartners.com/api/reporting/wizard-completions"
# 401 = live (proceed) · 404 = not deployed (ask Joey) · 503 = droplet token unset
```

## Develop

```bash
uv venv && source .venv/bin/activate
uv pip install -e '.[test,s3]'

# Plugin sanity (no network)
tap-pa-wizard --about
tap-pa-wizard --discover --config ENV     # ENV reads TAP_PA_WIZARD_* vars

# Live pull (writes Singer messages to stdout)
tap-pa-wizard --config ENV > out.jsonl 2> err.log
grep -c "not found in catalog schema" err.log   # expect 0

# Tests (live-API tests run only when TAP_PA_WIZARD_API_TOKEN is set)
pytest
```

Or via Meltano:

```bash
uvx meltano install
uvx meltano run tap-pa-wizard target-jsonl
```

## Next steps (wiring into the Vertex stack)

1. Ask Joey to deploy Vertex Home so `/api/reporting/*` returns `401` (not `404`).
2. Smoke-test with a real token; confirm zero `not found in catalog schema`
   warnings and fix any schema gaps the live data reveals.
3. Publish this repo, then wire it into `dagster-vertex` per tenant (Meltano
   `MeltanoPipeline` → `target-snowflake`, schema `PA_WIZARD_RAW_<TENANT>`),
   and add the dbt `arch_prep/pa_wizard/stg_pa_wizard__*` staging layer.
