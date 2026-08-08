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

| Stream                  | Endpoint                              | Replication              | Rows (8/8) | Page size | Primary key |
|-------------------------|---------------------------------------|--------------------------|-----------:|----------:|-------------|
| `user_tenant_data`      | `GET /api/reporting/user-tenant-data` | full table (snapshot)    | 513        | 500       | `id`        |
| `tenant_users_settings` | `GET /api/reporting/tenant-users-settings` | full table (snapshot) | 4,386   | **250**   | `id`        |
| `wizard_completions`    | `GET /api/reporting/wizard-completions?days=N` | full table (rolling `days` window) | 116 (90 d) | 1000 | `id` |

> **Full-table, not incremental.** None of the export endpoints accept a
> `modifiedOnOrAfter`-style filter, so every run pulls the full snapshot (or, for
> `wizard_completions`, the last `days` window). `target-snowflake` MERGEs on the
> primary key, so this is idempotent and completions already landed stay in the
> warehouse even after they age past the `days` window.
>
> **Page size is per-stream, not global.** Row sizes differ ~30×.
> `tenant_users_settings` is ~27 KB/row (~117 MB whole) and the API caps its
> `limit` at **250** — never raise it. The Singer SDK yields page-by-page, so no
> dataset is buffered whole in memory.
>
> **`wizard_completions` history is capped at 365 days** — the API clamps `days`
> to 1–365, so anything older than a year is unreachable via this endpoint.
>
> **Always-empty fields (verified 8/8, kept for forward-compat):**
> `wizard_completions.completed_trades` (0/142 — its docs lie; derive trades from
> `po_data[].tradeName`, spine off `created_job_ids`), `user_tenant_data`'s
> `tenant_business_unit` and `tenant_user_permissions` (0/513 — use
> `tenant_users_settings.permissions` instead).
>
> **Dynamic `json`/`json[]`-of-object fields** (`tenant_user_roles`,
> `tenant_user_permissions`, `completed_trades`, `unfinished_trades`, `po_data`)
> are JSON-encoded to string columns so the SDK can't silently strip their nested
> keys — `TRY_PARSE_JSON` them downstream in dbt. Plain scalar arrays (`role`,
> `permissions`, `created_job_ids`, `tenant_ids`, …) stay native VARIANT arrays.

## Configuration

| Setting                   | Required | Default                                        | Description |
|---------------------------|----------|------------------------------------------------|-------------|
| `api_token`               | yes      | —                                              | Bearer token for the reporting API (**secret**). Same token as the weekly usage-metrics email. |
| `api_url`                 | no       | `https://schedule.vertexservicepartners.com`   | Base URL of the PA Wizard host (no trailing `/api`, no trailing slash on paths). |
| `wizard_completions_days` | no       | `365`                                          | Look-back window for `wizard_completions` (clamped 1–365). |

Page sizes are fixed per-stream in code (see the Streams table); there is no
global `page_size` knob, since one size can't fit datasets that differ 30× in
row size.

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
* **No trailing slash on paths.** `.../wizard-completions/` returns `404` even
  though the route is live — that's the likeliest false-404 you'd hit.
* **Don't schedule pulls between 02:00–03:00 UTC.** The nightly ServiceTitan sync
  rewrites the tables behind `user_tenant_data` and `tenant_users_settings`, and
  offset pagination can skip or repeat rows mid-rewrite. Enforce this in the
  dagster-vertex schedule when wiring the pipeline.

### Route status

Routes went live 2026-08-08. Sanity check (expect `401`):

```bash
curl -sS -o /dev/null -w "%{http_code}\n" \
  "https://schedule.vertexservicepartners.com/api/reporting/wizard-completions"
# 401 = live · 200 = live (valid token sent) · 404 = wrong URL / stale Django (check trailing slash first, then ask Joey) · 503 = droplet token unset
```

## Develop

```bash
uv venv && source .venv/bin/activate
uv pip install -e '.[s3]' && uv pip install --group test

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

1. ~~Routes live (2026-08-08) and smoke-tested against production~~ ✅
2. Publish this repo, then wire it into `dagster-vertex` per tenant (Meltano
   `MeltanoPipeline` → `target-snowflake`, schema `PA_WIZARD_RAW_<TENANT>`),
   scheduling **outside 02:00–03:00 UTC**.
3. Add the dbt `arch_prep/pa_wizard/stg_pa_wizard__*` staging layer.
