"""tenant-users-settings stream for tap-pa-wizard.

GET /api/reporting/tenant-users-settings — one row per ``TenantUsersSettings``:
the mirror of a ServiceTitan user as PA Wizard sees it.

**This is by far the largest dataset** — ~27 KB/row, 4,386 rows, ~117 MB whole
(the ``permissions`` array drives the size). The API caps ``limit`` at 250 for
this endpoint, so ``page_size`` is pinned at 250 (~6.5 MB/page); never raise it.
The Singer SDK yields page-by-page, so the whole set is never buffered in memory.

Schema notes (verified against production 2026-08-08):

* ``id`` is the Vertex DB integer PK.
  ``user-tenant-data.tenant_user_settings_ids`` → this stream's ``id``.
* ``user_id`` is a **string** here (the ST user id), not an int.
* ``role`` and ``permissions`` are **``string[]``** on the wire, so they're
  typed as string arrays (VARIANT array of strings; no nested-key stripping
  risk). Heads-up for downstream: the API double-encodes each element as a JSON
  string (e.g. ``role`` = ``['{"id": "22", "name": ""}']``, ``permissions``
  elements wrap a Python-repr blob), so dbt must ``TRY_PARSE_JSON`` each element,
  not treat them as clean names.
"""

from __future__ import annotations

from singer_sdk import typing as th

from tap_pa_wizard.client import PaWizardStream


class TenantUsersSettingsStream(PaWizardStream):
    """PA Wizard mirror of ServiceTitan users (full snapshot; largest dataset)."""

    name = "tenant_users_settings"
    path = "/api/reporting/tenant-users-settings"
    primary_keys = ("id",)
    replication_key = None
    page_size = 250  # HARD cap — ~27 KB/row; limit>250 is a 27 MB+ response. Do not raise.

    schema = th.PropertiesList(
        th.Property("id", th.IntegerType),  # PK — never required=True (NOT NULL footgun)
        th.Property("tenant_id", th.IntegerType),  # Vertex DB int PK
        th.Property("tenant_name", th.StringType),
        th.Property("st_id", th.StringType),
        th.Property("user_id", th.StringType),  # ST user id — string, not int
        th.Property("login_name", th.StringType),
        th.Property("name", th.StringType),
        th.Property("first_name", th.StringType),
        th.Property("last_name", th.StringType),
        th.Property("email", th.StringType),
        th.Property("phone", th.StringType),
        th.Property("role", th.ArrayType(th.StringType)),  # JSON-encoded strings
        th.Property("permissions", th.ArrayType(th.StringType)),  # JSON-encoded strings (large)
        th.Property("active", th.BooleanType),
    ).to_dict()
