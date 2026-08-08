"""user-tenant-data stream for tap-pa-wizard.

GET /api/reporting/user-tenant-data — one row per ``UserTenantData``: a PA
Wizard user and the ServiceTitan tenant(s) their account is linked to.
Small on the wire (~1 KB/row, 513 rows on 2026-08-08) but slow per row (each
fans out to related tenant records), so page size stays at 500.

Schema notes (verified against production 2026-08-08):

* **``tenant_password`` is never returned** by the API. Don't add it.
* **Always empty in practice**: ``tenant_business_unit`` (0/513) and
  ``tenant_user_permissions`` (0/513). Kept for completeness; don't build
  metrics on them — use ``tenant-users-settings.permissions`` for permissions.
* **Typed vs. dynamic arrays.** ``tenant_ids`` / ``tenant_names`` /
  ``tenant_user_settings_ids`` are homogeneous scalar arrays (``int[]`` /
  ``string[]``) and are typed as such. ``tenant_user_roles`` is ``json[]`` of
  ``{id, name}`` objects — JSON-encoded to a string by the base
  ``post_process`` (``json_string_fields``) so the SDK can't strip its nested
  keys. dbt ``TRY_PARSE_JSON`` restores it.
* ``tenant_ids`` / ``tenant_names`` are **Vertex DB integer PKs**, not
  ServiceTitan string tenant ids.
* Join: ``tenant_user_settings_ids`` → ``tenant-users-settings.id``;
  ``user_id`` / ``username`` ← ``wizard-completions.completed_by_id`` /
  ``completed_by_username`` (142/142 resolve, no orphans).
"""

from __future__ import annotations

from singer_sdk import typing as th

from tap_pa_wizard.client import PaWizardStream


class UserTenantDataStream(PaWizardStream):
    """PA Wizard user ↔ tenant links (full snapshot)."""

    name = "user_tenant_data"
    path = "/api/reporting/user-tenant-data"
    primary_keys = ("id",)
    # Full snapshot: the endpoint has no incremental filter. target-snowflake
    # MERGEs on the PK, so each run is idempotent.
    replication_key = None
    page_size = 500

    json_string_fields = ("tenant_user_roles", "tenant_user_permissions")

    schema = th.PropertiesList(
        th.Property("id", th.IntegerType),  # PK — never required=True (NOT NULL footgun)
        th.Property("user_id", th.IntegerType),
        th.Property("username", th.StringType),
        th.Property("user_email", th.StringType),
        th.Property("main_tenant_id", th.IntegerType),
        th.Property("main_tenant_name", th.StringType),
        th.Property("tenant_ids", th.ArrayType(th.IntegerType)),
        th.Property("tenant_names", th.ArrayType(th.StringType)),
        th.Property("tenant_user_settings_ids", th.ArrayType(th.IntegerType)),
        th.Property("enterprise_user", th.BooleanType),
        th.Property("enterprise_user_id", th.StringType),
        th.Property("enterprise_network_id", th.IntegerType),
        th.Property("enterprise_status", th.IntegerType),
        th.Property("enterprised_locked", th.BooleanType),
        th.Property("connected", th.BooleanType),
        th.Property("is_local_account", th.BooleanType),
        th.Property("is_test_sync_record", th.BooleanType),
        th.Property("tenant_username", th.StringType),
        th.Property("tenant_email", th.StringType),
        th.Property("tenant_phone", th.StringType),
        th.Property("tenant_business_unit", th.IntegerType),  # always null in practice
        # Dynamic shape ({id, name} objects) — JSON-encoded to a string in post_process.
        th.Property("tenant_user_roles", th.StringType),
        th.Property("tenant_user_permissions", th.StringType),  # always empty in practice
    ).to_dict()
