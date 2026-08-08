"""user-tenant-data stream for tap-pa-wizard.

GET /api/reporting/user-tenant-data — one row per ``UserTenantData``: a PA
Wizard user and the ServiceTitan tenant(s) their account is linked to.

Schema notes worth knowing before you touch this file:

* **``tenant_password`` is never returned** by the API. Don't add it.
* **Typed vs. dynamic arrays.** ``tenant_ids`` / ``tenant_names`` /
  ``tenant_user_settings_ids`` are documented as homogeneous scalar arrays
  (``int[]`` / ``string[]``) and are typed as such. ``tenant_user_roles`` and
  ``tenant_user_permissions`` are documented only as ``json[]`` (array of
  objects of undocumented shape) — those are JSON-encoded to strings by the
  base ``post_process`` (``json_string_fields``) so the SDK can't strip their
  nested keys. dbt ``TRY_PARSE_JSON`` restores them.
* ``tenant_ids`` / ``tenant_names`` are **Vertex DB integer PKs**, not
  ServiceTitan string tenant ids.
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
        th.Property("tenant_business_unit", th.IntegerType),
        # Dynamic shapes — JSON-encoded to strings in post_process.
        th.Property("tenant_user_roles", th.StringType),
        th.Property("tenant_user_permissions", th.StringType),
    ).to_dict()
