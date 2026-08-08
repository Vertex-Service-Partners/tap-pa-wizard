"""tenant-users-settings stream for tap-pa-wizard.

GET /api/reporting/tenant-users-settings — one row per ``TenantUsersSettings``:
the mirror of a ServiceTitan user as PA Wizard sees it.

Schema notes:

* ``id`` is the Vertex DB integer PK.
  ``user-tenant-data.tenant_user_settings_ids`` → this stream's ``id``.
* ``user_id`` is a **string** here (the ST user id), not an int.
* ``role`` and ``permissions`` are documented only as ``json[]`` — JSON-encoded
  to strings by the base ``post_process`` (``json_string_fields``) so the SDK
  can't strip their nested keys. dbt ``TRY_PARSE_JSON`` restores them.
"""

from __future__ import annotations

from singer_sdk import typing as th

from tap_pa_wizard.client import PaWizardStream


class TenantUsersSettingsStream(PaWizardStream):
    """PA Wizard mirror of ServiceTitan users (full snapshot)."""

    name = "tenant_users_settings"
    path = "/api/reporting/tenant-users-settings"
    primary_keys = ("id",)
    replication_key = None

    json_string_fields = ("role", "permissions")

    schema = th.PropertiesList(
        th.Property("id", th.IntegerType),  # PK — never required=True (NOT NULL footgun)
        th.Property("tenant_id", th.IntegerType),
        th.Property("tenant_name", th.StringType),
        th.Property("st_id", th.StringType),
        th.Property("user_id", th.StringType),  # ST user id — string, not int
        th.Property("login_name", th.StringType),
        th.Property("name", th.StringType),
        th.Property("first_name", th.StringType),
        th.Property("last_name", th.StringType),
        th.Property("email", th.StringType),
        th.Property("phone", th.StringType),
        # Dynamic shapes — JSON-encoded to strings in post_process.
        th.Property("role", th.StringType),
        th.Property("permissions", th.StringType),
        th.Property("active", th.BooleanType),
    ).to_dict()
