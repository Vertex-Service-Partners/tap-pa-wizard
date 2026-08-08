"""wizard-completions stream for tap-pa-wizard.

GET /api/reporting/wizard-completions?days=N — one row per ``WizardCompletion``:
a PA Wizard run that turned an estimate into ServiceTitan job(s). Small
(~0.9 KB/row, 116 rows in a 90-day window on 2026-08-08).

Schema notes (verified against production 2026-08-08):

* **``tenant_id`` is a STRING** here — the ServiceTitan tenant id (the same
  string used in the metrics ``by_brand`` payload / ``tenants.json`` brand map),
  NOT the Vertex DB integer PK used by the other two streams. Keep it a string.
* **``days`` window, not incremental.** The endpoint only accepts a ``days``
  look-back (default 90, clamped 1-365), so there is no true replication key.
  Full-table within the window; ``target-snowflake`` MERGEs on ``id`` so
  completions already landed stay in the warehouse even after they age past the
  window. Set ``wizard_completions_days`` high (365 max) for first-run backfill.
  History older than 365 days is unreachable via this endpoint.
* **``completed_trades`` is a trap — always ``[]``** (0/142 rows since
  2026-03-18). Its docs advertise ``[{id, name}, …]`` but the wizard never
  writes it. Kept for forward-compat and JSON-encoded, but derive trade identity
  from ``po_data[].tradeName``/``tradeId`` instead (present on ~61% of rows);
  use ``created_job_ids`` (~96%) as the per-job spine.
* ``unfinished_trades`` is ``json[]`` of ``{id, name}`` (empty in ~99% of rows).
* ``created_job_ids`` is a plain ``int[]`` of ServiceTitan job ids.
* ``po_data`` is a ``json[]`` **array** of PO objects (or ``[]``) carrying
  ``tradeId`` / ``tradeName`` — dynamic shape, JSON-encoded to a string.
* ``completed_at`` is documented ISO-8601 but may be null/empty — typed as a
  string and cast in dbt (empty strings would be dropped by ``th.DateTimeType``).
"""

from __future__ import annotations

import sys
from typing import TYPE_CHECKING, Any

from singer_sdk import typing as th

from tap_pa_wizard.client import PaWizardStream

if sys.version_info >= (3, 12):
    from typing import override
else:  # pragma: no cover
    from typing_extensions import override

if TYPE_CHECKING:
    from singer_sdk.helpers.types import Context

_MIN_DAYS = 1
_MAX_DAYS = 365
_DEFAULT_DAYS = 90  # the API's own default when unconfigured


class WizardCompletionsStream(PaWizardStream):
    """PA Wizard estimate → ServiceTitan job completions (windowed snapshot)."""

    name = "wizard_completions"
    path = "/api/reporting/wizard-completions"
    primary_keys = ("id",)
    replication_key = None
    page_size = 1000

    json_string_fields = ("completed_trades", "unfinished_trades", "po_data")

    schema = th.PropertiesList(
        th.Property("id", th.IntegerType),  # PK — never required=True (NOT NULL footgun)
        th.Property("tenant_id", th.StringType),  # ST string tenant id, NOT the Vertex int PK
        th.Property("project_id", th.StringType),
        th.Property("estimate_id", th.StringType),
        # Dynamic shapes — JSON-encoded to strings in post_process.
        th.Property("completed_trades", th.StringType),  # always [] in practice
        th.Property("unfinished_trades", th.StringType),  # {id, name}; empty ~99%
        th.Property("po_data", th.StringType),  # array of PO objects; ~61% populated
        th.Property("created_job_ids", th.ArrayType(th.IntegerType)),  # ST job ids
        th.Property("completed_at", th.StringType),  # ISO-8601 or null; cast in dbt
        th.Property("completed_by_id", th.IntegerType),
        th.Property("completed_by_username", th.StringType),
    ).to_dict()

    @property
    def days(self) -> int:
        """Return the look-back window, clamped to the API's 1-365 range."""
        configured = int(self.config.get("wizard_completions_days", _DEFAULT_DAYS))
        return max(_MIN_DAYS, min(configured, _MAX_DAYS))

    @override
    def get_url_params(
        self,
        context: Context | None,
        next_page_token: Any | None,
    ) -> dict[str, Any]:
        """Add the ``days`` look-back window on top of ``limit``/``offset``."""
        params = super().get_url_params(context, next_page_token)
        params["days"] = self.days
        return params
