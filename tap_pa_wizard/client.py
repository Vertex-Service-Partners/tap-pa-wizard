"""REST client handling, including PaWizardStream base class.

The PA Wizard reporting export API
(https://schedule.vertexservicepartners.com/api/reporting/*) is a small,
token-protected JSON API that fronts the (non-public) Vertex Home Postgres on
the PA Wizard DigitalOcean droplet:

* **Auth** is a single Bearer token (``Authorization: Bearer <token>``). It is
  the *same* token the weekly usage-metrics email uses — Key Vault
  ``kv-vertex-ops`` secret ``pa-wizard-metrics-token`` (droplet env
  ``USAGE_METRICS_TOKEN``). We never mint a new one.
* **Every export endpoint shares one envelope**::

      {"dataset": "...", "count": N, "limit": 1000, "offset": 0,
       "has_more": false, "results": [ ... ]}

  Records live in ``results``; ``has_more`` drives pagination.
* **Pagination** is classic ``limit``/``offset`` over a stable ``ORDER BY id``.
  Row sizes differ ~30x between datasets, so page size is set **per stream**
  (see each stream's ``page_size``), not globally — ``tenant-users-settings``
  is ~27 KB/row (~117 MB whole) and the API caps ``limit`` at 250 for it.

Because the endpoints are full snapshots (no server-side ``modifiedOnOrAfter``
filter — ``wizard-completions`` only accepts a ``days`` window), all streams
here are full-table. ``target-snowflake`` MERGEs on the primary key, so
re-pulling the snapshot each run is idempotent. The Singer SDK yields records
page-by-page, so no dataset is buffered whole in memory.
"""

from __future__ import annotations

import json
import sys
from typing import TYPE_CHECKING, Any

from singer_sdk.authenticators import BearerTokenAuthenticator
from singer_sdk.pagination import BaseAPIPaginator
from singer_sdk.streams import RESTStream

if sys.version_info >= (3, 12):
    from typing import override
else:  # pragma: no cover
    from typing_extensions import override

if TYPE_CHECKING:
    import requests
    from singer_sdk.helpers.types import Context, Record

# API-enforced ceiling on any ``limit`` (see reporting-export-api.md).
_MAX_PAGE_SIZE = 5000


class OffsetPaginator(BaseAPIPaginator):
    """``limit``/``offset`` paginator driven by the envelope's ``has_more`` flag.

    Starts at offset 0 and advances by ``page_size`` each page. Stops as soon as
    the response envelope reports ``has_more: false`` (or is not the expected
    dict shape), so a malformed body ends the sync cleanly instead of looping.
    """

    def __init__(self, page_size: int) -> None:
        """Seed the paginator at offset 0 with the given page size."""
        super().__init__(start_value=0)
        self._page_size = page_size

    @override
    def has_more(self, response: requests.Response) -> bool:
        """Return whether the API says another page follows this one."""
        body = response.json()
        return bool(isinstance(body, dict) and body.get("has_more"))

    @override
    def get_next(self, response: requests.Response) -> int:
        """Return the next offset (only called when ``has_more`` is true)."""
        return self.current_value + self._page_size


class PaWizardStream(RESTStream):
    """PA Wizard reporting-export base stream class."""

    # Records live under the shared envelope's ``results`` key.
    records_jsonpath = "$.results[*]"

    # Paths are not sensitive; logging them helps debugging.
    _LOG_REQUEST_METRIC_URLS = True

    #: Per-stream page ``limit``. Overridden by each stream to match its measured
    #: row size (reporting-export-api.md size table). ``tenant-users-settings``
    #: MUST stay <= 250; the others are small.
    page_size: int = 1000

    #: Top-level fields whose value is dynamic JSON (an object, or an array of
    #: objects of undocumented/variable shape). The Singer SDK silently strips
    #: nested keys not enumerated in the schema, so rather than lose data we
    #: type these as strings and JSON-encode them in ``post_process``. dbt
    #: ``TRY_PARSE_JSON`` restores them downstream. Subclasses override.
    json_string_fields: tuple[str, ...] = ()

    @property
    def _limit(self) -> int:
        """Return the effective page size, clamped to the API ceiling."""
        return max(1, min(self.page_size, _MAX_PAGE_SIZE))

    @property
    @override
    def url_base(self) -> str:
        """Return the API root, configurable via the ``api_url`` setting."""
        return self.config["api_url"].rstrip("/")

    @property
    @override
    def authenticator(self) -> BearerTokenAuthenticator:
        """Authenticate every request with the shared reporting Bearer token."""
        return BearerTokenAuthenticator(token=self.config["api_token"])

    @property
    @override
    def http_headers(self) -> dict[str, str]:
        """HTTP headers for each request."""
        headers = super().http_headers
        headers["Accept"] = "application/json"
        return headers

    @override
    def backoff_max_tries(self) -> int:
        """Retry generously — snapshots are large and the droplet is small."""
        return 8

    @override
    def get_new_paginator(self) -> OffsetPaginator:
        """Create an offset paginator seeded with this stream's page size."""
        return OffsetPaginator(self._limit)

    @override
    def get_url_params(
        self,
        context: Context | None,
        next_page_token: Any | None,
    ) -> dict[str, Any]:
        """Return ``limit``/``offset`` query params for the request.

        ``next_page_token`` is the offset int from :class:`OffsetPaginator`
        (0 on the first page). Subclasses that need extra params (e.g.
        ``wizard-completions``'s ``days``) call ``super()`` first.
        """
        del context
        return {"limit": self._limit, "offset": next_page_token or 0}

    @override
    def post_process(self, row: Record, context: Context | None = None) -> Record | None:
        """Drop null-PK records and JSON-encode dynamic-shape fields.

        A null primary key breaks ``target-snowflake``'s MERGE (``NULL = NULL``
        is false, so it inserts an unmergeable duplicate every run) and trips
        NOT NULL if the column were declared required. Dynamic JSON fields
        (``json_string_fields``) are stringified so the SDK cannot strip their
        un-enumerated nested keys.
        """
        del context
        for key in self.primary_keys or ():
            if row.get(key) in (None, ""):
                self.logger.warning("%s: dropping record with null/empty PK %r", self.name, key)
                return None
        for field in self.json_string_fields:
            value = row.get(field)
            if isinstance(value, (dict, list)):
                # default=str: the SDK parses JSON numbers as Decimal (to preserve
                # precision), which stdlib json.dumps can't serialize. Rendering
                # them as strings inside the blob keeps full precision; dbt casts
                # after TRY_PARSE_JSON.
                row[field] = json.dumps(value, default=str)
        return row
