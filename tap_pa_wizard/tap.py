"""PA Wizard tap class."""

from __future__ import annotations

from typing import TYPE_CHECKING

from singer_sdk import Tap
from singer_sdk import typing as th

from tap_pa_wizard import streams

if TYPE_CHECKING:
    from tap_pa_wizard.client import PaWizardStream


class TapPaWizard(Tap):
    """Singer tap for the PA Wizard reporting export API."""

    name = "tap-pa-wizard"

    config_jsonschema = th.PropertiesList(
        th.Property(
            "api_token",
            th.StringType,
            required=True,
            secret=True,
            description=(
                "Bearer token for the reporting export API. This is the same "
                "token as the weekly usage-metrics email — Key Vault "
                "kv-vertex-ops secret 'pa-wizard-metrics-token'. Do not mint a new one."
            ),
        ),
        th.Property(
            "api_url",
            th.StringType,
            default="https://schedule.vertexservicepartners.com",
            description=(
                "Base URL of the PA Wizard host (no trailing /api). Reporting "
                "paths are appended, e.g. /api/reporting/wizard-completions."
            ),
        ),
        th.Property(
            "page_size",
            th.IntegerType,
            default=1000,
            description="Pagination 'limit' per request (API maximum is 5000).",
        ),
        th.Property(
            "wizard_completions_days",
            th.IntegerType,
            default=365,
            description=(
                "Look-back window (days) for the wizard-completions stream. "
                "Clamped to 1-365 by the API. 365 maximizes first-run backfill; "
                "steady-state daily runs only need to cover the gap between runs."
            ),
        ),
    ).to_dict()

    def discover_streams(self) -> list[PaWizardStream]:
        """Return the tap's streams.

        Returns:
            A list of the tap's streams.
        """
        return [
            streams.UserTenantDataStream(self),
            streams.TenantUsersSettingsStream(self),
            streams.WizardCompletionsStream(self),
        ]


if __name__ == "__main__":
    TapPaWizard.cli()
