"""Stream type classes for tap-pa-wizard."""

from __future__ import annotations

from tap_pa_wizard.streams.tenant_users_settings import TenantUsersSettingsStream
from tap_pa_wizard.streams.user_tenant_data import UserTenantDataStream
from tap_pa_wizard.streams.wizard_completions import WizardCompletionsStream

__all__ = [
    "TenantUsersSettingsStream",
    "UserTenantDataStream",
    "WizardCompletionsStream",
]
