"""Tests for tap-pa-wizard.

The SDK harness (``get_tap_test_class``) runs discovery + record-emission tests
against the live API, so it only runs when ``TAP_PA_WIZARD_API_TOKEN`` is set
(and the ``/api/reporting/*`` routes are deployed). The offline tests below run
with no credentials and pin the schema/behavior decisions that are easy to
"clean up" and silently regress.
"""

from __future__ import annotations

import os
from decimal import Decimal

import pytest
from singer_sdk.testing import get_tap_test_class

from tap_pa_wizard.client import OffsetPaginator, PaWizardStream
from tap_pa_wizard.streams import (
    TenantUsersSettingsStream,
    UserTenantDataStream,
    WizardCompletionsStream,
)
from tap_pa_wizard.tap import TapPaWizard

ALL_STREAMS = (UserTenantDataStream, TenantUsersSettingsStream, WizardCompletionsStream)

# (stream class, field) pairs that must be typed as JSON-encoded strings, not
# dropped by the SDK's nested-key stripping. These are the fields documented as
# json/json[] of objects (not plain scalar arrays).
JSON_STRING_FIELDS = [
    (UserTenantDataStream, "tenant_user_roles"),
    (UserTenantDataStream, "tenant_user_permissions"),
    (WizardCompletionsStream, "completed_trades"),
    (WizardCompletionsStream, "unfinished_trades"),
    (WizardCompletionsStream, "po_data"),
]

# tenant-users-settings is capped at 250 by the API (~27 KB/row). The others
# are small. These are the values Joey verified against production.
EXPECTED_PAGE_SIZES = [
    (UserTenantDataStream, 500),
    (TenantUsersSettingsStream, 250),
    (WizardCompletionsStream, 1000),
]

TENANT_SETTINGS_MAX_PAGE_SIZE = 250


class _FakeResponse:
    """Minimal stand-in for requests.Response with a ``.json()`` method."""

    def __init__(self, payload: object) -> None:
        self._payload = payload

    def json(self) -> object:
        return self._payload


def _stream(cls: type, **config: object) -> PaWizardStream:
    """Instantiate a stream against a throwaway tap config (no validation)."""
    return cls(TapPaWizard(config={"api_token": "x", **config}, validate_config=False))


# --------------------------------------------------------------------------- #
# Schema-shape guards
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("cls", ALL_STREAMS)
def test_pk_is_not_required(cls: type) -> None:
    """PK must not be required=True — target-snowflake would make it NOT NULL."""
    assert "id" not in cls.schema.get("required", [])


def test_wizard_tenant_id_is_string() -> None:
    """wizard-completions.tenant_id is the ServiceTitan STRING id, not the int PK."""
    assert WizardCompletionsStream.schema["properties"]["tenant_id"]["type"] == ["string", "null"]


def test_settings_user_id_is_string() -> None:
    """tenant-users-settings.user_id is the ST user id (string), not an int."""
    assert TenantUsersSettingsStream.schema["properties"]["user_id"]["type"] == ["string", "null"]


@pytest.mark.parametrize(("cls", "field"), JSON_STRING_FIELDS)
def test_dynamic_fields_are_json_strings(cls: type, field: str) -> None:
    """Dynamic json/json[] fields are typed as strings AND registered for encoding."""
    assert field in cls.json_string_fields
    assert cls.schema["properties"][field]["type"] == ["string", "null"]


def test_settings_role_and_permissions_are_string_arrays() -> None:
    """role/permissions are string[] (name lists), not JSON-encoded objects."""
    props = TenantUsersSettingsStream.schema["properties"]
    for field in ("role", "permissions"):
        assert props[field]["type"] == ["array", "null"]
        assert props[field]["items"]["type"] == ["string"]
        assert field not in TenantUsersSettingsStream.json_string_fields


def test_created_job_ids_is_int_array() -> None:
    """created_job_ids is a plain int[] of ServiceTitan job ids, not JSON-encoded."""
    prop = WizardCompletionsStream.schema["properties"]["created_job_ids"]
    assert prop["type"] == ["array", "null"]
    assert prop["items"]["type"] == ["integer"]
    assert "created_job_ids" not in WizardCompletionsStream.json_string_fields


# --------------------------------------------------------------------------- #
# Per-stream page sizes
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("cls", "expected"), EXPECTED_PAGE_SIZES)
def test_page_size_per_stream(cls: type, expected: int) -> None:
    """Each stream carries its measured page size (reporting-export-api.md)."""
    assert cls.page_size == expected


def test_tenant_settings_never_exceeds_api_cap() -> None:
    """tenant-users-settings must never page above the API's 250 ceiling."""
    assert TenantUsersSettingsStream.page_size <= TENANT_SETTINGS_MAX_PAGE_SIZE


# --------------------------------------------------------------------------- #
# post_process
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("cls", ALL_STREAMS)
def test_post_process_drops_null_or_empty_pk(cls: type) -> None:
    """A record with a null/empty/missing id is dropped, not emitted."""
    stream = _stream(cls)
    assert stream.post_process({"id": None}) is None
    assert stream.post_process({"id": ""}) is None
    assert stream.post_process({}) is None


def test_post_process_keeps_valid_pk() -> None:
    """A record with a real id survives."""
    stream = _stream(UserTenantDataStream)
    assert stream.post_process({"id": 42}) == {"id": 42}


def test_post_process_json_encodes_dynamic_fields() -> None:
    """Object/array dynamic fields come out as JSON strings; typed arrays are left alone."""
    stream = _stream(WizardCompletionsStream)
    row = stream.post_process(
        {
            "id": 1,
            "completed_trades": [],
            "po_data": [{"tradeName": "Roof Replacement", "tradeId": 7}],
            "created_job_ids": [111, 222],  # typed int[] — must NOT be stringified
        },
    )
    assert row is not None
    assert row["completed_trades"] == "[]"
    assert row["po_data"] == '[{"tradeName": "Roof Replacement", "tradeId": 7}]'
    assert row["created_job_ids"] == [111, 222]


def test_post_process_json_encodes_decimals() -> None:
    """Numbers arrive as Decimal (SDK parse_float); encoding po_data must not crash."""
    stream = _stream(WizardCompletionsStream)
    row = stream.post_process(
        {"id": 1, "po_data": [{"tradeName": "Roof", "price": Decimal("5.00")}]},
    )
    assert row is not None
    assert row["po_data"] == '[{"tradeName": "Roof", "price": "5.00"}]'


def test_post_process_leaves_scalar_dynamic_field_untouched() -> None:
    """A null dynamic field is left as-is (only dict/list get JSON-encoded)."""
    stream = _stream(WizardCompletionsStream)
    row = stream.post_process({"id": 1, "po_data": None})
    assert row is not None
    assert row["po_data"] is None


# --------------------------------------------------------------------------- #
# Pagination
# --------------------------------------------------------------------------- #
def test_offset_paginator_advances_then_stops() -> None:
    """Offset climbs by page_size while has_more is true, then finishes."""
    page_size = 1000
    paginator = OffsetPaginator(page_size=page_size)
    assert paginator.current_value == 0
    assert not paginator.finished

    paginator.advance(_FakeResponse({"has_more": True, "results": []}))
    assert paginator.current_value == page_size
    assert not paginator.finished

    paginator.advance(_FakeResponse({"has_more": False, "results": []}))
    assert paginator.finished


def test_offset_paginator_stops_on_malformed_body() -> None:
    """A non-dict / envelope-less body ends the sync instead of looping."""
    paginator = OffsetPaginator(page_size=1000)
    paginator.advance(_FakeResponse([{"id": 1}]))
    assert paginator.finished


def test_get_url_params_uses_stream_page_size() -> None:
    """Base streams request their own limit + the offset from the page token."""
    stream = _stream(UserTenantDataStream)  # page_size 500
    assert stream.get_url_params(None, 0) == {"limit": 500, "offset": 0}
    assert stream.get_url_params(None, 500) == {"limit": 500, "offset": 500}


# --------------------------------------------------------------------------- #
# wizard-completions days window
# --------------------------------------------------------------------------- #
def test_wizard_url_params_include_days() -> None:
    """wizard-completions adds the days look-back on top of limit/offset."""
    stream = _stream(WizardCompletionsStream, wizard_completions_days=30)
    assert stream.get_url_params(None, 0) == {"limit": 1000, "offset": 0, "days": 30}


@pytest.mark.parametrize(("configured", "expected"), [(0, 1), (400, 365), (90, 90), (365, 365)])
def test_wizard_days_clamped(configured: int, expected: int) -> None:
    """Clamp the days look-back to the API's 1-365 range."""
    assert _stream(WizardCompletionsStream, wizard_completions_days=configured).days == expected


# --------------------------------------------------------------------------- #
# Live-API harness (opt-in via env)
# --------------------------------------------------------------------------- #
API_TOKEN = os.environ.get("TAP_PA_WIZARD_API_TOKEN")

if API_TOKEN:
    TestTapPaWizard = get_tap_test_class(
        tap_class=TapPaWizard,
        # Keep the live sync bounded so the harness doesn't pull a full year.
        config={"api_token": API_TOKEN, "wizard_completions_days": 30},
    )
