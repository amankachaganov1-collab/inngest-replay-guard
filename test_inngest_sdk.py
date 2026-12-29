"""Real inngest 0.5.21 SDK integration tests via mocked.trigger and Middleware."""

import pytest

pytest.importorskip("inngest")

import demo_inngest as demo  # noqa: E402


@pytest.fixture(scope="module")
def results(tmp_path_factory):
    return demo.run_demo(tmp_path_factory.mktemp("inngest_demo"))


def test_sdk_alone_silently_double_charges_and_swaps_receipts(results):
    assert results["plain_status"] == "Status.COMPLETED"
    assert results["plain_charged"] == ["alice", "alice"]
    assert results["plain_output"] == {"bob": "receipt-for-alice", "alice": "receipt-for-alice"}


def test_strict_middleware_blocks_reused_step_id(results):
    assert results["guarded_status"] == "Status.FAILED"
    assert "reused" in results["guarded_error"]
    assert results["guarded_diags"] >= 1


def test_entity_scoped_step_ids_complete_correctly_even_when_order_flips(results):
    assert results["fixed_status"] == "Status.COMPLETED"
    assert results["fixed_charged"] == ["alice", "bob"]
    assert results["fixed_output"] == {"bob": "receipt-for-bob", "alice": "receipt-for-alice"}


def test_durable_step_guard_prevents_post_crash_double_charge(results):
    assert results["unguarded_charges"] == 2
    assert results["guarded_step_charges"] == 1
    assert results["guarded_step_match"] is True


def test_middleware_stamps_deterministic_event_ids(results):
    assert results["default_event_id"] == ""
    assert results["stamped_ids_equal"] is True
    assert results["stamped_event_id"].startswith("ev_")
