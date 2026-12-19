import pytest
from pydantic import ValidationError

from shared_contracts.actions import (
    ACTION_CATALOG,
    DISRUPTIVE_ACTIONS,
    MAJOR_ACTIONS,
    ActionCategory,
    ActionResult,
    ActionType,
    category_of,
    is_supported,
    supported_actions,
    to_action_type,
)
from shared_contracts.events import ActionOutcome, ResourceRef


def test_every_action_type_is_in_the_catalog():
    assert set(ACTION_CATALOG) == set(ActionType)
    for at, spec in ACTION_CATALOG.items():
        assert spec.action_type is at
        assert spec.description


def test_major_actions_are_the_human_in_the_loop_ones():
    assert {ActionType.UPGRADE_CLUSTER, ActionType.CHANGE_NETWORK_POLICY, ActionType.DELETE_PVC} == MAJOR_ACTIONS


def test_disruptive_actions():
    assert {ActionType.RESTART_POD, ActionType.CORDON_NODE, ActionType.DRAIN_NODE} == DISRUPTIVE_ACTIONS


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("restart_pod", ActionType.RESTART_POD),
        (" Scale_Deployment ", ActionType.SCALE_DEPLOYMENT),
        (ActionType.DRAIN_NODE, ActionType.DRAIN_NODE),
        ("rm -rf /", None),
        ("", None),
    ],
)
def test_to_action_type(raw, expected):
    assert to_action_type(raw) is expected


def test_is_supported_and_category_of():
    assert is_supported("patch_resources")
    assert not is_supported("delete_namespace")
    assert category_of("delete_pvc") is ActionCategory.MAJOR
    assert category_of("notify") is ActionCategory.OBSERVE
    assert category_of("scale_deployment") is ActionCategory.NON_DESTRUCTIVE
    assert category_of("nope") is None


def test_supported_actions_catalog_and_scope_filter():
    everything = supported_actions()
    assert len(everything) == len(ActionType)
    azure = supported_actions("azure")
    assert {a["action_type"] for a in azure} == {"scale_node_pool", "upgrade_cluster"}
    entry = next(a for a in everything if a["action_type"] == "adjust_hpa")
    assert entry["parameters"] == ["namespace", "deployment", "min_replicas", "max_replicas"]
    assert set(entry) == {"action_type", "category", "reversible", "scope", "description", "parameters"}


def test_action_result_as_dict():
    r = ActionResult(
        success=True,
        details={"to_replicas": 4},
        rollback_info={"replicas": 3},
        action_type="scale_deployment",
        target=ResourceRef(kind="Deployment", name="web", namespace="web-apps"),
        outcome=ActionOutcome.SUCCEEDED,
    )
    d = r.as_dict()
    assert d["success"] is True and d["outcome"] == "succeeded"
    assert d["target"] == {
        "kind": "Deployment",
        "name": "web",
        "namespace": "web-apps",
        "api_version": None,
        "uid": None,
    }
    assert d["rollback_info"] == {"replicas": 3}


def test_action_result_rejects_unknown_fields():
    with pytest.raises(ValidationError):
        ActionResult(success=True, action_type="x", outcome=ActionOutcome.SUCCEEDED, surprise=1)
