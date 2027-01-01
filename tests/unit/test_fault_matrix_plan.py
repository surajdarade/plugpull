from __future__ import annotations

from plugpull.harness.matrix import build_fault_matrix_cases


def test_fault_matrix_covers_requested_crash_points_and_lookup_modes() -> None:
    cases = build_fault_matrix_cases()

    assert len(cases) == 9
    assert {case.crash_point for case in cases} == {
        "before_dispatch",
        "after_commit_before_response",
        "after_response_before_completion",
        "during_completion_persistence",
        "after_completion_commit",
    }
    assert {
        case.lookup_mode
        for case in cases
        if case.crash_point
        in {
            "after_commit_before_response",
            "after_response_before_completion",
        }
    } == {"strong", "eventual", "absent"}


def test_fault_matrix_never_treats_inconclusive_lookup_as_safe_retry() -> None:
    cases = build_fault_matrix_cases()

    inconclusive = [case for case in cases if case.lookup_mode in {"eventual", "absent"}]
    assert inconclusive
    assert all(case.expected_local_state == "NEEDS_HUMAN" for case in inconclusive)
    assert all(case.expected_effect_instances == 1 for case in inconclusive)


def test_pre_dispatch_crash_expects_no_provider_side_effect() -> None:
    case = next(
        case for case in build_fault_matrix_cases() if case.crash_point == "before_dispatch"
    )

    assert case.expected_provider_requests == 0
    assert case.expected_effect_instances == 0
    assert case.expected_local_state == "NEEDS_HUMAN"


def test_after_completion_commit_does_not_require_provider_lookup() -> None:
    case = next(
        case for case in build_fault_matrix_cases() if case.crash_point == "after_completion_commit"
    )

    assert case.expected_local_state == "COMMITTED"
    assert case.expected_provider_requests == 1
    assert case.expected_effect_instances == 1
