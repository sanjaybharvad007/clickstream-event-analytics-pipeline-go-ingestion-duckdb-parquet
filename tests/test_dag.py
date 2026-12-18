import pytest

from eventpipe.dag import CycleError, Dag


def test_dependencies_run_first_and_order_is_stable():
    dag = Dag()
    for name, deps in (("d", ["b", "c"]), ("b", ["a"]), ("c", ["a"]), ("a", [])):
        dag.task(name, lambda: None, deps=deps)
    assert dag.order() == ["a", "b", "c", "d"]


def test_cycles_and_unknown_dependencies_are_errors():
    dag = Dag().task("a", lambda: None, deps=["b"]).task("b", lambda: None, deps=["a"])
    with pytest.raises(CycleError):
        dag.order()
    with pytest.raises(ValueError, match="unknown task"):
        Dag().task("a", lambda: None, deps=["missing"]).order()
    with pytest.raises(ValueError, match="twice"):
        Dag().task("a", lambda: None).task("a", lambda: None)


def test_results_and_status_are_reported():
    report = Dag().task("a", lambda: 41 + 1).run()
    assert report["ok"] and report["tasks"]["a"]["status"] == "success" and report["tasks"]["a"]["result"] == 42 and report["tasks"]["a"]["attempts"] == 1


def test_a_flaky_task_is_retried_with_backoff():
    calls, sleeps = [], []

    def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise IOError("disk busy")
        return "done"
    report = Dag(sleep=sleeps.append).task("a", flaky, retries=3, backoff=0.5).run()
    assert report["ok"] and report["tasks"]["a"]["attempts"] == 3 and sleeps == [0.5, 1.0]


def test_failure_stops_downstream_but_not_other_branches():
    ran = []
    dag = Dag(sleep=lambda s: None)
    dag.task("a", lambda: ran.append("a"))
    dag.task("bad", lambda: 1 / 0, deps=["a"], retries=1)
    dag.task("after_bad", lambda: ran.append("after_bad"), deps=["bad"])
    dag.task("far_after_bad", lambda: ran.append("far"), deps=["after_bad"])
    dag.task("other", lambda: ran.append("other"), deps=["a"])
    report = dag.run()
    assert ran == ["a", "other"] and not report["ok"]
    assert report["tasks"]["bad"]["status"] == "failed" and "ZeroDivisionError" in report["tasks"]["bad"]["error"] and report["tasks"]["bad"]["attempts"] == 2
    assert report["tasks"]["after_bad"]["status"] == report["tasks"]["far_after_bad"]["status"] == "upstream_failed"


def test_unchanged_inputs_are_skipped_and_changes_propagate(tmp_path):
    version, ran = [1], []
