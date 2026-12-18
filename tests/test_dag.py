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
