import json

import pytest

from normadb import (
    Client,
    ImportFailed,
    RequestFailed,
    RetryPolicy,
    RuleViolation,
    decode_vector,
    encode_vector,
    entity,
    id_of,
    passage,
    relation,
    relation_id,
)

BUSY = {"status": 503, "code": "not_ready"}


def test_ids():
    assert relation_id("works_at", "Person/ann", "Company/acme") == (
        "~works_at/Person%2Fann/Company%2Facme")
    assert relation_id("r", "A/ü~!'()*", "B/x", "q/1").endswith(
        "A%2F%C3%BC%7E%21%27%28%29%2A/B%2Fx/q%2F1")
    assert id_of(entity("A", "a/b")) == "A/a/b"
    assert id_of(entity("A")) is None
    with pytest.raises(ValueError):
        entity("not a type")


def test_vectors():
    assert encode_vector([1.0, -2.0]) == "AACAPwAAAMA="
    assert decode_vector("AACAPwAAAMA=") == [1.0, -2.0]
    for bad in ([], [float("nan")], [1e300]):
        with pytest.raises(ValueError):
            encode_vector(bad)


@pytest.mark.parametrize("fault", [
    "reset", "lose_reply", BUSY, {"status": 502, "raw": "<html>"},
    {"status": 429, "code": "slow_down", "headers": {"Retry-After": "0"}},
])
def test_write_is_applied_once(ns, engine, fault):
    engine.faults = [fault, fault]
    answer = ns.put([entity("Company")])  # no key: the engine derives it from the request ID
    assert engine.applied == 1
    assert len(engine.branches["main"]["records"]) == 1
    assert answer["seq"] == ns.last_seq == 1
    bodies = [entry[2] for entry in engine.log]
    assert len(bodies) == 3 and len(set(bodies)) == 1


def test_lost_reply_is_reported_and_can_be_repeated(ns, engine):
    engine.faults = ["lose_reply"] + ["reset"] * 4
    ops = [{"op": "put", "record": entity("Company")}]
    with pytest.raises(RequestFailed) as e:
        ns.write(ops)
    assert e.value.outcome_unknown and e.value.code == "connection" and e.value.attempts == 5
    answer = ns.write(ops, request_id=e.value.request_id)
    assert answer["replayed"] and engine.applied == 1


def test_no_retry_when_it_cannot_help(ns, engine):
    engine.faults = [{"status": 409, "code": "base_too_old", "retry": "changed"}]
    with pytest.raises(RequestFailed) as e:
        ns.put([entity("Company")])
    assert e.value.code == "base_too_old" and not e.value.outcome_unknown
    assert len(engine.log) == 1

    # The same answer after a lost reply says nothing about the first attempt.
    engine.faults = ["reset", {"status": 409, "code": "base_too_old", "retry": "changed"}]
    with pytest.raises(RequestFailed) as e:
        ns.put([entity("Company")])
    assert e.value.outcome_unknown


def test_retry_after_longer_than_the_budget_gives_up_at_once(ns, engine):
    engine.faults = [{**BUSY, "headers": {"Retry-After": "60"}}]
    with pytest.raises(RequestFailed):
        ns.put([entity("Company")])
    assert len(engine.log) == 1


def test_rule_violation(ns):
    with pytest.raises(RuleViolation) as e:
        ns.put([relation("works_at", "Person/x", "Company/y")])
    assert e.value.violations[0]["rule"] == "endpoint_missing"
    assert e.value.trace == "t-1"


def test_base_and_fast_mode(ns, engine):
    ns.put([entity("Company", "a")])
    fast = ns.put([entity("Company", "b")], mode="fast")
    assert fast["seq"] is None and ns.last_seq == 1
    ns.put([entity("Company", "c")])
    assert [json.loads(x[2]).get("base") for x in engine.log] == [None, 1, 1]


def test_callers(db, engine):
    engine.need_groups = True
    with pytest.raises(RequestFailed, match="groups_required"):
        db.me()
    me = db.as_caller(user="Ann Lï", groups=["a,b", "ü"]).me()
    assert (me["user"], me["groups"]) == ("Ann Lï", ["a,b", "ü"])
    assert db.as_caller(groups=[]).me()["groups"] == []
    with pytest.raises(TypeError):
        db.as_caller(groups="admins")
    assert db._caller is None


def test_long_group_lists_register_again_after_a_restart(db, engine):
    many = db.as_caller(groups=[f"group-{i:04d}" for i in range(1000)])
    assert many.me()["groups_count"] == 1000
    assert many.me()["groups_count"] == 1000
    assert sum(x[1] == "/v1/callers" for x in engine.log) == 1
    engine.callers.clear()  # the node restarted
    assert many.me()["groups_count"] == 1000
    assert sum(x[1] == "/v1/callers" for x in engine.log) == 2


def test_reads(ns):
    ns.put([entity("Company", str(i)) for i in range(2500)])
    ids = [f"Company/{i}" for i in range(2500)] + ["Company/none"]
    got = ns.get(ids)
    assert [r and r["id"] for r in got] == [*ids[:-1], None]
    assert sum(1 for _ in ns.records(limit=1000)) == 2500


def test_import_splits_and_resumes(ns, engine):
    rows = [entity("Company", str(i)) for i in range(25)]
    engine.faults = ["lose_reply", None, None, {"status": 400, "code": "bad_request",
                                                "retry": "no"}]
    with pytest.raises(ImportFailed) as e:
        ns.import_records(rows, max_lines=10)
    assert e.value.part == 2 and len(engine.branches["main"]["records"]) == 20
    report = ns.import_records(
        rows, max_lines=10, import_id=e.value.import_id, resume_from=e.value.part)
    assert (report.parts, report.lines) == (1, 5)
    assert len(engine.branches["main"]["records"]) == 25 and engine.applied == 3


def test_import_stays_under_the_size_limit(ns, engine):
    rows = [passage("Passage", str(i), text="x" * 1_000_000) for i in range(20)]
    assert ns.import_records(rows).parts == 3
    assert len(engine.branches["main"]["records"]) == 20


def test_import_reports_line_numbers_of_the_whole_input(ns):
    rows = [entity("Company", str(i)) for i in range(5)]
    rows.insert(3, relation("works_at", "Person/no", "Company/0"))
    report = ns.import_records(rows, max_lines=2, on_error="skip")
    assert [r["line"] for r in report.rejected] == [4]


def test_failing_input_says_where_to_resume(ns):
    def rows():
        yield from (entity("Company", str(i)) for i in range(3))
        raise OSError("disk")

    with pytest.raises(ImportFailed) as e:
        ns.import_records(rows(), max_lines=2)
    assert e.value.part == 1


def test_export(ns, engine):
    rows = [passage("Passage", str(i), text="a\u2028b\u0085c") for i in range(450)]
    ns.put(rows)
    engine.faults = [None, "reset", None, None]
    with ns.export() as records:
        assert [r["key"] for r in records] == [str(i) for i in range(450)]
    assert engine.exports == {}


def test_branch_names_are_escaped(ns, engine):
    with pytest.raises(RequestFailed, match="branch_not_found"):
        ns.branch("a/../b?c")
    assert engine.log[-1][1].endswith("/branches/a%2F..%2Fb%3Fc")
    with pytest.raises(ValueError):
        ns.branch("..")


def test_delete_branch_after_lost_reply(ns, engine):
    ns.create_branch("b")
    engine.faults = ["lose_reply"]
    ns.delete_branch("b")
    assert "b" not in engine.branches


def test_nothing_listens():
    db = Client("http://127.0.0.1:1", retry=RetryPolicy(attempts=2, first_wait=0.001))
    with pytest.raises(RequestFailed) as e:
        db.me()
    assert e.value.code == "connection" and not e.value.outcome_unknown


@pytest.mark.parametrize("url", ["ftp://x", "norma.example", "https://u:p@x", "https://x?a=1"])
def test_bad_address(url):
    with pytest.raises(ValueError):
        Client(url)
