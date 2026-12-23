import csv
import datetime as dt
import decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from normadb import ConversionError, encode_vector, entity, passage, relation
from normadb.files import (
    read_csv,
    read_file,
    read_parquet,
    write_csv,
    write_jsonl,
    write_parquet,
)


def prop(name, type, list=False):
    return {"name": name, "type": type, "list": list}


ONTOLOGY = {"compiled": {
    "entities": [
        {"name": "Thing", "parents": [], "properties": [prop("name", "string")]},
        {"name": "Person", "parents": ["Thing"], "properties": [
            prop("age", "int"), prop("height", "float"), prop("active", "bool"),
            prop("born", "date"), prop("seen", "datetime"), prop("tags", "string", True)]},
    ],
    "passages": [{"name": "Passage", "parents": [], "properties": []}],
    "relations": [{"name": "works_at", "parents": [], "properties": [prop("since", "int")]}],
}}

RECORDS = [
    entity("Person", "ann", aliases=["Ann", "A, \"B\"\nLi"], confidence=1, acl="hr",
           source={"uri": "http://x/1", "note": "a,b"},
           properties={"name": "Ann Li", "age": 41, "height": 1.7, "active": True,
                       "born": "1985-02-03", "tags": ["x", "y"]},
           vectors={"text": {"values": encode_vector([0.5, -1.25]), "model": "m", "version": "1"}}),
    entity("Person", "bo", properties={"name": "007", "height": 2, "active": False, "tags": []}),
    passage("Passage", "p#1", text="Ünï\u2028code", document="Doc/1", position=3,
            mentions=["Person/ann"]),
    relation("works_at", "Person/ann", "Company/acme", properties={"since": 2020},
             valid_from="2020-01-01T00:00:00Z",
             sparse={"s": {"indices": [1, 5], "weights": [0.5, 1.5]}}),
]


def write(tmp_path, text, name="in.csv"):
    path = tmp_path / name
    path.write_text(text, encoding="utf-8")
    return path


def test_round_trips(tmp_path):
    for name in ("r.parquet", "r.csv", "r.jsonl"):
        path = tmp_path / name
        writer = {"r.parquet": write_parquet, "r.csv": write_csv, "r.jsonl": write_jsonl}[name]
        assert writer(iter(RECORDS), path) == 4
        options = {"ontology": ONTOLOGY} if name == "r.csv" else {}
        assert list(read_file(path, **options)) == RECORDS, name
    assert len(list(tmp_path.iterdir())) == 3  # no temporary files left


def test_parquet_is_readable_by_other_tools(tmp_path):
    write_parquet(RECORDS, tmp_path / "r.parquet")
    table = pq.read_table(tmp_path / "r.parquet")
    assert table["vectors.text"][0]["values"].as_py() == [0.5, -1.25]
    assert table.schema.field("properties.height").type == pa.float64()
    assert table.schema.field("properties.tags").type == pa.list_(pa.string())


def test_property_with_several_types_survives_parquet(tmp_path):
    records = [entity("A", "1", properties={"v": "7"}), entity("B", "2", properties={"v": 7})]
    write_parquet(records, tmp_path / "r.parquet")
    assert list(read_parquet(tmp_path / "r.parquet")) == records


def test_own_columns(tmp_path):
    path = write(tmp_path, "\ufeffID,Full name,Age,Junk\nann,Ann Li,041,x\nbo,,,\n")
    got = list(read_csv(path, kind="entity", type="Person", ontology=ONTOLOGY,
                        columns={"ID": "key", "Full name": "properties.name",
                                 "Age": "properties.age", "Junk": None}))
    assert got == [
        {"kind": "entity", "type": "Person", "key": "ann",
         "properties": {"name": "Ann Li", "age": 41}},
        {"kind": "entity", "type": "Person", "key": "bo"},
    ]


def test_relations_from_plain_keys(tmp_path):
    path = write(tmp_path, "from,to\nann,acme\n")
    (r,) = read_csv(path, kind="relation", type="works_at", from_type="Person", to_type="Company")
    assert (r["from"], r["to"]) == ("Person/ann", "Company/acme")


def test_strings_stay_strings_without_ontology(tmp_path):
    path = write(tmp_path, "key,zip\na,01234\n")
    (r,) = read_csv(path, kind="entity", type="A", extra="properties")
    assert r["properties"] == {"zip": "01234"}


@pytest.mark.parametrize("text,options,message", [
    ("key,zip\na,1\n", {}, "'zip' is not a field"),
    ("key\na,1\n", {}, "line 2: 2 cells"),
    ("key,properties.age\na,4x\n", {"ontology": ONTOLOGY}, "line 2, property age"),
    ("key,properties.agee\na,4\n", {"ontology": ONTOLOGY}, "no such property"),
    ("key\na\n", {"columns": {"nope": "key"}}, "no such column: nope"),
    ("key,k2\na,b\n", {"columns": {"k2": "key"}}, "several columns fill key"),
    ('key\n"a\n', {}, "line 2"),
    ("key,confidence\na,nan\n", {}, "not a finite number"),
])
def test_bad_input_names_the_place(tmp_path, text, options, message):
    with pytest.raises(ConversionError, match=message):
        list(read_csv(write(tmp_path, text), kind="entity", type="Person", **options))


def test_large_cell(tmp_path):
    path = tmp_path / "big.csv"
    with open(path, "w", newline="") as f:
        csv.writer(f).writerows([["key", "text"], ["a", "x" * 1_000_000]])
    (r,) = read_csv(path, kind="passage", type="Passage")
    assert len(r["text"]) == 1_000_000


def test_parquet_types(tmp_path):
    zone = dt.timezone(dt.timedelta(hours=2))
    pq.write_table(pa.table({
        "key": pa.array([1, 2]),
        "properties.at": pa.array([dt.datetime(2026, 1, 1, 12, tzinfo=zone), None]),
        "properties.ns": pa.array([1_700_000_000_123_456_789, None], pa.timestamp("ns")),
        "properties.day": pa.array([dt.date(2026, 1, 2), None]),
        "properties.cost": pa.array([decimal.Decimal("10.10"), None]),
        "properties.big": pa.array([2**60, None]),
        "properties.gap": pa.array([float("nan"), 1.5]),
    }), tmp_path / "t.parquet")
    a, b = read_parquet(tmp_path / "t.parquet", kind="entity", type="A")
    assert a == {"kind": "entity", "type": "A", "key": "1", "properties": {
        "at": "2026-01-01T10:00:00Z", "ns": "2023-11-14T22:13:20.123456Z",
        "day": "2026-01-02", "cost": "10.10", "big": str(2**60)}}
    assert b["properties"] == {"gap": 1.5}


def test_failed_write_keeps_the_old_file(tmp_path):
    path = tmp_path / "r.csv"
    path.write_text("old")

    def broken():
        yield RECORDS[0]
        raise RuntimeError

    with pytest.raises(RuntimeError):
        write_csv(broken(), path)
    assert path.read_text() == "old"
    assert list(tmp_path.iterdir()) == [path]
