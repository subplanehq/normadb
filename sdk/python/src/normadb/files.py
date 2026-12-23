"""Convert CSV and Parquet to records, and back. JSON Lines too.

The engine reads only JSON Lines, so these run on the client.

**Columns.** A column is named after the field it fills: ``id``, ``kind``,
``type``, ``key``, ``text``, ``from``, ``to``, ``confidence``, ``acl`` and so on.
``source.uri`` is a field of the source, ``properties.name`` a property, and
``vectors.text`` the vector in the space ``text``. Rename your own columns with
``columns``::

    read_csv("people.csv", kind="entity", type="Person",
             columns={"ID": "key", "Full name": "properties.name"})
"""

from __future__ import annotations

import csv
import datetime as dt
import decimal
import json
import math
import os
import tempfile
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import IO, Any, Literal

from .errors import ConversionError
from .records import Record, decode_vector, encode_vector

Path_ = str | os.PathLike[str]
Extra = Literal["error", "ignore", "properties"]

_TEXT = {
    "id", "kind", "type", "key", "text", "from", "to", "qualifier", "document", "acl",
    "valid_from", "valid_to",
}
_NUMBERS = {"confidence", "position"}
_LISTS = {"aliases", "mentions"}
_SOURCE = {"uri", "document", "passage", "note"}
_SPACES = {"vectors", "sparse", "tokens"}
_ORDER = [
    "id", "kind", "type", "key", "from", "to", "qualifier", "text", "document", "position",
    "aliases", "mentions", "confidence", "valid_from", "valid_to", "acl",
]
_SAFE = 2**53 - 1
_JSON_MARK = {b"normadb": b"json"}


# -- reading ----------------------------------------------------------------


def read_jsonl(path: Path_) -> Iterator[Record]:
    """Records of a JSON Lines file."""
    with open(path, "rb") as f:
        for number, line in enumerate(f, 1):
            if line.strip():
                try:
                    yield json.loads(line)
                except ValueError as e:
                    raise ConversionError(f"line {number}: {e}") from e


def read_csv(
    path: Path_,
    *,
    kind: str | None = None,
    type: str | None = None,
    columns: Mapping[str, str | None] | None = None,
    extra: Extra = "error",
    ontology: Mapping[str, Any] | None = None,
    from_type: str | None = None,
    to_type: str | None = None,
    delimiter: str = ",",
    encoding: str = "utf-8-sig",
) -> Iterator[Record]:
    """Records of a CSV file with a header row, one at a time.

    ``kind`` and ``type`` apply to rows that don't have their own. ``columns``
    maps your column names to fields, and ``None`` drops a column. ``extra`` says
    what happens to columns with unknown names. ``from_type`` and ``to_type`` turn
    plain keys into IDs, so ``ann`` becomes ``Person/ann``.

    CSV has no types. Pass ``ontology`` (from ``ns.ontology()``) to turn text into
    the property types it declares. Without it, every property stays a string.
    An empty cell means "not set". List cells hold a JSON array.
    """
    build = _Builder(kind, type, columns, extra, ontology, from_type, to_type, text_cells=True)
    # The default limit of 128 KiB for a cell is smaller than a passage may be.
    csv.field_size_limit(max(csv.field_size_limit(), 16 * 1024 * 1024))
    with open(path, newline="", encoding=encoding) as f:
        rows = csv.reader(f, delimiter=delimiter, strict=True)
        try:
            header = next(rows, None)
            if header is None:
                return
            build.header(header)
            for row in rows:
                if not row:
                    continue
                where = f"line {rows.line_num}"
                if len(row) != len(header):
                    raise ConversionError(
                        f"{where}: {len(row)} cells, but the header has {len(header)}"
                    )
                yield build.record([c if c != "" else None for c in row], where)
        except csv.Error as e:
            raise ConversionError(f"line {rows.line_num}: {e}") from e


def read_parquet(
    path: Path_,
    *,
    kind: str | None = None,
    type: str | None = None,
    columns: Mapping[str, str | None] | None = None,
    extra: Extra = "error",
    ontology: Mapping[str, Any] | None = None,
    from_type: str | None = None,
    to_type: str | None = None,
    batch_size: int = 1024,
) -> Iterator[Record]:
    """Records of a Parquet file. Needs ``pip install "normadb[parquet]"``.

    The arguments are those of :func:`read_csv`. Parquet has types, so the
    ontology is optional. Times without a zone are taken as UTC.
    """
    pq = _pyarrow("pyarrow.parquet")
    build = _Builder(kind, type, columns, extra, ontology, from_type, to_type, text_cells=False)
    with pq.ParquetFile(path) as file:
        schema = file.schema_arrow
        build.header(schema.names)
        as_json = [(f.metadata or {}).get(b"normadb") == b"json" for f in schema]
        row = 0
        for batch in file.iter_batches(batch_size=batch_size):
            cells = [_column_values(c) for c in batch.columns]
            for values in zip(*cells, strict=True):
                row += 1
                where = f"row {row}"
                yield build.record(
                    [
                        _json_cell(v, where) if j and v is not None else v
                        for v, j in zip(values, as_json, strict=True)
                    ],
                    where,
                )


def _column_values(column: Any) -> list[Any]:
    pa = _pyarrow("pyarrow")
    t = column.type
    if pa.types.is_timestamp(t) and t.unit == "ns":
        # Python has no nanoseconds. The API keeps microseconds, so round down.
        column = column.cast(pa.timestamp("us", t.tz), safe=False)
    return list(column.to_pylist())


class _Builder:
    """Turns rows into records. One for each file."""

    def __init__(
        self,
        kind: str | None,
        type: str | None,
        columns: Mapping[str, str | None] | None,
        extra: Extra,
        ontology: Mapping[str, Any] | None,
        from_type: str | None,
        to_type: str | None,
        text_cells: bool,
    ) -> None:
        if extra not in ("error", "ignore", "properties"):
            raise ValueError(f"extra is error, ignore or properties, not {extra!r}")
        self.kind = kind
        self.type = type
        self.columns = dict(columns or {})
        self.extra = extra
        self.types = property_types(ontology) if ontology is not None else None
        self.from_type = from_type
        self.to_type = to_type
        self.text_cells = text_cells
        self.targets: list[str | None] = []

    def header(self, names: Sequence[str]) -> None:
        missing = set(self.columns) - set(names)
        if missing:
            raise ConversionError(f"no such column: {', '.join(sorted(missing))}")
        for name in names:
            target = self.columns.get(name, name)
            if target is not None and not _is_field(target):
                if name in self.columns:
                    raise ConversionError(f"column {name!r}: {target!r} is not a field")
                if self.extra == "error":
                    raise ConversionError(
                        f"column {name!r} is not a field. Map it with `columns`, "
                        'or set extra="properties" or extra="ignore"'
                    )
                target = f"properties.{name}" if self.extra == "properties" else None
            self.targets.append(target)
        used = [t for t in self.targets if t is not None]
        twice = {t for t in used if used.count(t) > 1}
        if twice:
            raise ConversionError(f"several columns fill {', '.join(sorted(twice))}")

    def record(self, cells: Sequence[Any], where: str) -> Record:
        record: Record = {}
        properties: dict[str, Any] = {}
        for target, cell in zip(self.targets, cells, strict=True):
            if target is None or cell is None or _is_nan(cell):
                continue
            head, _, tail = target.partition(".")
            try:
                if head == "properties":
                    properties[tail] = cell  # its type depends on the record's type
                elif head == "source":
                    record.setdefault("source", {})[tail] = _text(cell)
                elif head in _SPACES:
                    record.setdefault(head, {})[tail] = self._space(head, cell)
                elif head in _LISTS:
                    record[head] = self._list(cell)
                elif head in _NUMBERS:
                    number = _number(cell)
                    record[head] = number
                elif head in ("valid_from", "valid_to"):
                    record[head] = _time(cell)
                else:
                    record[head] = _text(cell)
            except (ValueError, TypeError, OverflowError) as e:
                raise ConversionError(f"{where}, field {target}: {e}") from e

        id_ = record.get("id")
        if isinstance(id_, str) and "type" not in record and self.type is None:
            record["type"] = id_.removeprefix("~").partition("/")[0]
        record.setdefault("kind", self.kind)
        record.setdefault("type", self.type)
        for name in ("kind", "type"):
            if record[name] is None:
                raise ConversionError(f"{where}: no {name}")
        if record["kind"] == "relation":
            for end, prefix in (("from", self.from_type), ("to", self.to_type)):
                if end not in record:
                    raise ConversionError(f"{where}: a relation needs {end!r}")
                if prefix:
                    record[end] = f"{prefix}/{record[end]}"
        if properties:
            record["properties"] = {
                name: self._property(record["type"], name, value, where)
                for name, value in properties.items()
            }
        return record

    def _space(self, head: str, cell: Any) -> Any:
        if isinstance(cell, str):
            text = cell.strip()
            cell = json.loads(text) if text[:1] in ("[", "{") else text
        if head == "vectors":
            if isinstance(cell, str):
                return {"values": cell}
            if isinstance(cell, list):
                return {"values": encode_vector(cell)}
        if not isinstance(cell, dict):
            raise ValueError("expected a JSON object")
        # Parquet gives every field of a struct, also those that aren't set.
        found = {k: v for k, v in cell.items() if v is not None}
        if head == "vectors" and isinstance(found.get("values"), list):
            found["values"] = encode_vector(found["values"])
        return found

    def _list(self, cell: Any) -> list[Any]:
        if isinstance(cell, str) and self.text_cells and cell.lstrip().startswith("["):
            cell = json.loads(cell)
        if isinstance(cell, (list, tuple)):
            return [_text(c) for c in cell]
        return [_text(cell)]

    def _property(self, type: str, name: str, cell: Any, where: str) -> Any:
        try:
            if self.types is None:
                return _plain(cell)
            declared = self.types.get(type)
            if declared is None:
                raise ValueError(f"the ontology has no type {type!r}")
            if name not in declared:
                raise ValueError(f"{type} has no such property")
            kind, is_list = declared[name]
            if not is_list:
                return convert_value(cell, kind)
            if isinstance(cell, str) and cell.lstrip().startswith("["):
                cell = json.loads(cell)
            items = cell if isinstance(cell, (list, tuple)) else [cell]
            return [convert_value(i, kind) for i in items]
        except (ValueError, TypeError, OverflowError) as e:
            raise ConversionError(f"{where}, property {name}: {e}") from e


def property_types(ontology: Mapping[str, Any]) -> dict[str, dict[str, tuple[str, bool]]]:
    """``{type: {property: (type, is a list)}}``, with inherited properties."""
    compiled = ontology.get("compiled", ontology)
    declared = {
        t["name"]: t
        for part in ("entities", "passages", "relations")
        for t in compiled.get(part, ())
    }

    def collect(name: str, seen: frozenset[str]) -> dict[str, tuple[str, bool]]:
        if name in seen or name not in declared:
            return {}
        found: dict[str, tuple[str, bool]] = {}
        for parent in declared[name].get("parents", ()):
            found.update(collect(parent, seen | {name}))
        for p in declared[name].get("properties", ()):
            found[p["name"]] = (p["type"], bool(p.get("list")))
        return found

    return {name: collect(name, frozenset()) for name in declared}


def convert_value(value: Any, kind: str) -> Any:
    """``value`` as the ontology type ``kind``, or ValueError. Never loses digits silently."""
    if kind in ("string", "text"):
        if isinstance(value, str):
            return value
        if isinstance(value, bool):
            return "true" if value else "false"
        if isinstance(value, (int, decimal.Decimal)):
            return str(value)
        return _text(value)
    if kind == "int":
        if isinstance(value, bool):
            raise ValueError("expected a whole number, not true or false")
        whole = int(value) if isinstance(value, (int, float, decimal.Decimal)) else int(str(value))
        if not isinstance(value, str) and whole != value:
            raise ValueError(f"not a whole number: {value}")
        return whole if abs(whole) <= _SAFE else str(whole)
    if kind == "float":
        if isinstance(value, bool):
            raise ValueError("expected a number, not true or false")
        number = float(value)
        if not math.isfinite(number):
            raise ValueError(f"not a finite number: {value}")
        return number
    if kind == "bool":
        if isinstance(value, bool):
            return value
        known = {"true": True, "1": True, "yes": True, "false": False, "0": False, "no": False}
        if str(value).strip().lower() in known:
            return known[str(value).strip().lower()]
        raise ValueError(f"not true or false: {value!r}")
    if kind == "date":
        if isinstance(value, dt.datetime):
            if (value.hour, value.minute, value.second, value.microsecond) != (0, 0, 0, 0):
                raise ValueError(f"expected a date without a time: {value}")
            return value.date().isoformat()
        if isinstance(value, dt.date):
            return value.isoformat()
        return dt.date.fromisoformat(str(value).strip()).isoformat()
    if kind == "datetime":
        return _time(value)
    return _plain(value)  # a newer ontology type that this version doesn't know


def _plain(value: Any) -> Any:
    """A Python value from Parquet or CSV as an API value."""
    if isinstance(value, (str, bool)):
        return value
    if isinstance(value, int):
        return value if abs(value) <= _SAFE else str(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"not a finite number: {value}")
        return value
    if isinstance(value, decimal.Decimal):
        return str(value)  # a float could change the amount
    if isinstance(value, dt.datetime):
        return _time(value)
    if isinstance(value, dt.date):
        return value.isoformat()
    if isinstance(value, (list, tuple)):
        if any(v is None for v in value):
            raise ValueError("a list must not contain empty values")
        return [_plain(v) for v in value]
    raise ValueError(f"a {type(value).__name__} can't be a property")


def _text(value: Any) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, bool):
        raise ValueError("expected text, not true or false")
    if isinstance(value, int):
        return str(value)
    if isinstance(value, (dt.datetime, dt.date)):
        return str(_plain(value))
    raise ValueError(f"expected text, not a {type(value).__name__}")


def _number(value: Any) -> int | float:
    if isinstance(value, bool):
        raise ValueError("expected a number, not true or false")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"not a finite number: {value}")
    return int(number) if number.is_integer() else number


def _time(value: Any) -> str:
    """RFC 3339 in UTC, ending in Z. A time without a zone is taken as UTC."""
    if isinstance(value, str):
        value = dt.datetime.fromisoformat(value.strip())
    elif isinstance(value, dt.date) and not isinstance(value, dt.datetime):
        value = dt.datetime(value.year, value.month, value.day)
    if not isinstance(value, dt.datetime):
        raise ValueError(f"not a time: {value!r}")
    value = value.replace(tzinfo=dt.UTC) if value.tzinfo is None else value.astimezone(dt.UTC)
    return str(value.isoformat()).replace("+00:00", "Z")


def _is_field(name: str) -> bool:
    head, dot, tail = name.partition(".")
    if not dot:
        return head in _TEXT or head in _NUMBERS or head in _LISTS
    if head == "source":
        return tail in _SOURCE
    return bool(tail) and (head == "properties" or head in _SPACES)


def _is_nan(cell: Any) -> bool:
    return isinstance(cell, float) and math.isnan(cell)


def _json_cell(cell: Any, where: str) -> Any:
    try:
        return json.loads(cell)
    except (TypeError, ValueError) as e:
        raise ConversionError(f"{where}: damaged JSON cell: {e}") from e


# -- writing ----------------------------------------------------------------


def write_jsonl(records: Iterable[Mapping[str, Any]], path: Path_) -> int:
    """Write JSON Lines, and return the number of records."""
    n = 0
    with _replace(path) as temporary, open(temporary, "w", encoding="utf-8", newline="\n") as f:
        for record in records:
            f.write(json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n")
            n += 1
    return n


def write_csv(records: Iterable[Mapping[str, Any]], path: Path_) -> int:
    """Write CSV, and return the number of records.

    CSV can't tell an empty text from a missing one, and has no types. Read the
    file with ``ontology`` to get the types back, or use Parquet.
    """
    with (
        _spooled(records) as (spool, columns, n), _replace(path) as temporary,
        open(temporary, "w", encoding="utf-8", newline="") as f,
    ):
        out = csv.writer(f)
        out.writerow(columns)
        for flat in _reread(spool):
            out.writerow([_csv_cell(flat.get(c)) for c in columns])
    return n


def write_parquet(
    records: Iterable[Mapping[str, Any]], path: Path_, *, batch_size: int = 10_000
) -> int:
    """Write Parquet, and return the number of records. Reading it back gives the same records.

    Vectors become float32 lists that other tools can read. A property that has
    several types across records becomes a JSON column.
    """
    pa = _pyarrow("pyarrow")
    pq = _pyarrow("pyarrow.parquet")
    with _spooled(records) as (spool, columns, n):
        fields = []
        for name, kinds in columns.items():
            arrow = _arrow_type(pa, name, kinds)
            fields.append(
                pa.field(name, pa.string(), metadata=_JSON_MARK) if arrow is None
                else pa.field(name, arrow)
            )
        schema = pa.schema(fields)
        encoded = [(f.name, bool(f.metadata)) for f in schema]

        def flush(rows: list[dict[str, Any]]) -> None:
            arrays = []
            for (name, as_json), f in zip(encoded, schema, strict=True):
                values = [r.get(name) for r in rows]
                if name.startswith("vectors."):
                    values = [
                        None if v is None else {**v, "values": decode_vector(v["values"])}
                        for v in values
                    ]
                if as_json:
                    values = [None if v is None else json.dumps(v) for v in values]
                arrays.append(pa.array(values, type=f.type))
            writer.write_table(pa.Table.from_arrays(arrays, schema=schema))

        with _replace(path) as temporary, pq.ParquetWriter(temporary, schema) as writer:
            rows: list[dict[str, Any]] = []
            for flat in _reread(spool):
                rows.append(flat)
                if len(rows) == batch_size:
                    flush(rows)
                    rows = []
            if rows:
                flush(rows)
    return n


def _flatten(record: Mapping[str, Any]) -> dict[str, Any]:
    flat: dict[str, Any] = {}
    for name, value in record.items():
        if value is None:
            continue
        if name == "properties" or name == "source" or name in _SPACES:
            for inner, v in value.items():
                if v is not None:
                    flat[f"{name}.{inner}"] = v
        elif _is_field(name):
            flat[name] = value
        else:
            raise ConversionError(f"field {name!r} has no column form. Write JSON Lines instead")
    return flat


def _kind_of(value: Any) -> str:
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "int"
    if isinstance(value, float):
        return "float"
    if isinstance(value, str):
        return "str"
    if isinstance(value, list):
        inner = {_kind_of(v) for v in value}
        if not inner:
            return "[]"
        if inner == {"int", "float"}:
            return "[float]"
        return f"[{inner.pop()}]" if len(inner) == 1 else "json"
    return "json"


@contextmanager
def _spooled(
    records: Iterable[Mapping[str, Any]],
) -> Iterator[tuple[IO[str], dict[str, set[str]], int]]:
    """Both formats need every column before the first row, so go through a temporary file."""
    found: dict[str, set[str]] = {}
    n = 0
    with tempfile.TemporaryFile("w+", encoding="utf-8", newline="\n") as spool:
        for record in records:
            flat = _flatten(record)
            for name, value in flat.items():
                found.setdefault(name, set()).add(_kind_of(value))
            spool.write(json.dumps(flat) + "\n")
            n += 1
        order = {name: i for i, name in enumerate(_ORDER)}
        names = sorted(found, key=lambda c: (order.get(c, len(order)), c))
        yield spool, {name: found[name] for name in names}, n


def _reread(spool: IO[str]) -> Iterator[dict[str, Any]]:
    spool.seek(0)
    for line in spool:
        yield json.loads(line)


def _csv_cell(value: Any) -> Any:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (list, dict)):
        return json.dumps(value, ensure_ascii=False)
    return value


def _arrow_type(pa: Any, name: str, kinds: set[str]) -> Any:
    """The Arrow type for a column, or None for a JSON column."""
    simple = {"bool": pa.bool_(), "int": pa.int64(), "float": pa.float64(), "str": pa.string()}
    if name == "confidence":
        return pa.float64()
    if name.startswith("vectors."):
        return pa.struct(
            {"values": pa.list_(pa.float32()), "model": pa.string(), "version": pa.string()}
        )
    if "float" in kinds:
        kinds = kinds - {"int"}  # JSON writes 2.0 as 2, so a column of floats has both
    if "[float]" in kinds:
        kinds = kinds - {"[int]"}
    if len(kinds) > 1:
        kinds = kinds - {"[]"}
    if len(kinds) != 1:
        return None
    (kind,) = kinds
    if kind.startswith("[") and kind[1:-1] in simple:
        return pa.list_(simple[kind[1:-1]])
    return simple.get(kind)


@contextmanager
def _replace(path: Path_) -> Iterator[str]:
    """A temporary file that takes the final name only if everything worked."""
    target = Path(path)
    handle, temporary = tempfile.mkstemp(dir=target.parent, prefix=f".{target.name}.")
    os.close(handle)
    try:
        yield temporary
        umask = os.umask(0)
        os.umask(umask)
        os.chmod(temporary, 0o666 & ~umask)
        os.replace(temporary, target)
    except BaseException:
        os.unlink(temporary)
        raise


def _pyarrow(module: str) -> Any:
    import importlib

    try:
        return importlib.import_module(module)
    except ImportError as e:
        raise ConversionError('Parquet needs pyarrow: pip install "normadb[parquet]"') from e


Converter = Callable[..., Iterator[Record]]


def read_file(path: Path_, **options: Any) -> Iterator[Record]:
    """Read ``.jsonl``, ``.ndjson``, ``.csv``, ``.tsv`` or ``.parquet`` by its ending."""
    ending = Path(path).suffix.lower()
    if ending in (".jsonl", ".ndjson"):
        if options:
            raise TypeError("JSON Lines files hold complete records and take no options")
        return read_jsonl(path)
    if ending == ".tsv":
        options.setdefault("delimiter", "\t")
    readers: dict[str, Converter] = {
        ".csv": read_csv, ".tsv": read_csv, ".parquet": read_parquet,
    }
    if ending not in readers:
        raise ValueError(f"can't tell the format of {Path(path).name!r} from its ending")
    return readers[ending](path, **options)
