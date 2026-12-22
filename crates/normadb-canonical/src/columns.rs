//! How a Rust value maps to an Arrow column, and a struct to its columns.
//!
//! A [`Cell`] type fixes the Arrow type, the nullability and the
//! conversions of every column holding it. [`Columns`] is implemented by the
//! `columns!` macro from a list of field names, so the schema, the writer
//! and the reader of a struct all follow that one list.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BooleanArray, FixedSizeBinaryArray, ListArray, MapArray, PrimitiveArray,
    StringArray, StructArray,
};
use arrow::buffer::{BooleanBuffer, NullBuffer, OffsetBuffer};
use arrow::datatypes::{
    DataType, Date32Type, Field, FieldRef, Fields, TimeUnit, TimestampMicrosecondType, UInt16Type,
    UInt32Type, UInt64Type, UInt8Type,
};
use normadb_types::{
    AclSetId, Assertion, Day, EdgeId, Flags, Lifecycle, MentionId, NodeId, ReviewId, Sha256,
    Source, Span, TimestampUs, Tx, VersionId,
};

use crate::error::{CanonicalError, Result};
use crate::rows::Attrs;
use crate::schema::UTC;

/// A Rust type stored in one Arrow column.
pub(crate) trait Cell: Sized + 'static {
    /// Whether the column may hold nulls.
    const NULLABLE: bool = false;

    /// The Arrow type of the column.
    fn data_type() -> DataType;

    /// Builds the column; `None` is a cell of an absent parent.
    ///
    /// # Errors
    ///
    /// [`CanonicalError::InvalidInput`] for a value that has no stored form.
    fn array<'a>(cells: impl Iterator<Item = Option<&'a Self>> + Clone) -> Result<ArrayRef>;

    /// Reads the column `name` by row number.
    ///
    /// # Errors
    ///
    /// [`CanonicalError::Schema`] if the column has another type; the reader
    /// returns [`CanonicalError::Corrupt`] for a value outside the spec.
    fn reader<'a>(
        name: &'a str,
        column: &'a dyn Array,
    ) -> Result<impl Fn(usize) -> Result<Self> + 'a>;
}

/// A struct stored as one column per field.
pub trait Columns: Sized + 'static {
    /// The Arrow fields, in column order.
    fn fields() -> Fields;

    /// Builds every column, in the order of [`Columns::fields`].
    ///
    /// # Errors
    ///
    /// As [`Cell::array`].
    fn arrays<'a>(rows: impl Iterator<Item = Option<&'a Self>> + Clone) -> Result<Vec<ArrayRef>>;

    /// Reads rows from columns in the order of [`Columns::fields`].
    ///
    /// # Errors
    ///
    /// As [`Cell::reader`].
    fn row_reader(columns: &[ArrayRef]) -> Result<impl Fn(usize) -> Result<Self> + '_>;
}

macro_rules! columns {
    ($row:ident { $($column:ident),+ $(,)? }) => {
        impl $crate::columns::Columns for $row {
            fn fields() -> arrow::datatypes::Fields {
                [$($crate::columns::field(stringify!($column), |r: &Self| &r.$column)),+]
                    .into_iter()
                    .collect()
            }

            fn arrays<'a>(
                rows: impl Iterator<Item = Option<&'a Self>> + Clone,
            ) -> $crate::error::Result<Vec<arrow::array::ArrayRef>> {
                Ok(vec![$($crate::columns::Cell::array(
                    rows.clone().map(|r| r.map(|r| &r.$column)),
                )?),+])
            }

            fn row_reader(
                columns: &[arrow::array::ArrayRef],
            ) -> $crate::error::Result<impl Fn(usize) -> $crate::error::Result<Self> + '_> {
                let [$($column),+] = columns else {
                    return Err($crate::error::CanonicalError::schema("wrong number of columns"));
                };
                $(let $column = $crate::columns::reader_of(
                    |r: &Self| &r.$column,
                    stringify!($column),
                    $column,
                )?;)+
                Ok(move |i| Ok(Self { $($column: $column(i)?),+ }))
            }
        }
    };
}
pub(crate) use columns;

columns!(Span {
    version_id,
    byte_start,
    byte_len,
});
columns!(Source {
    uri,
    locator,
    retrieved_at,
    sha256,
    producer,
    producer_version,
});

/// The Arrow field of the struct field that `_of` returns.
pub(crate) fn field<R, T: Cell>(name: &str, _of: fn(&R) -> &T) -> Field {
    Field::new(name, T::data_type(), T::NULLABLE)
}

/// The reader of the struct field that `_of` returns.
pub(crate) fn reader_of<'a, R, T: Cell>(
    _of: fn(&R) -> &T,
    name: &'a str,
    column: &'a ArrayRef,
) -> Result<impl Fn(usize) -> Result<T> + 'a> {
    T::reader(name, column.as_ref())
}

/// Rejects nulls in the non-nullable `columns` beyond the `absent` rows
/// their parent lacks.
pub(crate) fn check_nulls(fields: &Fields, columns: &[ArrayRef], absent: usize) -> Result<()> {
    for (field, column) in fields.iter().zip(columns) {
        if !field.is_nullable() && column.null_count() > absent {
            return Err(CanonicalError::corrupt(format!(
                "non-null column {} contains nulls",
                field.name()
            )));
        }
    }
    Ok(())
}

pub(crate) fn downcast<'a, T: Array + 'static>(name: &str, column: &'a dyn Array) -> Result<&'a T> {
    column.as_any().downcast_ref::<T>().ok_or_else(|| {
        CanonicalError::schema(format!("column {name} has type {}", column.data_type()))
    })
}

impl<T: Cell> Cell for Option<T> {
    const NULLABLE: bool = true;

    fn data_type() -> DataType {
        T::data_type()
    }

    fn array<'a>(cells: impl Iterator<Item = Option<&'a Self>> + Clone) -> Result<ArrayRef> {
        T::array(cells.map(|c| c.and_then(Self::as_ref)))
    }

    fn reader<'a>(
        name: &'a str,
        column: &'a dyn Array,
    ) -> Result<impl Fn(usize) -> Result<Self> + 'a> {
        let read = T::reader(name, column)?;
        Ok(move |i| column.is_valid(i).then(|| read(i)).transpose())
    }
}

impl<T: Columns> Cell for T {
    fn data_type() -> DataType {
        DataType::Struct(T::fields())
    }

    fn array<'a>(cells: impl Iterator<Item = Option<&'a Self>> + Clone) -> Result<ArrayRef> {
        let present: BooleanBuffer = cells.clone().map(|c| c.is_some()).collect();
        let nulls = Some(NullBuffer::new(present)).filter(|n| n.null_count() > 0);
        let columns = T::arrays(cells)?;
        Ok(Arc::new(StructArray::try_new(T::fields(), columns, nulls)?))
    }

    fn reader<'a>(
        name: &'a str,
        column: &'a dyn Array,
    ) -> Result<impl Fn(usize) -> Result<Self> + 'a> {
        let column: &StructArray = downcast(name, column)?;
        check_nulls(&T::fields(), column.columns(), column.null_count())?;
        T::row_reader(column.columns())
    }
}

macro_rules! primitive_cells {
    ($($cell:ty: $arrow:ty, $data_type:expr, $value:ident => $store:expr, $raw:ident => $load:expr;)+) => {$(
        impl Cell for $cell {
            fn data_type() -> DataType {
                $data_type
            }

            fn array<'a>(
                cells: impl Iterator<Item = Option<&'a Self>> + Clone,
            ) -> Result<ArrayRef> {
                let array: PrimitiveArray<$arrow> =
                    cells.map(|c| c.map(|$value| $store)).collect();
                Ok(Arc::new(array.with_data_type($data_type)))
            }

            fn reader<'a>(
                name: &'a str,
                column: &'a dyn Array,
            ) -> Result<impl Fn(usize) -> Result<Self> + 'a> {
                let column: &PrimitiveArray<$arrow> = downcast(name, column)?;
                Ok(move |i| {
                    let $raw = column.value(i);
                    $load.ok_or_else(|| {
                        CanonicalError::corrupt(format!("{name}: invalid value {}", $raw))
                    })
                })
            }
        }
    )+};
}

primitive_cells! {
    u8: UInt8Type, DataType::UInt8, v => *v, raw => Some(raw);
    u16: UInt16Type, DataType::UInt16, v => *v, raw => Some(raw);
    u32: UInt32Type, DataType::UInt32, v => *v, raw => Some(raw);
    u64: UInt64Type, DataType::UInt64, v => *v, raw => Some(raw);
    NodeId: UInt32Type, DataType::UInt32, v => v.get(), raw => Self::new(raw);
    AclSetId: UInt32Type, DataType::UInt32, v => v.get(), raw => Self::new(raw);
    VersionId: UInt64Type, DataType::UInt64, v => v.get(), raw => Self::new(raw);
    EdgeId: UInt64Type, DataType::UInt64, v => v.get(), raw => Self::new(raw);
    MentionId: UInt64Type, DataType::UInt64, v => v.get(), raw => Self::new(raw);
    ReviewId: UInt64Type, DataType::UInt64, v => v.get(), raw => Self::new(raw);
    Tx: UInt64Type, DataType::UInt64, v => v.get(), raw => Self::new(raw);
    Flags: UInt32Type, DataType::UInt32, v => v.0, raw => Some(Self(raw));
    Lifecycle: UInt8Type, DataType::UInt8, v => v.as_u8(), raw => Self::from_u8(raw).ok();
    Day: Date32Type, DataType::Date32, v => v.0, raw => Some(Self(raw));
    TimestampUs: TimestampMicrosecondType,
        DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into())),
        v => v.0, raw => Some(Self(raw));
}

/// `null` is unknown. The day sentinels are neither unknown nor a known day.
impl Cell for Assertion {
    const NULLABLE: bool = true;

    fn data_type() -> DataType {
        Day::data_type()
    }

    fn array<'a>(cells: impl Iterator<Item = Option<&'a Self>> + Clone) -> Result<ArrayRef> {
        if cells.clone().flatten().any(|a| !a.is_valid()) {
            return Err(CanonicalError::invalid(
                "DAY_MAX is not a valid assertion day",
            ));
        }
        let days: Vec<Option<Day>> = cells.map(|a| a.and_then(|a| a.as_day())).collect();
        Day::array(days.iter().map(Option::as_ref))
    }

    fn reader<'a>(
        name: &'a str,
        column: &'a dyn Array,
    ) -> Result<impl Fn(usize) -> Result<Self> + 'a> {
        let day = Option::<Day>::reader(name, column)?;
        Ok(move |i| match day(i)? {
            None => Ok(Self::UNKNOWN),
            Some(day) => Self::try_known(day).ok_or_else(|| {
                CanonicalError::corrupt(format!("{name}: a sentinel is not an assertion day"))
            }),
        })
    }
}

impl Cell for bool {
    fn data_type() -> DataType {
        DataType::Boolean
    }

    fn array<'a>(cells: impl Iterator<Item = Option<&'a Self>> + Clone) -> Result<ArrayRef> {
        Ok(Arc::new(
            cells.map(|c| c.copied()).collect::<BooleanArray>(),
        ))
    }

    fn reader<'a>(
        name: &'a str,
        column: &'a dyn Array,
    ) -> Result<impl Fn(usize) -> Result<Self> + 'a> {
        let column: &BooleanArray = downcast(name, column)?;
        Ok(move |i| Ok(column.value(i)))
    }
}

impl Cell for String {
    fn data_type() -> DataType {
        DataType::Utf8
    }

    fn array<'a>(cells: impl Iterator<Item = Option<&'a Self>> + Clone) -> Result<ArrayRef> {
        Ok(Arc::new(cells.collect::<StringArray>()))
    }

    fn reader<'a>(
        name: &'a str,
        column: &'a dyn Array,
    ) -> Result<impl Fn(usize) -> Result<Self> + 'a> {
        let column: &StringArray = downcast(name, column)?;
        Ok(move |i| Ok(column.value(i).to_owned()))
    }
}

impl Cell for Sha256 {
    fn data_type() -> DataType {
        DataType::FixedSizeBinary(32)
    }

    fn array<'a>(cells: impl Iterator<Item = Option<&'a Self>> + Clone) -> Result<ArrayRef> {
        Ok(Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                cells.map(|c| c.map(Self::as_bytes)),
                32,
            )?,
        ))
    }

    fn reader<'a>(
        name: &'a str,
        column: &'a dyn Array,
    ) -> Result<impl Fn(usize) -> Result<Self> + 'a> {
        let column: &FixedSizeBinaryArray = downcast(name, column)?;
        Ok(move |i| {
            <[u8; 32]>::try_from(column.value(i))
                .map(Self)
                .map_err(|_| CanonicalError::corrupt(format!("{name}: not 32 bytes")))
        })
    }
}

/// `map<string, string>` with the Parquet-standard entry names. A null map
/// is read as an empty one.
impl Cell for Attrs {
    const NULLABLE: bool = true;

    fn data_type() -> DataType {
        DataType::Map(map_entries(), false)
    }

    fn array<'a>(cells: impl Iterator<Item = Option<&'a Self>> + Clone) -> Result<ArrayRef> {
        let lengths = OffsetBuffer::from_lengths(cells.clone().map(|c| c.map_or(0, Self::len)));
        let entries: Vec<_> = cells.flatten().flatten().collect();
        let columns = vec![
            String::array(entries.iter().map(|(key, _)| Some(*key)))?,
            String::array(entries.iter().map(|(_, value)| Some(*value)))?,
        ];
        let entries = StructArray::try_new(map_entry_fields(), columns, None)?;
        Ok(Arc::new(MapArray::try_new(
            map_entries(),
            lengths,
            entries,
            None,
            false,
        )?))
    }

    fn reader<'a>(
        name: &'a str,
        column: &'a dyn Array,
    ) -> Result<impl Fn(usize) -> Result<Self> + 'a> {
        let map: &MapArray = downcast(name, column)?;
        check_nulls(&map_entry_fields(), map.entries().columns(), 0)?;
        let key = String::reader(name, map.keys().as_ref())?;
        let value = String::reader(name, map.values().as_ref())?;
        Ok(move |i| {
            let mut out = Self::new();
            for j in entry_range(map, map.value_offsets(), i)? {
                if out.insert(key(j)?, value(j)?).is_some() {
                    return Err(CanonicalError::corrupt(format!(
                        "{name}: duplicate key {:?}",
                        key(j)?
                    )));
                }
            }
            Ok(out)
        })
    }
}

fn map_entry_fields() -> Fields {
    ["key", "value"]
        .into_iter()
        .map(|name| Field::new(name, DataType::Utf8, false))
        .collect()
}

fn map_entries() -> FieldRef {
    let entry = DataType::Struct(map_entry_fields());
    Arc::new(Field::new("key_value", entry, false))
}

macro_rules! list_cells {
    ($($item:ty, nullable: $nullable:expr;)+) => {$(
        impl Cell for Vec<$item> {
            const NULLABLE: bool = $nullable;

            fn data_type() -> DataType {
                DataType::List(list_item::<$item>())
            }

            fn array<'a>(
                cells: impl Iterator<Item = Option<&'a Self>> + Clone,
            ) -> Result<ArrayRef> {
                let lengths =
                    OffsetBuffer::from_lengths(cells.clone().map(|c| c.map_or(0, Self::len)));
                let items: Vec<&$item> = cells.flatten().flatten().collect();
                let items = <$item>::array(items.into_iter().map(Some))?;
                Ok(Arc::new(ListArray::try_new(
                    list_item::<$item>(),
                    lengths,
                    items,
                    None,
                )?))
            }

            fn reader<'a>(
                name: &'a str,
                column: &'a dyn Array,
            ) -> Result<impl Fn(usize) -> Result<Self> + 'a> {
                let list: &ListArray = downcast(name, column)?;
                if list.values().null_count() > 0 {
                    return Err(CanonicalError::corrupt(format!("{name}: null item")));
                }
                let item = <$item>::reader(name, list.values().as_ref())?;
                Ok(move |i| {
                    let range = entry_range(list, list.value_offsets(), i)?;
                    let mut out = Self::with_capacity(range.len());
                    for j in range {
                        out.push(item(j)?);
                    }
                    Ok(out)
                })
            }
        }
    )+};
}

list_cells! {
    Span, nullable: true;
    String, nullable: false;
}

fn list_item<T: Cell>() -> FieldRef {
    Arc::new(Field::new("item", T::data_type(), false))
}

/// The entries of row `i` of a list or map; none when the row is null.
fn entry_range(array: &dyn Array, offsets: &[i32], i: usize) -> Result<std::ops::Range<usize>> {
    if array.is_null(i) {
        return Ok(0..0);
    }
    let offset =
        |o: i32| usize::try_from(o).map_err(|_| CanonicalError::corrupt("negative list offset"));
    Ok(offset(offsets[i])?..offset(offsets[i + 1])?)
}
