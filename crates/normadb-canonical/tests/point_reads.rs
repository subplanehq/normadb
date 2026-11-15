//! `take` reads only the pages holding the requested rows (spec 02 §7 item 2,
//! §8 "Point reads").
#![expect(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    reason = "test fixtures use small literal casts"
)]

mod common;

use bytes::Bytes;
use common::*;
use normadb_canonical::*;

const VERSIONS: u64 = 3;
const BLOCKS_PER_VERSION: usize = 100;
const PARTIAL_LAST_BLOCK_SHORTFALL: usize = 1000;

struct Corpus {
    texts: Vec<String>,
    rows: Vec<TextBlockRow>,
    file: Bytes,
}

fn corpus() -> Corpus {
    let mut texts = Vec::new();
    let mut rows = Vec::new();
    for v in 0..VERSIONS {
        let text = pseudo_random_text(
            BLOCKS_PER_VERSION * MAX_TEXT_BLOCK_BYTES - PARTIAL_LAST_BLOCK_SHORTFALL,
            v + 10,
        );
        rows.extend(chunk_text(vid(100 + v), &text));
        texts.push(text);
    }
    let file = write(&ParquetFormat::new(), &rows);
    Corpus { texts, rows, file }
}

#[test]
fn point_reads_fetch_only_the_needed_pages() {
    let Corpus { texts, rows, file } = corpus();
    assert_eq!(rows.len(), VERSIONS as usize * BLOCKS_PER_VERSION);
    let file_len = file.len() as u64;
    assert!(file_len > 10 * 1024 * 1024, "file is {file_len} bytes");
    let fmt = ParquetFormat::new();
    let reader = CountingReader::new(file);

    assert_eq!(fmt.read_row_count(&reader).unwrap(), rows.len() as u64);
    let footer_bytes = reader.bytes_read();
    assert!(footer_bytes < 64 * 1024, "footer read {footer_bytes} bytes");
    reader.reset();

    let v = 1usize;
    let text = &texts[v];
    let b50 = &rows[v * BLOCKS_PER_VERSION + 50];
    let b51 = &rows[v * BLOCKS_PER_VERSION + 51];
    assert_eq!(b51.block_no, 51);
    let boundary = b51.byte_offset as usize;
    let start = (boundary - 300..)
        .find(|i| text.is_char_boundary(*i))
        .unwrap();
    let end = (boundary + 300..)
        .find(|i| text.is_char_boundary(*i))
        .unwrap();

    let offsets: Vec<u32> = rows[v * BLOCKS_PER_VERSION..(v + 1) * BLOCKS_PER_VERSION]
        .iter()
        .map(|r| r.byte_offset)
        .collect();
    let (bs, be) = blocks_for_span(
        &offsets,
        text.len() as u32,
        start as u32,
        (end - start) as u32,
    );
    assert_eq!((bs, be), (50, 52));
    let ords: Vec<u64> = (bs..be)
        .map(|b| (v * BLOCKS_PER_VERSION + b) as u64)
        .collect();

    let taken = fmt.take(&reader, &ords, None).unwrap();
    let got = batches_to_rows::<TextBlockRow>(&taken).unwrap();
    assert_eq!(got, vec![b50.clone(), b51.clone()]);
    let excerpt = extract_span_from_blocks(&got, start as u32, (end - start) as u32).unwrap();
    assert_eq!(excerpt, &text[start..end]);

    let bytes = reader.bytes_read();
    let reads = reader.reads();
    assert!(
        bytes < 2 * 64 * 1024 + 160 * 1024,
        "point read of 2 blocks read {bytes} bytes ({reads} reads) of a {file_len}-byte file"
    );
    assert!(bytes * 40 < file_len, "{bytes} vs {file_len}");
    assert!(reads <= 12, "{reads} reads: {:?}", reader.ranges());
}

#[test]
fn single_block_text_only_read_is_one_page() {
    let Corpus { rows, file, .. } = corpus();
    let fmt = ParquetFormat::new();
    let reader = CountingReader::new(file);
    fmt.read_schema(&reader).unwrap();
    reader.reset();

    let taken = fmt.take(&reader, &[257], Some(&[3])).unwrap();
    assert_eq!(taken[0].num_columns(), 1);
    let text = taken[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::StringArray>()
        .unwrap()
        .value(0)
        .to_owned();
    assert_eq!(text, rows[257].text);
    let ranges = reader.ranges();
    let data = ranges.last().unwrap();
    let data_len = data.end - data.start;
    assert!(
        data_len <= 64 * 1024 + 4096,
        "one text page expected, read {data_len} bytes: {ranges:?}"
    );
    assert!(reader.bytes_read() < 64 * 1024 + 120 * 1024);
}

#[test]
fn take_preserves_request_order_and_duplicates() {
    let Corpus { rows, file, .. } = corpus();
    let fmt = ParquetFormat::new();
    let idx = [299u64, 0, 151, 150, 151, 299];
    let taken = fmt.take(&file, &idx, Some(&[1, 0])).unwrap();
    assert_eq!(taken.len(), 1);
    let b = &taken[0];
    assert_eq!(b.schema().field(0).name(), "block_no");
    assert_eq!(b.schema().field(1).name(), "version_id");
    let block_no = b
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::UInt32Array>()
        .unwrap();
    let version = b
        .column(1)
        .as_any()
        .downcast_ref::<arrow::array::UInt64Array>()
        .unwrap();
    for (i, &r) in idx.iter().enumerate() {
        assert_eq!(block_no.value(i), rows[r as usize].block_no);
        assert_eq!(version.value(i), rows[r as usize].version_id.get());
    }
    assert!(fmt.take(&file, &[300], None).is_err());
    assert!(fmt.take(&file, &[0], Some(&[0, 0])).is_err());
    assert!(fmt.take(&file, &[0], Some(&[4])).is_err());
}

#[test]
fn take_across_row_groups() {
    let rows: Vec<PassageRow> = (0..5000)
        .map(|i| PassageRow {
            version_id: vid(1 + i),
            seq: i as u32,
            byte_start: 0,
            byte_len: 1,
        })
        .collect();
    let fmt = ParquetFormat::new().with_max_row_group_rows(700).unwrap();
    let file = write(&fmt, &rows);
    let idx = [4999u64, 0, 699, 700, 701, 2345, 2345, 3];
    let got = batches_to_rows::<PassageRow>(&fmt.take(&file, &idx, None).unwrap()).unwrap();
    let expected: Vec<_> = idx.iter().map(|i| rows[*i as usize].clone()).collect();
    assert_eq!(got, expected);
}
