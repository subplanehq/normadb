//! The stored form of a manifest: a root object over content-addressed
//! segment lists (format 4).
//!
//! The root at `manifests/<tx>.json` holds every manifest field, but in
//! format 4 its `segments` keep only the last `len % SEGMENT_LIST_CHUNK`
//! entries; the leading full chunks of [`SEGMENT_LIST_CHUNK`] entries each
//! live in `lists/<sha256>.json` as the canonical JSON
//! `{"segments":[...]}`, named in order by `segment_lists`. The split is a
//! pure function of the segment list, so the root bytes, and the manifest
//! hash, stay a pure function of the manifest. Earlier formats keep every
//! segment in the root and name no list.

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use normadb_types::{
    jcs, BatchId, CommitKind, DbId, DbSettings, LayoutEpoch, NormaError, Result, Sha256,
    TimestampUs, Tx,
};
use serde::{Deserialize, Serialize};

use super::{
    CommitSummary, FileRef, LexicalFieldStats, Manifest, NextIds, PackRef, SegmentEntry, WalEntry,
    WriterInfo, MANIFEST_FORMAT_V3,
};
use crate::layout;

/// Segment entries per segment list of a format 4 manifest.
pub const SEGMENT_LIST_CHUNK: usize = 64;

/// A segment list named by a manifest root: `lists/<sha256>.json`.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SegmentListRef {
    /// Segment entries in the list; always [`SEGMENT_LIST_CHUNK`].
    pub segments: u32,
    /// Size of the list object in bytes.
    pub size: u64,
    /// SHA-256 of the list object.
    pub sha256: Sha256,
}

impl SegmentListRef {
    /// The list object as a file: `lists/<sha256>.json`.
    #[must_use]
    pub fn file(&self) -> FileRef {
        FileRef::new(layout::list_path(&self.sha256), self.size, self.sha256)
    }
}

/// The fields of a manifest root that need no segment: what chain checks,
/// timestamp search and garbage collection read below the retention
/// floor, where the segment lists may already be collected.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ManifestHeader {
    /// The manifest format.
    pub format: u32,
    /// The database.
    pub db_id: DbId,
    /// The commit number.
    pub tx: Tx,
    /// Hash of manifest `tx − 1`.
    pub prev_sha256: Option<Sha256>,
    /// Commit time.
    pub committed_at: TimestampUs,
    /// The committer.
    pub writer: WriterInfo,
    /// The commit kind.
    pub kind: CommitKind,
    /// Batches committed.
    pub batches: Vec<BatchId>,
    /// Index layout epoch.
    pub layout_epoch: LayoutEpoch,
    /// ID high-water marks.
    pub next: NextIds,
    /// The greatest earlier commit that dropped a file.
    pub prev_drop_tx: Option<Tx>,
    /// Summary counters.
    pub summary: CommitSummary,
    /// The segment lists the root names, in order.
    pub segment_lists: Arc<[SegmentListRef]>,
}

#[derive(Serialize)]
struct ListOut<'a> {
    segments: &'a [SegmentEntry],
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListIn {
    segments: Vec<SegmentEntry>,
}

#[derive(Serialize)]
struct RootOut<'a> {
    format: &'a u32,
    db_id: &'a DbId,
    tx: &'a Tx,
    prev_sha256: &'a Option<Sha256>,
    committed_at: &'a TimestampUs,
    writer: &'a WriterInfo,
    kind: &'a CommitKind,
    batches: &'a [BatchId],
    pack: &'a PackRef,
    layout_epoch: &'a LayoutEpoch,
    next: &'a NextIds,
    settings: &'a DbSettings,
    lexical_stats: &'a BTreeMap<String, LexicalFieldStats>,
    segments: &'a [SegmentEntry],
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    segment_lists: &'a [SegmentListRef],
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    wal: &'a [WalEntry],
    #[serde(skip_serializing_if = "Option::is_none")]
    prev_drop_tx: &'a Option<Tx>,
    summary: &'a CommitSummary,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RootIn {
    format: u32,
    db_id: DbId,
    tx: Tx,
    prev_sha256: Option<Sha256>,
    committed_at: TimestampUs,
    writer: WriterInfo,
    kind: CommitKind,
    batches: Vec<BatchId>,
    pack: PackRef,
    layout_epoch: LayoutEpoch,
    next: NextIds,
    settings: DbSettings,
    lexical_stats: BTreeMap<String, LexicalFieldStats>,
    segments: Vec<SegmentEntry>,
    #[serde(default)]
    segment_lists: Vec<SegmentListRef>,
    #[serde(default)]
    wal: Vec<WalEntry>,
    #[serde(default)]
    prev_drop_tx: Option<Tx>,
    summary: CommitSummary,
}

/// One segment list of an encoded manifest: its reference, and its bytes
/// when they were encoded rather than reused from the predecessor.
#[derive(Clone, Debug)]
pub(crate) struct EncodedList {
    pub(crate) list: SegmentListRef,
    pub(crate) bytes: Option<Bytes>,
}

/// The number of full segment lists of `m`: none before format 4.
#[must_use]
pub(crate) fn list_count(m: &Manifest) -> usize {
    if m.format > MANIFEST_FORMAT_V3 {
        m.segments.len() / SEGMENT_LIST_CHUNK
    } else {
        0
    }
}

/// The root bytes and segment lists of `m`. A list whose entries equal
/// those of the same list of `prev` (a manifest and its list references)
/// reuses the predecessor's reference instead of being encoded and hashed.
pub(crate) fn encode(
    m: &Manifest,
    prev: Option<(&Manifest, &[SegmentListRef])>,
) -> Result<(Vec<u8>, Vec<EncodedList>)> {
    let n = list_count(m);
    let lists = m
        .segments
        .chunks_exact(SEGMENT_LIST_CHUNK)
        .take(n)
        .enumerate()
        .map(|(i, chunk)| match reusable(prev, i, chunk) {
            Some(list) => Ok(EncodedList { list, bytes: None }),
            None => encode_list(chunk),
        })
        .collect::<Result<Vec<_>>>()?;
    let refs: Vec<SegmentListRef> = lists.iter().map(|l| l.list).collect();
    let tail = m.segments.get(n * SEGMENT_LIST_CHUNK..).unwrap_or_default();
    let root = jcs::to_jcs_bytes(&root_out(m, tail, &refs))?;
    Ok((root, lists))
}

fn reusable(
    prev: Option<(&Manifest, &[SegmentListRef])>,
    i: usize,
    chunk: &[SegmentEntry],
) -> Option<SegmentListRef> {
    let (pm, refs) = prev?;
    let list = refs.get(i)?;
    let start = i * SEGMENT_LIST_CHUNK;
    (pm.segments.get(start..start + SEGMENT_LIST_CHUNK)? == chunk).then_some(*list)
}

fn encode_list(chunk: &[SegmentEntry]) -> Result<EncodedList> {
    let bytes = jcs::to_jcs_bytes(&ListOut { segments: chunk })?;
    let list = SegmentListRef {
        segments: u32::try_from(chunk.len()).unwrap_or(u32::MAX),
        size: u64::try_from(bytes.len()).unwrap_or(u64::MAX),
        sha256: Sha256::digest(&bytes),
    };
    Ok(EncodedList {
        list,
        bytes: Some(Bytes::from(bytes)),
    })
}

fn root_out<'a>(
    m: &'a Manifest,
    segments: &'a [SegmentEntry],
    segment_lists: &'a [SegmentListRef],
) -> RootOut<'a> {
    let Manifest {
        format,
        db_id,
        tx,
        prev_sha256,
        committed_at,
        writer,
        kind,
        batches,
        pack,
        layout_epoch,
        next,
        settings,
        lexical_stats,
        segments: _,
        wal,
        prev_drop_tx,
        summary,
    } = m;
    RootOut {
        format,
        db_id,
        tx,
        prev_sha256,
        committed_at,
        writer,
        kind,
        batches,
        pack,
        layout_epoch,
        next,
        settings,
        lexical_stats,
        segments,
        segment_lists,
        wal,
        prev_drop_tx,
        summary,
    }
}

/// A decoded manifest root: the manifest with only the root's own
/// segments, and the segment lists that come before them.
#[derive(Clone, Debug)]
pub(crate) struct ManifestRoot {
    pub(crate) manifest: Manifest,
    pub(crate) lists: Arc<[SegmentListRef]>,
}

impl ManifestRoot {
    /// Parses root bytes and checks the list shape: no list before
    /// format 4, and in format 4 full lists ahead of a short tail.
    pub(crate) fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let r: RootIn = serde_json::from_slice(bytes)
            .map_err(|e| NormaError::corrupt(format!("manifest does not parse: {e}")))?;
        let RootIn {
            format,
            db_id,
            tx,
            prev_sha256,
            committed_at,
            writer,
            kind,
            batches,
            pack,
            layout_epoch,
            next,
            settings,
            lexical_stats,
            segments,
            segment_lists,
            wal,
            prev_drop_tx,
            summary,
        } = r;
        let canonical = if format > MANIFEST_FORMAT_V3 {
            segments.len() < SEGMENT_LIST_CHUNK
                && segment_lists
                    .iter()
                    .all(|l| usize::try_from(l.segments).ok() == Some(SEGMENT_LIST_CHUNK))
        } else {
            segment_lists.is_empty()
        };
        if !canonical {
            return Err(NormaError::corrupt(format!(
                "manifest {tx} does not split its segments into full lists of {SEGMENT_LIST_CHUNK} and a shorter tail"
            )));
        }
        Ok(Self {
            manifest: Manifest {
                format,
                db_id,
                tx,
                prev_sha256,
                committed_at,
                writer,
                kind,
                batches,
                pack,
                layout_epoch,
                next,
                settings,
                lexical_stats,
                segments,
                wal,
                prev_drop_tx,
                summary,
            },
            lists: segment_lists.into(),
        })
    }

    /// The header of the root.
    #[must_use]
    pub(crate) fn header(&self) -> ManifestHeader {
        self.manifest.header(Arc::clone(&self.lists))
    }

    /// The whole manifest, given the entries of each list in order.
    #[must_use]
    pub(crate) fn assemble(self, lists: &[Arc<[SegmentEntry]>]) -> Manifest {
        let mut m = self.manifest;
        let tail = std::mem::take(&mut m.segments);
        let total = lists.iter().map(|l| l.len()).sum::<usize>() + tail.len();
        let mut segments = Vec::with_capacity(total);
        for l in lists {
            segments.extend_from_slice(l);
        }
        segments.extend(tail);
        m.segments = segments;
        m
    }
}

/// Parses the bytes of `list`, checking their size, hash and entry count.
pub(crate) fn decode_list(list: &SegmentListRef, bytes: &[u8]) -> Result<Arc<[SegmentEntry]>> {
    let path = layout::list_path(&list.sha256);
    if u64::try_from(bytes.len()).ok() != Some(list.size) || Sha256::digest(bytes) != list.sha256 {
        return Err(NormaError::corrupt(format!(
            "{path} does not match its size {} and hash",
            list.size
        )));
    }
    let parsed: ListIn = serde_json::from_slice(bytes)
        .map_err(|e| NormaError::corrupt(format!("{path} does not parse: {e}")))?;
    if u32::try_from(parsed.segments.len()).ok() != Some(list.segments) {
        return Err(NormaError::corrupt(format!(
            "{path} holds {} segments, expected {}",
            parsed.segments.len(),
            list.segments
        )));
    }
    Ok(parsed.segments.into())
}

impl Manifest {
    /// The header of this manifest, with the segment lists its root names.
    #[must_use]
    pub fn header(&self, segment_lists: Arc<[SegmentListRef]>) -> ManifestHeader {
        ManifestHeader {
            format: self.format,
            db_id: self.db_id,
            tx: self.tx,
            prev_sha256: self.prev_sha256,
            committed_at: self.committed_at,
            writer: self.writer.clone(),
            kind: self.kind,
            batches: self.batches.clone(),
            layout_epoch: self.layout_epoch,
            next: self.next,
            prev_drop_tx: self.prev_drop_tx,
            summary: self.summary.clone(),
            segment_lists,
        }
    }
}
