use super::Adjacency;

impl Adjacency {
    pub(crate) fn seal_delta(&mut self) {
        self.out.seal_delta();
        self.inn.seal_delta();
        self.by_mention.seal_delta();
    }
}

/// Whether `note` is a non-empty correction note (spec 01 §5.9): present
/// and not blank.
pub(crate) fn has_correction(note: Option<&str>) -> bool {
    note.is_some_and(|n| !n.trim().is_empty())
}
