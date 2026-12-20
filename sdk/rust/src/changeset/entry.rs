use super::{caller_ref, vectors, ChangeSet, VersionRef};
use crate::error::Result;
use crate::validate::Problems;
use normadb_protocol::{InlinePassage, InputNode, InputSpan, MutateVersion};

/// K4 on inline passages: a missing start is 0, a missing length runs to
/// the end of the text.
pub(super) fn inline_passages(p: &mut Problems, at: &str, text: &[u8], passages: &[InlinePassage]) {
    for (j, x) in passages.iter().enumerate() {
        let at = format!("{at}.passages[{j}]");
        vectors(p, &at, x.vectors.values());
        let start = x.byte_start.unwrap_or(0);
        let len = match x.byte_len {
            Some(len) => len,
            None => {
                let total = u32::try_from(text.len()).unwrap_or(u32::MAX);
                if start > total {
                    p.span(&at, text, start, 0);
                    continue;
                }
                total - start
            }
        };
        p.span(&at, text, start, len);
    }
}

/// A node just added to a [`ChangeSet`], to add attributes and aliases.
/// Its setters change the set in place, so the entry may be dropped at
/// any point.
#[derive(Debug)]
pub struct NodeEntry<'a> {
    pub(super) node: &'a mut InputNode,
}

impl NodeEntry<'_> {
    /// Adds an attribute.
    pub fn attr(self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.node.attrs.insert(key.into(), value.into());
        self
    }

    /// Adds an alias URI.
    pub fn alias(self, alias: impl Into<String>) -> Self {
        self.node.aliases.push(alias.into());
        self
    }
}

/// A version just added to a [`ChangeSet`]. Set its variant, title,
/// attributes, ref and evidence, then finish with
/// [`passages`](Self::passages) or [`reference`](Self::reference).
#[derive(Debug)]
pub struct VersionEntry<'a> {
    pub(super) cs: &'a mut ChangeSet,
    pub(super) index: usize,
}

impl VersionEntry<'_> {
    fn version(&mut self) -> &mut MutateVersion {
        &mut self.cs.req.versions[self.index]
    }

    /// Sets the variant.
    pub fn variant(mut self, variant: impl Into<String>) -> Self {
        self.version().version.variant = Some(variant.into());
        self
    }

    /// Sets the title.
    pub fn title(mut self, title: impl Into<String>) -> Self {
        self.version().version.title = Some(title.into());
        self
    }

    /// Adds an attribute.
    pub fn attr(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.version()
            .version
            .attrs
            .insert(key.into(), value.into());
        self
    }

    /// Renames the version's local ref.
    ///
    /// # Errors
    ///
    /// `invalid_request` for an empty or duplicate ref, or one starting
    /// with `~` (the prefix of generated refs).
    pub fn with_ref(mut self, r: impl Into<String>) -> Result<Self> {
        let r = r.into();
        caller_ref(Some(&r))?;
        let mut p = Problems::default();
        self.cs.check_version_ref(
            &mut p,
            &format!("versions[{}]", self.index),
            &r,
            Some(self.index),
        );
        p.finish("version")?;
        let old = self.version().version.reference.replace(r.clone());
        if let Some(old) = old {
            self.cs.versions.remove(&old);
        }
        self.cs.versions.insert(r, self.index);
        Ok(self)
    }

    /// Adds an evidence span.
    ///
    /// # Errors
    ///
    /// `invariant_violation` for a bad span (K4) or evidence on a void
    /// version (K15).
    pub fn evidence(mut self, span: InputSpan) -> Result<Self> {
        let at = format!("versions[{}].evidence", self.index);
        let mut p = Problems::default();
        let own = self.version().version.reference.clone();
        if self.version().version.void {
            p.push("K15", format!("{at}: a void version has no evidence"));
        } else if span.version.as_ref_str() == own.as_deref() {
            let text = self.version().version.text.clone().unwrap_or_default();
            p.span(&at, text.as_bytes(), span.byte_start, span.byte_len);
        } else {
            self.cs
                .known_span(&mut p, &at, &span.version, span.byte_start, span.byte_len);
        }
        p.finish("version")?;
        self.version().version.evidence.push(span);
        Ok(self)
    }

    /// Adds the version's passages (e.g. from
    /// [`chunk_paragraphs`](crate::chunk_paragraphs)) and returns its ref.
    ///
    /// # Errors
    ///
    /// `invariant_violation` for a span off character boundaries or past
    /// the text (K4) or passages on a void version (K15).
    pub fn passages(
        mut self,
        passages: impl IntoIterator<Item = InlinePassage>,
    ) -> Result<VersionRef> {
        let passages: Vec<InlinePassage> = passages.into_iter().collect();
        let at = format!("versions[{}]", self.index);
        let mut p = Problems::default();
        let v = self.version();
        if v.version.void && !passages.is_empty() {
            p.push("K15", format!("{at}: a void version has no passages"));
        }
        let text = v.version.text.as_deref().unwrap_or_default().as_bytes();
        inline_passages(&mut p, &at, text, &passages);
        p.finish("version")?;
        v.passages.extend(passages);
        Ok(self.reference())
    }

    /// The version's local ref.
    #[must_use]
    pub fn reference(&self) -> VersionRef {
        VersionRef(
            self.cs.req.versions[self.index]
                .version
                .reference
                .clone()
                .unwrap_or_default(),
        )
    }
}
