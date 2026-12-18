//! The ACL rule of spec 01 §8.1, written from the documentation alone.

/// The label every caller holds.
pub const PUBLIC: &str = "public";

/// The longest valid label, in bytes.
pub const MAX_LABEL_BYTES: usize = 256;

/// A label is `public`, or `namespace:value` where the text before the
/// first `:` and the text after it are both non-empty; at most 256 bytes.
#[must_use]
pub fn label_is_valid(label: &str) -> bool {
    if label.len() > MAX_LABEL_BYTES {
        return false;
    }
    if label == PUBLIC {
        return true;
    }
    let bytes = label.as_bytes();
    let mut first_colon = None;
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b':' {
            first_colon = Some(i);
            break;
        }
        i += 1;
    }
    match first_colon {
        Some(at) => at > 0 && at + 1 < bytes.len(),
        None => false,
    }
}

/// Whether a caller holding `caller` (and, always, `public`) holds `label`.
#[must_use]
pub fn holds(caller: &[&str], label: &str) -> bool {
    label == PUBLIC || caller.contains(&label)
}

/// A caller sees a row whose ACL is `(allow, deny)` when it holds at least
/// one allowed label and no denied label. Duplicates and order in the lists
/// do not matter.
#[must_use]
pub fn visible(allow: &[&str], deny: &[&str], caller: &[&str]) -> bool {
    allow.iter().any(|a| holds(caller, a)) && !deny.iter().any(|d| holds(caller, d))
}

/// Whether `canon` is the canonical form of `input`: strictly increasing
/// in byte order and holding exactly the labels of `input`.
#[must_use]
pub fn is_canonical_form_of(canon: &[String], input: &[&str]) -> bool {
    let increasing = canon
        .iter()
        .zip(canon.iter().skip(1))
        .all(|(a, b)| a.as_bytes() < b.as_bytes());
    let covers = input.iter().all(|l| canon.iter().any(|c| c == l));
    let exact = canon.iter().all(|c| input.contains(&c.as_str()));
    increasing && covers && exact
}

/// The subsets of `universe` selected by every mask below `2^len`.
#[must_use]
pub fn subsets<'a>(universe: &[&'a str]) -> Vec<Vec<&'a str>> {
    (0u32..1 << universe.len())
        .map(|mask| {
            universe
                .iter()
                .enumerate()
                .filter(|(i, _)| mask & (1 << i) != 0)
                .map(|(_, l)| *l)
                .collect()
        })
        .collect()
}

/// Every sequence of at most `max_len` items of `universe`, repeats and
/// every order included.
#[must_use]
pub fn sequences<'a>(universe: &[&'a str], max_len: usize) -> Vec<Vec<&'a str>> {
    let mut out: Vec<Vec<&'a str>> = vec![Vec::new()];
    let mut frontier: Vec<Vec<&'a str>> = vec![Vec::new()];
    for _ in 0..max_len {
        let mut next = Vec::with_capacity(frontier.len() * universe.len());
        for s in &frontier {
            for l in universe {
                let mut t = s.clone();
                t.push(*l);
                next.push(t);
            }
        }
        out.extend(next.iter().cloned());
        frontier = next;
    }
    out
}
