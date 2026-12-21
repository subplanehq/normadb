//! Structural comparison of a generated schema with a published one.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Map, Value};

/// Which way a type crosses the wire, seen from the SDK.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Dir {
    /// The SDK serializes it: every value it can send must be accepted.
    Send,
    /// The SDK deserializes it: every value the server sends must parse.
    Receive,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Null,
    Boolean,
    Integer,
    Number,
    String,
    Array,
    Object,
    Any,
}

impl Kind {
    fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "null" => Self::Null,
            "boolean" => Self::Boolean,
            "integer" => Self::Integer,
            "number" => Self::Number,
            "string" => Self::String,
            "array" => Self::Array,
            "object" => Self::Object,
            _ => return None,
        })
    }

    fn of(v: &Value) -> Self {
        match v {
            Value::Null => Self::Null,
            Value::Bool(_) => Self::Boolean,
            Value::Number(n) if n.is_f64() => Self::Number,
            Value::Number(_) => Self::Integer,
            Value::String(_) => Self::String,
            Value::Array(_) => Self::Array,
            Value::Object(_) => Self::Object,
        }
    }

    fn accepts(self, sent: Self) -> bool {
        self == Self::Any || self == sent || (self == Self::Number && sent == Self::Integer)
    }
}

/// A subschema by document `$id` and JSON pointer.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Loc {
    doc: String,
    ptr: String,
}

impl Loc {
    pub(crate) fn new(doc: impl Into<String>, ptr: impl Into<String>) -> Self {
        Self {
            doc: doc.into(),
            ptr: ptr.into(),
        }
    }

    fn child(&self, segments: &[&str]) -> Self {
        let mut ptr = self.ptr.clone();
        for s in segments {
            ptr.push('/');
            ptr.push_str(&s.replace('~', "~0").replace('/', "~1"));
        }
        Self::new(self.doc.clone(), ptr)
    }

    /// The location as `name#pointer`, the name being the last `$id` segment.
    pub(crate) fn label(&self) -> String {
        let name = self.doc.rsplit(':').next().unwrap_or(&self.doc);
        format!("{name}#{}", self.ptr)
    }
}

/// One alternative of a schema: a kind and the subschema that constrains it.
struct Shape {
    kind: Kind,
    loc: Loc,
    values: Option<BTreeSet<String>>,
}

/// Documents by `$id`, in which `$ref`s and locations resolve.
pub(crate) struct Docs<'a> {
    by_id: &'a BTreeMap<String, Value>,
}

impl<'a> Docs<'a> {
    pub(crate) fn new(by_id: &'a BTreeMap<String, Value>) -> Self {
        Self { by_id }
    }

    fn get(&self, loc: &Loc) -> Option<&'a Value> {
        self.by_id.get(&loc.doc).and_then(|d| d.pointer(&loc.ptr))
    }

    fn target(&self, loc: &Loc) -> Loc {
        let mut loc = loc.clone();
        for _ in 0..32 {
            match self
                .get(&loc)
                .and_then(|s| s.get("$ref"))
                .and_then(Value::as_str)
                .map(|r| self.resolve(&loc, r))
            {
                Some(Ok(next)) => loc = next,
                _ => break,
            }
        }
        loc
    }

    fn resolve(&self, from: &Loc, r: &str) -> Result<Loc, String> {
        let loc = match r.split_once('#') {
            Some(("", f)) => Loc::new(from.doc.clone(), f),
            Some((d, f)) => Loc::new(d, f),
            None => Loc::new(r, ""),
        };
        match self.get(&loc) {
            Some(_) => Ok(loc),
            None => Err(format!("unresolvable $ref {r:?} from {}", from.label())),
        }
    }
}

/// One difference: where in the published schema, and what.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Difference {
    pub(crate) at: Loc,
    pub(crate) message: String,
}

/// Compares generated schemas with published ones in one direction.
pub(crate) struct Comparer<'a> {
    gen: Docs<'a>,
    publ: Docs<'a>,
    dir: Dir,
    seen: BTreeSet<(Loc, Loc, bool)>,
    pub(crate) differences: BTreeSet<Difference>,
}

impl<'a> Comparer<'a> {
    pub(crate) fn new(gen: Docs<'a>, publ: Docs<'a>, dir: Dir) -> Self {
        Self {
            gen,
            publ,
            dir,
            seen: BTreeSet::new(),
            differences: BTreeSet::new(),
        }
    }

    pub(crate) fn compare(&mut self, gen: &Loc, publ: &Loc) {
        self.compare_at(gen, publ, false);
    }

    fn differ(&mut self, at: &Loc, message: String) {
        self.differences.insert(Difference {
            at: at.clone(),
            message,
        });
    }

    fn compare_at(&mut self, gen: &Loc, publ: &Loc, omittable: bool) {
        if !self.seen.insert((gen.clone(), publ.clone(), omittable)) {
            return;
        }
        let publ = &self.publ.target(publ);
        let mut g = match shapes(&self.gen, gen) {
            Ok(s) => s,
            Err(e) => return self.differ(publ, e),
        };
        let p = match shapes(&self.publ, publ) {
            Ok(s) => s,
            Err(e) => return self.differ(publ, e),
        };
        if self.dir == Dir::Send && omittable {
            g.retain(|s| s.kind != Kind::Null);
        }
        if g.iter().chain(&p).any(|s| s.kind == Kind::Any) {
            return;
        }
        let (sent, accepting, sender) = match self.dir {
            Dir::Send => (&g, &p, "the SDK sends"),
            Dir::Receive => (&p, &g, "the server sends"),
        };
        for s in sent {
            if !accepting.iter().any(|a| a.kind.accepts(s.kind)) {
                self.differ(
                    publ,
                    format!("{sender} {:?}, which the other side rejects", s.kind),
                );
            }
        }
        for kind in [Kind::String, Kind::Integer, Kind::Number, Kind::Boolean] {
            if let (Some(gs), Some(ps)) = (values(&g, kind), values(&p, kind)) {
                let extra: Vec<_> = match self.dir {
                    Dir::Send => gs.difference(&ps).collect(),
                    Dir::Receive => ps.difference(&gs).collect(),
                };
                if !extra.is_empty() {
                    self.differ(
                        publ,
                        format!("{sender} {extra:?}, outside the other side's enum"),
                    );
                }
            }
        }
        if let (Some(ga), Some(pa)) = (first(&g, Kind::Array), first(&p, Kind::Array)) {
            self.compare_child(&ga, &pa, &["items"], false);
        }
        self.compare_object_alternatives(publ, &objects(&g), &objects(&p));
    }

    fn compare_child(&mut self, gen: &Loc, publ: &Loc, path: &[&str], omittable: bool) {
        let (gc, pc) = (gen.child(path), publ.child(path));
        if self.gen.get(&gc).is_some() && self.publ.get(&pc).is_some() {
            self.compare_at(&gc, &pc, omittable);
        }
    }

    fn compare_object_alternatives(&mut self, at: &Loc, g: &[Loc], p: &[Loc]) {
        match (g, p) {
            ([], _) | (_, []) => {}
            ([g], [p]) => self.compare_object(g, p),
            _ => {
                let mut unmatched: Vec<(Vec<String>, &Loc)> =
                    p.iter().map(|l| (signature(self.publ.get(l)), l)).collect();
                for gl in g {
                    let sig = signature(self.gen.get(gl));
                    match unmatched.iter().position(|(s, _)| *s == sig) {
                        Some(i) => {
                            let (_, pl) = unmatched.remove(i);
                            self.compare_object(gl, pl);
                        }
                        None => self.differ(
                            at,
                            format!(
                                "generated alternative {{{}}} has no published counterpart",
                                sig.join(",")
                            ),
                        ),
                    }
                }
                for (sig, _) in unmatched {
                    self.differ(
                        at,
                        format!(
                            "published alternative {{{}}} has no generated counterpart",
                            sig.join(",")
                        ),
                    );
                }
            }
        }
    }

    fn compare_object(&mut self, gen: &Loc, publ: &Loc) {
        let (Some(gs), Some(ps)) = (self.gen.get(gen), self.publ.get(publ)) else {
            return;
        };
        let gp = gs.get("properties").and_then(Value::as_object);
        let pp = ps.get("properties").and_then(Value::as_object);
        match (gp, pp) {
            (Some(gp), Some(pp)) => self.compare_properties(gen, publ, (gs, gp), (ps, pp)),
            (None, None) => self.compare_child(gen, publ, &["additionalProperties"], false),
            _ if is_open(gs) || is_open(ps) => {}
            _ => {
                let side = if gp.is_some() {
                    "generated"
                } else {
                    "published"
                };
                self.differ(publ, format!("only the {side} schema lists properties"));
            }
        }
    }

    fn compare_properties(
        &mut self,
        gen: &Loc,
        publ: &Loc,
        (gs, gp): (&Value, &Map<String, Value>),
        (ps, pp): (&Value, &Map<String, Value>),
    ) {
        let only_gen: Vec<_> = gp.keys().filter(|k| !pp.contains_key(*k)).collect();
        let only_pub: Vec<_> = pp.keys().filter(|k| !gp.contains_key(*k)).collect();
        if !only_gen.is_empty() || !only_pub.is_empty() {
            self.differ(
                publ,
                format!(
                    "properties differ: only generated {only_gen:?}, only published {only_pub:?}"
                ),
            );
        }
        let greq = required(gs);
        let preq = required(ps);
        let missing: Vec<_> = match self.dir {
            Dir::Send => preq.difference(&greq).collect(),
            Dir::Receive => greq
                .difference(&preq)
                .filter(|k| pp.contains_key(*k))
                .collect(),
        };
        if !missing.is_empty() {
            let message = match self.dir {
                Dir::Send => format!("published requires {missing:?}, which the SDK may omit"),
                Dir::Receive => {
                    format!("the SDK requires {missing:?}, which the server may omit")
                }
            };
            self.differ(publ, message);
        }
        for k in gp.keys().filter(|k| pp.contains_key(*k)) {
            self.compare_child(gen, publ, &["properties", k], !greq.contains(k));
        }
    }
}

fn first(v: &[Shape], kind: Kind) -> Option<Loc> {
    v.iter().find(|s| s.kind == kind).map(|s| s.loc.clone())
}

fn objects(v: &[Shape]) -> Vec<Loc> {
    v.iter()
        .filter(|s| s.kind == Kind::Object)
        .map(|s| s.loc.clone())
        .collect()
}

fn is_open(s: &Value) -> bool {
    !matches!(
        s.get("additionalProperties"),
        Some(Value::Bool(false) | Value::Object(_))
    ) && s.get("properties").is_none()
}

fn values(v: &[Shape], kind: Kind) -> Option<BTreeSet<String>> {
    let mut out: Option<BTreeSet<String>> = None;
    for s in v.iter().filter(|s| s.kind == kind) {
        out.get_or_insert_with(BTreeSet::new)
            .extend(s.values.clone()?);
    }
    out
}

fn required(s: &Value) -> BTreeSet<String> {
    s.get("required")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

fn signature(s: Option<&Value>) -> Vec<String> {
    let mut keys: Vec<String> = s
        .and_then(|s| s.get("properties"))
        .and_then(Value::as_object)
        .map(|m| {
            m.iter()
                .map(|(k, v)| match v.get("const") {
                    Some(c) => format!("{k}={c}"),
                    None => k.clone(),
                })
                .collect()
        })
        .unwrap_or_default();
    keys.sort();
    keys
}

fn shapes(docs: &Docs<'_>, loc: &Loc) -> Result<Vec<Shape>, String> {
    let mut out = Vec::new();
    collect(docs, loc, &mut out, 0)?;
    Ok(out)
}

fn collect(docs: &Docs<'_>, loc: &Loc, out: &mut Vec<Shape>, depth: usize) -> Result<(), String> {
    if depth > 32 {
        return Err(format!("$ref cycle at {}", loc.label()));
    }
    let s = docs
        .get(loc)
        .ok_or_else(|| format!("{} does not exist", loc.label()))?;
    let Some(obj) = s.as_object() else {
        if s == &Value::Bool(true) {
            out.push(Shape {
                kind: Kind::Any,
                loc: loc.clone(),
                values: None,
            });
        }
        return Ok(());
    };
    if let Some(r) = obj.get("$ref").and_then(Value::as_str) {
        return collect(docs, &docs.resolve(loc, r)?, out, depth + 1);
    }
    if obj.contains_key("allOf") {
        return Err(format!("allOf at {} is not compared", loc.label()));
    }
    for key in ["oneOf", "anyOf"] {
        if let Some(alts) = obj.get(key).and_then(Value::as_array) {
            for i in 0..alts.len() {
                collect(docs, &loc.child(&[key, &i.to_string()]), out, depth + 1)?;
            }
            return Ok(());
        }
    }
    let enumerated: Option<Vec<Value>> = obj
        .get("enum")
        .and_then(Value::as_array)
        .cloned()
        .or_else(|| obj.get("const").map(|c| vec![c.clone()]));
    let kinds: BTreeSet<Kind> = match obj.get("type") {
        Some(Value::String(t)) => Kind::parse(t).into_iter().collect(),
        Some(Value::Array(ts)) => ts
            .iter()
            .filter_map(Value::as_str)
            .filter_map(Kind::parse)
            .collect(),
        _ => match &enumerated {
            Some(vals) => vals.iter().map(Kind::of).collect(),
            None if obj.contains_key("properties") => BTreeSet::from([Kind::Object]),
            None => BTreeSet::from([Kind::Any]),
        },
    };
    for kind in kinds {
        let values = enumerated.as_ref().map(|vals| {
            vals.iter()
                .filter(|v| kind.accepts(Kind::of(v)))
                .map(Value::to_string)
                .collect()
        });
        out.push(Shape {
            kind,
            loc: loc.clone(),
            values,
        });
    }
    Ok(())
}
