//! Builders of the core reads: `query`, `get`, `lookup` and `traverse`.

use std::collections::BTreeMap;

use crate::error::Result;
use crate::mode::ResponseMode;
use crate::pack::EvidencePack;
use crate::transport::{Body, Call};
use crate::validate::{check_lookup, check_query, check_traverse};
use crate::view::ReadView;
use normadb_protocol::{
    BudgetConfig, ClosureRef, Direction, EdgeProjection, LookupRequest, LookupResponse,
    LookupResult, NodeId, PatchField, QueryFilter, QueryInput, QueryRequest, QueryResult,
    RetrievalConfig, ScanBudget, TraverseRequest, TraverseResponse, VersionProjection,
};

/// A boxed, `Send` future, the [`IntoFuture`](std::future::IntoFuture)
/// type of the call builders.
pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

/// Makes a call builder awaitable: `.await` is `.send().await`.
macro_rules! into_future {
    ($builder:ident, $out:ty) => {
        impl<'a, M: $crate::mode::ResponseMode> ::std::future::IntoFuture for $builder<'a, M> {
            type Output = $crate::error::Result<M::Output<$out>>;
            type IntoFuture = $crate::reads::BoxFuture<'a, Self::Output>;

            fn into_future(self) -> Self::IntoFuture {
                Box::pin(self.send())
            }
        }
    };
}
pub(crate) use into_future;

/// Setters of the opt-in metadata projection: a [`VersionProjection`],
/// or an [`EdgeProjection`] for `edges` (no `include_facets`).
macro_rules! projection_setters {
    () => {
        projection_setters!(@common VersionProjection);

        /// Projects version facets into `version.details`.
        #[must_use = "builder methods return the modified value; chain or assign it"]
        pub fn include_facets(mut self, on: bool) -> Self {
            self.req.projection.include_facets = on;
            self
        }
    };
    (edges) => {
        projection_setters!(@common EdgeProjection);
    };
    (@common $projection:ty) => {
        /// Projects version attributes into `version.details` (edge rows
        /// carry `attrs` always; traverse entries get `attrs`).
        #[must_use = "builder methods return the modified value; chain or assign it"]
        pub fn include_attrs(mut self, on: bool) -> Self {
            self.req.projection.include_attrs = on.into();
            self
        }

        /// Projects only the listed version attribute keys into
        /// `version.details` (at most 100).
        #[must_use = "builder methods return the modified value; chain or assign it"]
        pub fn include_attr_keys<S: Into<String>>(
            mut self,
            keys: impl IntoIterator<Item = S>,
        ) -> Self {
            self.req.projection.include_attrs = normadb_protocol::AttrSelection::keys(keys);
            self
        }

        /// Projects reviews into `version.details` (or the edge's
        /// `details`).
        #[must_use = "builder methods return the modified value; chain or assign it"]
        pub fn include_reviews(mut self, on: bool) -> Self {
            self.req.projection.include_reviews = on;
            self
        }

        /// Projects the creating principal into `version.details` (or the
        /// edge's `details`).
        #[must_use = "builder methods return the modified value; chain or assign it"]
        pub fn include_created_by(mut self, on: bool) -> Self {
            self.req.projection.include_created_by = on;
            self
        }

        /// Projects the commit that created each version into
        /// `version.details`.
        #[must_use = "builder methods return the modified value; chain or assign it"]
        pub fn include_created_tx(mut self, on: bool) -> Self {
            self.req.projection.include_created_tx = on;
            self
        }

        /// Projects `committed_at`, the commit time of `created_tx` and of
        /// each returned review's `tx`, in microseconds since the Unix
        /// epoch.
        #[must_use = "builder methods return the modified value; chain or assign it"]
        pub fn include_committed_at(mut self, on: bool) -> Self {
            self.req.projection.include_committed_at = on;
            self
        }

        /// Projects `batch_id`, the batch that created each version or
        /// edge; see [`idempotency_batch_id`](crate::idempotency_batch_id)
        /// and [`sync_batch_id`](crate::sync_batch_id).
        #[must_use = "builder methods return the modified value; chain or assign it"]
        pub fn include_batch_id(mut self, on: bool) -> Self {
            self.req.projection.include_batch_id = on;
            self
        }

        /// Sets the whole projection.
        #[must_use = "builder methods return the modified value; chain or assign it"]
        pub fn projection(mut self, projection: $projection) -> Self {
            self.req.projection = projection;
            self
        }
    };
}

/// A query (`POST /query`) being built. Flat setters cover the common
/// knobs; [`filter`](Self::filter), [`retrieval`](Self::retrieval),
/// [`closure`](Self::closure) and [`budget`](Self::budget) set the nested
/// objects whole.
#[must_use = "a call does nothing until it is sent or awaited"]
#[derive(Debug)]
pub struct Query<'a, M: ResponseMode = crate::mode::Plain> {
    view: &'a ReadView<M>,
    req: QueryRequest,
}

impl<'a, M: ResponseMode> Query<'a, M> {
    pub(crate) fn new(view: &'a ReadView<M>, query: QueryInput) -> Self {
        Self {
            req: QueryRequest {
                read: view.read.clone(),
                query,
                ..QueryRequest::default()
            },
            view,
        }
    }

    fn filter_mut(&mut self) -> &mut QueryFilter {
        self.req.filter.get_or_insert_with(QueryFilter::default)
    }

    /// Sets the query language (selects per-variant analyzers).
    pub fn lang(mut self, lang: impl Into<String>) -> Self {
        self.req.query.lang = Some(lang.into());
        self
    }

    /// Sets `query.phrase`; the server rejects it together with text.
    pub fn phrase(mut self, phrase: impl Into<String>) -> Self {
        self.req.query.phrase = Some(phrase.into());
        self
    }

    /// Adds a query vector in the `default` space.
    pub fn vector(self, vector: Vec<f32>) -> Self {
        self.vector_in("default", vector)
    }

    /// Adds a query vector for `space`.
    pub fn vector_in(mut self, space: impl Into<String>, vector: Vec<f32>) -> Self {
        self.req.query.vectors.insert(space.into(), vector);
        self
    }

    /// Sets every query vector, one per space.
    pub fn vectors(mut self, vectors: BTreeMap<String, Vec<f32>>) -> Self {
        self.req.query.vectors = vectors;
        self
    }

    /// Adds a scope path to the filter.
    pub fn scope(mut self, scope: impl Into<String>) -> Self {
        self.filter_mut().scope.push(scope.into());
        self
    }

    /// Restricts the filter to these node kinds.
    pub fn kinds<S: Into<String>>(mut self, kinds: impl IntoIterator<Item = S>) -> Self {
        self.filter_mut().kinds = kinds.into_iter().map(Into::into).collect();
        self
    }

    /// Restricts the filter to these variants.
    pub fn variants<S: Into<String>>(mut self, variants: impl IntoIterator<Item = S>) -> Self {
        self.filter_mut().variants = variants.into_iter().map(Into::into).collect();
        self
    }

    /// Restricts retrieval to these node URIs.
    pub fn nodes<S: Into<String>>(mut self, uris: impl IntoIterator<Item = S>) -> Self {
        self.filter_mut().nodes = uris.into_iter().map(Into::into).collect();
        self
    }

    /// Sets the whole filter.
    pub fn filter(mut self, filter: QueryFilter) -> Self {
        self.req.filter = Some(filter);
        self
    }

    /// Sets `retrieval.top_k` (1 to 100; default 10).
    pub fn top_k(mut self, k: u32) -> Self {
        self.req
            .retrieval
            .get_or_insert_with(RetrievalConfig::default)
            .top_k = Some(k);
        self
    }

    /// Sets the whole retrieval configuration.
    pub fn retrieval(mut self, retrieval: RetrievalConfig) -> Self {
        self.req.retrieval = Some(retrieval);
        self
    }

    /// Uses the closure profile `profile` (default: the pack's `default`).
    pub fn closure(mut self, profile: impl Into<String>) -> Self {
        self.req.closure = PatchField::Set(ClosureRef::Name(profile.into()));
        self
    }

    /// Attaches no closure context.
    pub fn no_closure(mut self) -> Self {
        self.req.closure = PatchField::Null;
        self
    }

    /// Sets `budget.max_tokens`.
    pub fn max_tokens(mut self, tokens: u32) -> Self {
        self.req
            .budget
            .get_or_insert_with(BudgetConfig::default)
            .max_tokens = Some(tokens);
        self
    }

    /// Sets `budget.max_bytes`.
    pub fn max_bytes(mut self, bytes: u32) -> Self {
        self.req
            .budget
            .get_or_insert_with(BudgetConfig::default)
            .max_bytes = Some(bytes);
        self
    }

    /// Sets the whole budget.
    pub fn budget(mut self, budget: BudgetConfig) -> Self {
        self.req.budget = Some(budget);
        self
    }

    /// Returns per-stage counts in [`EvidencePack::explain`].
    pub fn explain(mut self, on: bool) -> Self {
        self.req.explain = Some(on);
        self
    }

    projection_setters!();

    /// The request as it will be sent.
    #[must_use]
    pub fn request(&self) -> &QueryRequest {
        &self.req
    }

    /// Sends the query. The pack keeps the request, so
    /// [`EvidencePack::audit_record`] needs no argument.
    ///
    /// # Errors
    ///
    /// `invalid_request` without text or vectors, for a `top_k` outside 1
    /// to 100, or for a malformed read day; API errors.
    pub async fn send(self) -> Result<M::Output<EvidencePack>> {
        check_query(&self.req)?;
        let call = Call::read(self.view.db.path(&["/query"]), Body::json(&self.req)?);
        let res = self.view.db.call::<QueryResult>(call).await?;
        let request = self.req;
        Ok(M::wrap(
            res.map(|r| EvidencePack::new(r.pack, r.explain, request)),
        ))
    }
}

into_future!(Query, EvidencePack);

/// Setters shared by [`Get`] and [`Lookup`].
macro_rules! lookup_setters {
    () => {
        /// Returns every visible version asserted at or before the cutoff,
        /// void versions included
        /// ([`LookupVersion::History`](crate::LookupVersion::History)),
        /// instead of the effective ones.
        pub fn history(mut self, on: bool) -> Self {
            self.req.history = on;
            self
        }

        /// Includes each version's text.
        pub fn include_text(mut self, on: bool) -> Self {
            self.req.include_text = on;
            self
        }

        /// Restricts the versions to these variants.
        pub fn variants<S: Into<String>>(mut self, variants: impl IntoIterator<Item = S>) -> Self {
            self.req.variants = variants.into_iter().map(Into::into).collect();
            self
        }

        projection_setters!();
    };
}

async fn lookup<M: ResponseMode>(
    view: &ReadView<M>,
    req: &LookupRequest,
) -> Result<crate::mode::RawResponse<LookupResponse>> {
    check_lookup(req)?;
    let call = Call::read(view.db.path(&["/lookup"]), Body::json(req)?);
    view.db.call(call).await
}

/// `get(uri)` being built: one node or `None`.
#[must_use = "a call does nothing until it is sent or awaited"]
#[derive(Debug)]
pub struct Get<'a, M: ResponseMode = crate::mode::Plain> {
    view: &'a ReadView<M>,
    req: LookupRequest,
}

impl<'a, M: ResponseMode> Get<'a, M> {
    pub(crate) fn new(view: &'a ReadView<M>, uri: String) -> Self {
        Self {
            req: LookupRequest {
                read: view.read.clone(),
                uris: vec![uri],
                ..LookupRequest::default()
            },
            view,
        }
    }

    lookup_setters!();

    /// Sends the lookup.
    ///
    /// # Errors
    ///
    /// `invalid_request` for a malformed read day; API errors.
    pub async fn send(self) -> Result<M::Output<Option<LookupResult>>> {
        let res = lookup(self.view, &self.req).await?;
        Ok(M::wrap(res.map(|r| r.results.into_iter().next().flatten())))
    }
}

into_future!(Get, Option<LookupResult>);

/// `lookup(uris)` being built: one result per URI or node ID, in order.
#[must_use = "a call does nothing until it is sent or awaited"]
#[derive(Debug)]
pub struct Lookup<'a, M: ResponseMode = crate::mode::Plain> {
    view: &'a ReadView<M>,
    req: LookupRequest,
}

impl<'a, M: ResponseMode> Lookup<'a, M> {
    pub(crate) fn new(view: &'a ReadView<M>, uris: Vec<String>) -> Self {
        Self {
            req: LookupRequest {
                read: view.read.clone(),
                uris,
                ..LookupRequest::default()
            },
            view,
        }
    }

    /// Also looks up these node IDs (after the URIs).
    pub fn node_ids(mut self, ids: impl IntoIterator<Item = NodeId>) -> Self {
        self.req.node_ids = ids.into_iter().collect();
        self
    }

    lookup_setters!();

    /// Sends the lookup.
    ///
    /// # Errors
    ///
    /// `invalid_request` without a URI or node ID, or for a malformed read
    /// day; API errors.
    pub async fn send(self) -> Result<M::Output<LookupResponse>> {
        Ok(M::wrap(lookup(self.view, &self.req).await?))
    }
}

into_future!(Lookup, LookupResponse);

/// `traverse(uri, direction)` being built: one page of adjacency.
#[must_use = "a call does nothing until it is sent or awaited"]
#[derive(Debug)]
pub struct Traverse<'a, M: ResponseMode = crate::mode::Plain> {
    view: &'a ReadView<M>,
    req: TraverseRequest,
}

impl<'a, M: ResponseMode> Traverse<'a, M> {
    pub(crate) fn new(view: &'a ReadView<M>, uri: String, direction: Direction) -> Self {
        Self {
            req: TraverseRequest {
                read: view.read.clone(),
                node: uri,
                direction,
                ..TraverseRequest::default()
            },
            view,
        }
    }

    /// Follows only these edge kinds.
    pub fn kinds<S: Into<String>>(mut self, kinds: impl IntoIterator<Item = S>) -> Self {
        self.req.edge_kinds = kinds.into_iter().map(Into::into).collect();
        self
    }

    /// Sets the page size.
    pub fn limit(mut self, n: u32) -> Self {
        self.req.limit = Some(n);
        self
    }

    /// Continues after a previous page's `next_cursor`.
    pub fn cursor(mut self, cursor: impl Into<String>) -> Self {
        self.req.cursor = Some(cursor.into());
        self
    }

    /// Sets `budget.max_bytes`: entries count toward it at their canonical
    /// JSON length (attrs included), and a page cut short carries a cursor.
    pub fn max_bytes(mut self, n: u32) -> Self {
        self.req.budget = Some(ScanBudget { max_bytes: Some(n) });
        self
    }

    projection_setters!(edges);

    /// Adds each edge's `source` to its entry.
    pub fn include_source(mut self, on: bool) -> Self {
        self.req.include_source = on;
        self
    }

    /// Sends the traverse.
    ///
    /// # Errors
    ///
    /// `invalid_request` for a `limit` outside 1 to 1000 or a malformed
    /// read day; API errors.
    pub async fn send(self) -> Result<M::Output<TraverseResponse>> {
        check_traverse(&self.req)?;
        let call = Call::read(self.view.db.path(&["/traverse"]), Body::json(&self.req)?);
        Ok(M::wrap(self.view.db.call(call).await?))
    }
}

into_future!(Traverse, TraverseResponse);
