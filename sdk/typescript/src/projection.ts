/**
 * Opt-in version metadata projections shared by the read requests and
 * responses (spec 06 §8, spec 08 §5).
 */

import type { BatchId, ReviewId, TimestampUs, Tx, Verdict } from "./types.ts";

/**
 * Which attributes a read returns: `true` for every key, `false` (the
 * default) for none, or at most 100 keys for those of them that are set
 * (order and repeats do not matter; `[]` returns `attrs: {}`).
 */
export type AttrSelection = boolean | string[];

/** The opt-in version metadata fields a read request asks for. */
export interface VersionProjection {
  /** Return each version's `attrs` map: every key or the listed keys. */
  include_attrs?: AttrSelection;
  /** Return each version's pack facet values. */
  include_facets?: boolean;
  /** Return each version's canonical reviews. */
  include_reviews?: boolean;
  /** Return each version's committing principal (or `source.producer` for pre-format-3 rows). */
  include_created_by?: boolean;
  /** Return each version's `created_tx`, the commit that created it. */
  include_created_tx?: boolean;
  /** Return `committed_at`, the commit time of `created_tx` and of each returned review's `tx`. */
  include_committed_at?: boolean;
  /** Return `batch_id`, the batch that created each version (or edge). */
  include_batch_id?: boolean;
}

/** One canonical `reviews` row of a version or edge. */
export interface VersionReview {
  review_id: ReviewId;
  principal: string;
  principal_class: string;
  verdict: Verdict;
  tier: string | null;
  note: string | null;
  tx: Tx;
  /** The commit time of `tx` in microseconds since the Unix epoch; present with `include_committed_at`. */
  committed_at?: TimestampUs;
}

/** The projected metadata shared by versions, edge scan rows and traverse entries. */
export interface EdgeDetails {
  /** Present with `include_created_by`. */
  created_by?: string;
  /** Present with `include_reviews`. */
  reviews?: VersionReview[];
  /** The commit time of `created_tx` in microseconds since the Unix epoch; present with `include_committed_at` (absent for an uncommitted overlay row). */
  committed_at?: TimestampUs;
  /** The batch that created the item; present with `include_batch_id`. */
  batch_id?: BatchId;
}

/** The projected version metadata fields present on version responses. */
export interface VersionDetails extends EdgeDetails {
  /** Present with `include_attrs`: every attribute, or those of the listed keys that are set. */
  attrs?: Record<string, string>;
  /** Present with `include_facets`. */
  facets?: Record<string, string>;
  /** Present with `include_created_tx`. */
  created_tx?: Tx;
}
