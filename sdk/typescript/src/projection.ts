/**
 * Opt-in version metadata projections shared by the read requests and
 * responses (spec 06 §8, spec 08 §5).
 */

import type { ReviewId, Tx, Verdict } from "./types.ts";

/** The opt-in version metadata fields a read request asks for. */
export interface VersionProjection {
  /** Return each version's `attrs` map. */
  include_attrs?: boolean;
  /** Return each version's pack facet values. */
  include_facets?: boolean;
  /** Return each version's canonical reviews. */
  include_reviews?: boolean;
  /** Return each version's committing principal (or `source.producer` for pre-format-3 rows). */
  include_created_by?: boolean;
  /** Return each version's `created_tx`, the commit that created it. */
  include_created_tx?: boolean;
}

/** One canonical `reviews` row of a version. */
export interface VersionReview {
  review_id: ReviewId;
  principal: string;
  principal_class: string;
  verdict: Verdict;
  tier: string | null;
  note: string | null;
  tx: Tx;
}

/** The projected version metadata fields present on version responses. */
export interface VersionDetails {
  /** Present with `include_attrs`. */
  attrs?: Record<string, string>;
  /** Present with `include_facets`. */
  facets?: Record<string, string>;
  /** Present with `include_created_by`. */
  created_by?: string;
  /** Present with `include_created_tx`. */
  created_tx?: Tx;
  /** Present with `include_reviews`. */
  reviews?: VersionReview[];
}
