/** Pinned snapshots: a commit's canonical files, kept readable for external engines. */

import { split_call, type CallOptions, type Requester } from "./http.ts";
import { id_segment, name_segment } from "./writes.ts";
import type { HeadResponse, IdInput, Pin, TimestampUs, Tx, ViewResponse } from "./types.ts";

/** Options of `db.pin`. */
export interface PinOptions extends CallOptions {
  /** Why the commit is retained (shown in `admin.pins()`). */
  reason?: string;
  /** The commit to pin; default the head. */
  tx?: IdInput;
  /** The pin's ID; default a random `sdk-…` ID. */
  pin_id?: string;
  /** Microseconds since the epoch after which the pin lapses. */
  expires_at?: TimestampUs | null;
}

/**
 * A pinned commit. Its canonical Parquet files stay readable by DuckDB,
 * Polars or any Parquet reader until {@link release}.
 */
export class PinnedSnapshot {
  /** The pin's ID. */
  readonly pin_id: string;
  /** The pinned commit. */
  readonly tx: Tx;
  /** The commit's canonical files, per table. */
  readonly view: ViewResponse;
  readonly #requester: Requester;
  readonly #path: string;
  #released = false;

  private constructor(requester: Requester, db_path: string, pin: Pin, view: ViewResponse) {
    this.#requester = requester;
    this.#path = db_path;
    this.pin_id = pin.pin_id;
    this.tx = pin.tx;
    this.view = view;
  }

  /** @internal Pins the commit, then reads its view; the pin is released if that fails. */
  static async create(requester: Requester, db_path: string, opts: PinOptions): Promise<PinnedSnapshot> {
    const [call, { reason, tx, pin_id, expires_at }] = split_call(opts);
    const at = tx ?? (await requester.send<HeadResponse>({ ...call, method: "GET", path: `${db_path}/head` })).tx;
    const body = { pin_id: pin_id ?? `sdk-${crypto.randomUUID()}`, tx: at, reason: reason ?? "", expires_at: expires_at ?? null };
    const pin = await requester.send<Pin>({ ...call, method: "POST", path: `${db_path}/pins`, json: body });
    const snapshot = await requester
      .send<ViewResponse>({ ...call, method: "GET", path: `${db_path}/views/${id_segment(pin.tx, "tx")}` })
      .then((view) => new PinnedSnapshot(requester, db_path, pin, view))
      .catch(async (e: unknown) => {
        await requester.send({ method: "DELETE", path: `${db_path}/pins/${name_segment(pin.pin_id, "pin_id")}` }).catch(() => undefined);
        throw e;
      });
    return snapshot;
  }

  /** The canonical tables of the commit. */
  tables(): string[] {
    return Object.keys(this.view.tables).sort();
  }

  /**
   * The Parquet files of `table`, in segment order: keys relative to the
   * storage root, or joined onto `base` (e.g. `s3://bucket/prefix`).
   */
  parquet_files(table: string, base?: string): string[] {
    const paths = (this.view.tables[table] ?? []).filter((f) => f.format === "parquet").map((f) => f.path);
    if (base === undefined) return paths;
    const root = base.replace(/\/+$/, "");
    return paths.map((p) => `${root}/${p.replace(/^\/+/, "")}`);
  }

  /** Deletes the pin; the files may be collected afterwards. Releasing twice is a no-op. */
  async release(opts: CallOptions = {}): Promise<void> {
    if (this.#released) return;
    await this.#requester.send({ ...opts, method: "DELETE", path: `${this.#path}/pins/${name_segment(this.pin_id, "pin_id")}` });
    this.#released = true;
  }
}
