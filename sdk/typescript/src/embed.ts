import type { Namespace } from "./client.js";
import { ModelError } from "./errors.js";
import { encodeVector } from "./records.js";
import type { NormaRecord, VectorQuery } from "./types.js";

/** Calls the customer's model: takes texts, and returns one vector for each. */
export type EmbedFunction = (texts: string[]) => Promise<ArrayLike<number>[]>;

export interface EmbedderOptions {
  /** The vector space in NormaDB. */
  space: string;
  /** The model's name, stored with every vector. */
  name: string;
  /** Required, because vectors of two versions can't be compared. */
  version: string;
  /** For models that want another prefix for queries than for documents. */
  queryModel?: EmbedFunction;
  batchSize?: number;
}

/**
 * Embeds with the customer's model into one vector space, and records the
 * model's name and version.
 *
 * ```ts
 * const embedder = new Embedder(
 *   openAICompatible("http://localhost:8000/v1", { model: "bge-m3" }),
 *   { space: "text", name: "bge-m3", version: "2024-01" },
 * );
 * await ns.importRecords(embedder.add(records));
 * await ns.search({ text, vectors: [await embedder.query(text)] });
 * ```
 */
export class Embedder {
  readonly #model: EmbedFunction;
  readonly #options: EmbedderOptions;
  #dimensions: number | undefined;

  constructor(model: EmbedFunction, options: EmbedderOptions) {
    if (!options.name || !options.version) {
      throw new TypeError("name and version of the model must not be empty");
    }
    this.#model = model;
    this.#options = options;
  }

  /**
   * The same records in the same order, with a vector where `text` gives a text.
   * By default that is the text of passages.
   */
  async *add(
    records: Iterable<NormaRecord> | AsyncIterable<NormaRecord>,
    text: (record: NormaRecord) => string | undefined =
      (r) => (r.kind === "passage" ? r.text : undefined),
  ): AsyncGenerator<NormaRecord> {
    let batch: NormaRecord[] = [];
    for await (const record of records) {
      batch.push(record);
      if (batch.length >= (this.#options.batchSize ?? 64)) {
        yield* await this.#embed(batch, text);
        batch = [];
      }
    }
    yield* await this.#embed(batch, text);
  }

  /** An entry for `vectors` of a search. */
  async query(text: string, weight?: number): Promise<VectorQuery> {
    const [vector] = await this.#run(this.#options.queryModel ?? this.#model, [text]);
    return {
      space: this.#options.space,
      values: encodeVector(vector!),
      ...(weight === undefined ? {} : { weight }),
    };
  }

  /**
   * Throw ModelError if the namespace can't hold these vectors, or holds others.
   * It compares the first stored vector it finds among `lookAt` records, so it
   * finds a wrong setting, not every stray vector.
   */
  async check(ns: Namespace, lookAt = 100): Promise<void> {
    const { space, name, version } = this.#options;
    const declared = (await ns.info()).vector_spaces?.find((s) => s.name === space);
    if (!declared) throw new ModelError(`the namespace has no vector space ${space}`);
    const [probe] = await this.#run(this.#model, ["dimension check"]);
    if (declared.dimensions !== undefined && declared.dimensions !== probe!.length) {
      throw new ModelError(
        `space ${space} has ${declared.dimensions} dimensions, the model ${probe!.length}`,
      );
    }
    let looked = 0;
    const include = { vectors: true, text: false };
    for await (const record of ns.records({ include, limit: Math.min(lookAt, 1000) })) {
      const stored = record.vectors?.[space];
      if (stored?.model) {
        if (stored.model !== name || stored.version !== version) {
          throw new ModelError(
            `space ${space} holds vectors of ${stored.model} ${stored.version}, ` +
            `not ${name} ${version}`,
          );
        }
        return;
      }
      if (++looked >= lookAt) return;
    }
  }

  async #embed(
    batch: NormaRecord[], text: (record: NormaRecord) => string | undefined,
  ): Promise<NormaRecord[]> {
    const { space, name: model, version } = this.#options;
    const texts = batch.map(text);
    const vectors = await this.#run(this.#model, texts.filter((x): x is string => !!x));
    let next = 0;
    return batch.map((record, i) => texts[i]
      ? {
          ...record,
          vectors: {
            ...record.vectors,
            [space]: { values: encodeVector(vectors[next++]!), model, version },
          },
        }
      : record);
  }

  async #run(model: EmbedFunction, texts: string[]): Promise<ArrayLike<number>[]> {
    if (texts.length === 0) return [];
    const vectors = await model(texts);
    if (vectors.length !== texts.length) {
      throw new ModelError(`asked for ${texts.length} vectors, got ${vectors.length}`);
    }
    for (const v of vectors) {
      this.#dimensions ??= v.length;
      if (v.length !== this.#dimensions) {
        throw new ModelError(`expected ${this.#dimensions} dimensions, got ${v.length}`);
      }
    }
    return vectors;
  }
}

/**
 * Embeddings from a server that speaks the OpenAI API, such as vLLM, Ollama or
 * llama.cpp. `url` ends before the endpoint, as in `http://localhost:8000/v1`.
 */
export function openAICompatible(
  url: string, options: { model: string; key?: string; timeoutMs?: number; attempts?: number },
): EmbedFunction {
  const { model, key, timeoutMs = 120_000, attempts = 4 } = options;
  const target = `${url.replace(/\/+$/, "")}/embeddings`;
  return async (input) => {
    for (let attempt = 1; ; attempt++) {
      let failure: ModelError;
      let wait = 500 * 2 ** (attempt - 1);
      try {
        const r = await fetch(target, {
          method: "POST",
          headers: {
            "Content-Type": "application/json", ...(key ? { Authorization: `Bearer ${key}` } : {}),
          },
          body: JSON.stringify({ model, input }),
          signal: AbortSignal.timeout(timeoutMs),
          redirect: "manual", // a redirect would send the key to another address
        });
        const text = await r.text();
        if (r.ok) return vectorsFrom(text, input.length);
        failure = new ModelError(`the model server answered ${r.status}: ${text.slice(0, 500)}`);
        if (![408, 429, 500, 502, 503, 504].includes(r.status)) throw failure;
        const after = r.headers.get("retry-after");
        if (after && /^\d+$/.test(after)) wait = Math.min(Number(after), 60) * 1000;
      } catch (e) {
        if (e instanceof ModelError) throw e;
        failure = new ModelError("no answer from the model server", { cause: e });
      }
      if (attempt >= attempts) throw failure;
      await new Promise((resolve) => setTimeout(resolve, wait));
    }
  };
}

function vectorsFrom(text: string, wanted: number): number[][] {
  let rows: { index: number; embedding: number[] }[];
  try {
    rows = JSON.parse(text).data;
    rows.sort((a, b) => a.index - b.index);
  } catch (cause) {
    throw new ModelError("the embedding answer has an unknown shape", { cause });
  }
  if (rows.length !== wanted || rows.some((r, i) => r.index !== i || !Array.isArray(r.embedding))) {
    throw new ModelError(`asked for ${wanted} vectors, got something else`);
  }
  return rows.map((r) => r.embedding);
}
