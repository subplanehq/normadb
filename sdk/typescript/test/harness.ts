/**
 * Test API shim: `bun:test` under Bun (whose `node:test` support is
 * partial), `node:test` under Node. Both expose the same subset used here.
 */

type Fn = () => unknown;
interface Api {
  describe: (name: string, fn: () => void) => void;
  test: (name: string, fn: Fn) => void;
  before: (fn: Fn) => void;
  after: (fn: Fn) => void;
  beforeEach: (fn: Fn) => void;
}

const isBun = typeof (globalThis as { Bun?: unknown }).Bun !== "undefined";
const bunSpecifier = "bun:test";
const api: Api = isBun
  ? await (async () => {
      const m = (await import(bunSpecifier)) as Record<string, unknown>;
      return { describe: m.describe, test: m.test, before: m.beforeAll, after: m.afterAll, beforeEach: m.beforeEach } as Api;
    })()
  : ((await import("node:test")) as unknown as Api);

export const { describe, test, before, after, beforeEach } = api;
