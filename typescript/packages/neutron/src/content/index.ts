import * as fs from "node:fs";
import * as fsp from "node:fs/promises";
import * as path from "node:path";
import { createHash } from "node:crypto";
import { pathToFileURL } from "node:url";
import { Marked } from "marked";
import type { NeutronMarkdownConfig } from "../config.js";
import { markedShikiExtension } from "./syntax-highlight.js";
import { sanitizeHtml } from "./sanitize.js";
import { slugify } from "./toc.js";

export { sanitizeHtml } from "./sanitize.js";
export type { SanitizeOptions } from "./sanitize.js";
import YAML from "yaml";
import { h } from "preact";
import type * as preact from "preact";
import * as preactJsxRuntime from "preact/jsx-runtime";
import { renderToString } from "preact-render-to-string";
import { z } from "zod";
import { buildTimestamp } from "../core/build-timestamp.js";

export { z };

// gray-matter and @mdx-js/mdx (with js-yaml, micromark, acorn behind them)
// load on first use: core's entry is imported by every server, and most
// never read a content collection. Dynamic imports, not require, so server
// bundles still see and ship them.
let grayMatter: Promise<typeof import("gray-matter")> | undefined;
async function frontmatter(raw: string) {
  grayMatter ??= import("gray-matter").then((mod) => mod.default);
  return (await grayMatter)(raw);
}

// SECURITY: Validate against prototype pollution
function hasPrototypePollution(obj: any, visited = new WeakSet()): boolean {
  if (!obj || typeof obj !== "object") return false;

  // Prevent infinite recursion on circular references
  if (visited.has(obj)) return false;
  visited.add(obj);

  // Check current level
  if (
    obj.hasOwnProperty("__proto__") ||
    obj.hasOwnProperty("constructor") ||
    obj.hasOwnProperty("prototype")
  ) {
    return true;
  }

  // Recursively check nested objects and arrays
  for (const key in obj) {
    if (obj.hasOwnProperty(key)) {
      const value = obj[key];
      if (value && typeof value === "object") {
        if (hasPrototypePollution(value, visited)) {
          return true;
        }
      }
    }
  }

  return false;
}

type CollectionType = "content" | "data";

export interface CollectionDefinition<TData = unknown> {
  type: CollectionType;
  schema: z.ZodType<TData>;
  live?: boolean; // NEW: Enable runtime loading
  loader?: () => Promise<TData[]>; // NEW: Runtime data loader
  cacheTtl?: number; // NEW: Cache TTL for live collections (ms)
  /**
   * Sanitize rendered HTML through a real parser-based sanitizer. Enable for
   * collections whose content is NOT fully trusted (CMS, user submissions,
   * remote sources). Local authored files are trusted by default. Requires the
   * optional `sanitize-html` dependency.
   */
  sanitize?: boolean;
}

export interface DefineCollectionOptions<TData = unknown> {
  type?: CollectionType;
  schema: z.ZodType<TData>;
  live?: boolean; // NEW: Enable runtime loading
  loader?: () => Promise<TData[]>; // NEW: Runtime data loader
  cacheTtl?: number; // NEW: Cache TTL in milliseconds (default: 60000)
  /** Sanitize rendered HTML for untrusted content. See CollectionDefinition. */
  sanitize?: boolean;
}

export interface ContentCollectionMap {}

export interface CollectionEntry<TData = unknown> {
  id: string;
  slug: string;
  collection: string;
  body: string;
  html: string;
  data: TData;
  filePath: string;
  sourceType: "markdown" | "mdx" | "html" | "data";
  sanitize?: boolean;
  render: () => Promise<{ Content: preact.FunctionComponent<any> }>;
}

export interface PrepareContentCollectionsOptions {
  rootDir?: string;
  writeManifest?: boolean;
  writeTypes?: boolean;
  manifestPath?: string;
  /** Explicitly snapshot live data during a static build (default: reject). */
  snapshotLive?: boolean;
}

type CollectionConfigMap = Record<string, CollectionDefinition<unknown>>;

interface CollectionStore {
  collections: Record<string, Array<CollectionEntry<unknown>>>;
  generatedTypes: string;
}

interface SerializedCollectionEntry {
  id: string;
  slug: string;
  collection: string;
  body: string;
  html: string;
  data: unknown;
  filePath: string;
  sourceType?: "markdown" | "mdx" | "html" | "data";
  sanitize?: boolean;
}

interface CacheRecord {
  expiresAt?: number;
  fingerprint: string;
  store: CollectionStore;
}

const CONTENT_CONFIG_CANDIDATES = [
  "src/content/config.ts",
  "src/content/config.js",
  "src/content/config.mjs",
  "src/content/config.cjs",
];

const CONTENT_MANIFEST_DIST_NAME = ".neutron-content.json";
const COLLECTION_FILE_EXTENSIONS = new Set([".md", ".mdx", ".html", ".htm", ".json", ".yaml", ".yml"]);
const cacheByRoot = new Map<string, CacheRecord>();
interface RootLoadState { generation: number; refresh: number; latestRefresh: number; pending: number }
const rootLoads = new Map<string, RootLoadState>();
const MAX_LIVE_CACHE_TTL_MS = 2_147_483_647;


// In-memory, content-addressed render cache. Body rendering (KaTeX/Shiki/MDX)
// is the expensive part of serving a markdown/MDX entry; caching it lets a
// long-running SSR server reuse the result for repeated content instead of
// recompiling per request, and bounds memory to a working set rather than the
// whole collection (an unbounded cache is what caused the original build OOM).
//
// The key is content-addressed — hash(sourceType + body + renderer version) —
// so identical bodies across files share one entry, and changed bodies miss.
// The markdown config (themes, plugins, extensions) is deliberately NOT part of
// the key: a config change produces a new object reference, and
// setActiveMarkdownConfig clears this cache alongside the store cache, so the
// config is invariant for any single cache lifetime. RENDER_CACHE_VERSION
// guards against rendering-logic changes for the future on-disk cache layer
// (an in-memory cache already dies with the process); bump it whenever
// renderMarkup/compileMdx/syntax-highlight output changes.
const RENDER_CACHE_VERSION = "1";
const DEFAULT_RENDER_CACHE_SIZE = 256;

interface RenderedMarkup {
  html: string;
  renderFactory?: () => Promise<{ Content: preact.FunctionComponent<any> }>;
}

// Insertion-ordered Map used as an LRU: a cache hit re-inserts the key to move
// it to the most-recently-used end; inserts past the cap evict the oldest key.
const renderCache = new Map<string, RenderedMarkup>();
let renderCacheLimit = DEFAULT_RENDER_CACHE_SIZE;
// Count of actual body renders (cache misses). Exposed only for tests, to prove
// repeated rendering of identical content compiles once.
let renderCacheMisses = 0;

/** Test-only view of the render cache. Not part of the public API. */
export function __renderCacheStatsForTest(): {
  size: number;
  limit: number;
  misses: number;
} {
  return { size: renderCache.size, limit: renderCacheLimit, misses: renderCacheMisses };
}

/** Test-only reset of the render cache and its counters. */
export function __resetRenderCacheForTest(): void {
  clearRenderCache();
  renderCacheMisses = 0;
}

function setRenderCacheLimit(size: number | undefined): void {
  const next = typeof size === "number" && Number.isFinite(size) && size >= 0
    ? Math.floor(size)
    : DEFAULT_RENDER_CACHE_SIZE;
  if (next === renderCacheLimit) return;
  renderCacheLimit = next;
  if (renderCache.size > renderCacheLimit) clearRenderCache();
}

function clearRenderCache(): void {
  renderCache.clear();
}

function renderCacheKey(sourceType: "markdown" | "mdx", body: string): string {
  return createHash("sha256")
    .update(RENDER_CACHE_VERSION)
    .update("\0")
    .update(sourceType)
    .update("\0")
    .update(body)
    .digest("hex");
}

function getCachedMarkup(key: string): RenderedMarkup | undefined {
  if (renderCacheLimit === 0) return undefined;
  const hit = renderCache.get(key);
  if (hit === undefined) return undefined;
  // Move to MRU position.
  renderCache.delete(key);
  renderCache.set(key, hit);
  return hit;
}

function setCachedMarkup(key: string, value: RenderedMarkup): void {
  if (renderCacheLimit === 0) return;
  if (renderCache.has(key)) {
    renderCache.delete(key);
  } else if (renderCache.size >= renderCacheLimit) {
    const oldest = renderCache.keys().next().value;
    if (oldest !== undefined) renderCache.delete(oldest);
  }
  renderCache.set(key, value);
}

/** Live collections are data rows with unique schema-validated string IDs. */
function validateLiveCollection(options: Partial<DefineCollectionOptions<unknown>>): void {
  if (options.live !== undefined && typeof options.live !== "boolean") throw new TypeError("live must be boolean");
  if (options.live) {
    if (options.type !== "data" || typeof options.loader !== "function") throw new TypeError("Live collections require type:data and a loader function");
    if (options.cacheTtl !== undefined && (!Number.isFinite(options.cacheTtl) || options.cacheTtl < 0 || options.cacheTtl > MAX_LIVE_CACHE_TTL_MS)) throw new TypeError("cacheTtl must be a finite nonnegative number");
  } else if (options.loader !== undefined || options.cacheTtl !== undefined) {
    throw new TypeError("loader and cacheTtl require live:true");
  }
}

/**
 * Canonical cache key for a content root. `process.cwd()` is always
 * fully-resolved by the OS (on macOS `/var` reports as `/private/var`),
 * while callers naturally pass the path they were handed (`mkdtemp`,
 * config values). realpathSync unifies both spellings so an invalidation
 * keyed by one spelling reaches a load keyed by the other.
 */
function canonicalContentRoot(rootDir: string): string {
  try {
    return fs.realpathSync(path.resolve(rootDir));
  } catch {
    return path.resolve(rootDir);
  }
}

/** Refresh all collections for this root on the next read; no persisted snapshot is changed. */
export function invalidateContentCollections(rootDir = process.cwd()): void {
  const root = canonicalContentRoot(rootDir);
  const state = rootLoads.get(root);
  if (state) {
    state.generation++;
    state.refresh++;
    if (!state.pending) rootLoads.delete(root);
  }
  cacheByRoot.delete(root);
}

export function defineCollection<TData>(
  options: DefineCollectionOptions<TData>
): CollectionDefinition<TData> {
  validateLiveCollection(options);
  return {
    type: options.type ?? "content",
    schema: options.schema,
    live: options.live,
    loader: options.loader,
    cacheTtl: options.cacheTtl,
    sanitize: options.sanitize,
  };
}

export async function getCollection<TName extends keyof ContentCollectionMap & string>(
  name: TName,
  filter?: (
    entry: CollectionEntry<ContentCollectionMap[TName]>
  ) => boolean
): Promise<Array<CollectionEntry<ContentCollectionMap[TName]>>>;
export async function getCollection(
  name: string,
  filter?: (entry: CollectionEntry<unknown>) => boolean
): Promise<Array<CollectionEntry<unknown>>>;
export async function getCollection(
  name: string,
  filter?: (entry: CollectionEntry<unknown>) => boolean
): Promise<Array<CollectionEntry<unknown>>> {
  const store = await loadCollectionStore(process.cwd());
  const entries = store.collections[name];
  if (!entries) {
    throw new Error(`Unknown content collection "${name}".`);
  }
  return filter ? entries.filter(filter) : entries;
}

export async function getEntry<TName extends keyof ContentCollectionMap & string>(
  name: TName,
  slug: string
): Promise<CollectionEntry<ContentCollectionMap[TName]> | undefined>;
export async function getEntry(
  name: string,
  slug: string
): Promise<CollectionEntry<unknown> | undefined>;
export async function getEntry(
  name: string,
  slug: string
): Promise<CollectionEntry<unknown> | undefined> {
  const entries = await getCollection(name);
  return entries.find((entry) => entry.slug === slug);
}

// Public string-returning counterpart to entry.render(). render() returns a
// Preact component, which is not serializable — a static route's loader cannot
// pass it through to its component. This helper runs the same lazy markup step
// as render() and returns the HTML string directly, so consumers no longer need
// a preact-render-to-string round-trip to recover markup the renderer already
// produced.
//
// Like render(), this does NOT memoize the result onto the (long-lived, cached)
// entry — doing so would re-accumulate the whole collection's HTML in memory
// across a static build, the exact regression lazy rendering exists to avoid.
// The content-addressed render cache (a bounded LRU, separate from the entry)
// still applies, so repeated renders of identical bodies reuse one compile.
export async function renderEntry<TData = unknown>(
  entry: CollectionEntry<TData>
): Promise<{ html: string }> {
  const lazyMarkup = (entry as { __lazyMarkup?: () => Promise<{ html: string }> }).__lazyMarkup;
  if (typeof lazyMarkup === "function") {
    const rendered = await lazyMarkup();
    const html = entry.sanitize ? await sanitizeHtml(rendered.html) : rendered.html;
    return { html };
  }
  // HTML-passthrough entries carry their content in `html` directly; data
  // entries have no body to render. Sanitize untrusted HTML in either case.
  const html = entry.sanitize ? await sanitizeHtml(entry.html) : entry.html;
  return { html };
}

export async function prepareContentCollections(
  options: PrepareContentCollectionsOptions = {}
): Promise<void> {
  const rootDir = path.resolve(options.rootDir || process.cwd());
  const writeManifest = options.writeManifest !== false;
  const writeTypes = options.writeTypes !== false;
  const manifestPath =
    options.manifestPath || path.join(rootDir, "dist", CONTENT_MANIFEST_DIST_NAME);

  const store = await loadCollectionStore(rootDir, {
    force: true,
    snapshotLive: options.snapshotLive === true,
    preparing: true,
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    markdownConfig: (options as any).markdownConfig ?? activeMarkdownConfig,
  });

  if (writeManifest) {
    const serializableCollections = await toSerializableCollections(store.collections);
    await fsp.mkdir(path.dirname(manifestPath), { recursive: true });
    await fsp.writeFile(
      manifestPath,
      JSON.stringify({
        collections: serializableCollections,
        generatedAt: buildTimestamp(),
      }),
      "utf-8"
    );
  }

  if (writeTypes) {
    const typesPath = path.join(rootDir, "src", "content", ".neutron-content.d.ts");
    await fsp.mkdir(path.dirname(typesPath), { recursive: true });
    await fsp.writeFile(typesPath, store.generatedTypes, "utf-8");
  }
}

// Module-level fallback for the markdown config. Set by the CLI during
// build/dev startup so callers of getCollection (which don't receive a
// markdownConfig as an argument) still pick up user-supplied marked
// extensions, remark/rehype plugins, etc.
let activeMarkdownConfig: NeutronMarkdownConfig | undefined;

export function setActiveMarkdownConfig(config: NeutronMarkdownConfig | undefined) {
  // No-op on identical references. Layout and SSR-bootstrap files commonly
  // call this at module-load time, so every HMR pass would otherwise wipe
  // the content cache and force every collection file to be re-read,
  // re-parsed, and re-rendered — turning a layout edit into a multi-GB
  // memory churn cycle. Genuine config swaps still produce a fresh
  // reference and correctly invalidate.
  if (activeMarkdownConfig === config) return;
  activeMarkdownConfig = config;
  for (const [root, state] of rootLoads) {
    state.generation++;
    state.refresh++;
    if (!state.pending) rootLoads.delete(root);
  }
  cacheByRoot.clear();
  // A config change can alter rendered output (themes, plugins, extensions), so
  // the content-addressed render cache — whose key intentionally omits the
  // config — must be dropped in lockstep with the store cache.
  clearRenderCache();
  setRenderCacheLimit(config?.renderCacheSize);
}

export function getActiveMarkdownConfig(): NeutronMarkdownConfig | undefined {
  return activeMarkdownConfig;
}

async function loadCollectionStore(
  rootDir: string,
  options: { force?: boolean; markdownConfig?: NeutronMarkdownConfig; preparing?: boolean; snapshotLive?: boolean } = {}
): Promise<CollectionStore> {
  rootDir = canonicalContentRoot(rootDir);
  // Capture ownership BEFORE any async config/fingerprint/loader work.
  let state = rootLoads.get(rootDir);
  if (!state) { state = { generation: 0, refresh: 0, latestRefresh: 0, pending: 0 }; rootLoads.set(rootDir, state); }
  state.pending++;
  const generation = state.generation;
  const refresh = ++state.refresh;
  const startedAt = Date.now();
  const publish = (record: CacheRecord) => {
    if (!options.preparing && state.generation === generation && state.latestRefresh === refresh && (record.expiresAt === undefined || record.expiresAt > Date.now())) cacheByRoot.set(rootDir, record);
  };
  try {
    const fingerprint = await computeContentFingerprint(rootDir);
    const cached = cacheByRoot.get(rootDir);
    if (!options.force && state.generation === generation && cached && cached.fingerprint === fingerprint && (cached.expiresAt === undefined || Date.now() < cached.expiresAt)) return cached.store;
    state.latestRefresh = Math.max(state.latestRefresh, refresh);
    const effectiveConfig = options.markdownConfig ?? activeMarkdownConfig;
    const config = await loadContentConfig(rootDir);
    if (!config) {
      const store = await loadManifestStore(rootDir) ?? {
        collections: {},
        generatedTypes: ['// Auto-generated by Neutron. Do not edit.', 'declare module "@neutron-build/core/content" {', '  interface ContentCollectionMap {}', '}', '', 'export {};', ''].join("\n"),
      };
      publish({ fingerprint, store });
      return store;
    }
    const collections: Record<string, Array<CollectionEntry<unknown>>> = {};
    for (const [collectionName, definition] of Object.entries(config)) {
      validateLiveCollection(definition);
      if (definition.live && options.preparing && !options.snapshotLive) throw new Error(`Live collection "${collectionName}" requires snapshotLive:true for build preparation`);
      collections[collectionName] = await readCollectionEntries(rootDir, collectionName, definition, effectiveConfig);
    }
    const store: CollectionStore = { collections, generatedTypes: generateCollectionTypes(config) };
    const liveTtls = Object.values(config).filter(definition => definition.live).map(definition => definition.cacheTtl ?? 60_000);
    // Freshness starts at load start, not completion: a slow/stale refresh
    // cannot acquire a fresh full TTL just by finishing late. Superseded
    // callers may receive their own snapshot, but it never becomes shared.
    publish({ fingerprint, store, expiresAt: liveTtls.length ? startedAt + Math.min(...liveTtls) : undefined });
    return store;
  } finally {
    state.pending--;
    if (!state.pending && !cacheByRoot.has(rootDir) && rootLoads.get(rootDir) === state) rootLoads.delete(rootDir);
  }
}

async function loadContentConfig(rootDir: string): Promise<CollectionConfigMap | null> {
  const configPath = await resolveContentConfigPath(rootDir);
  if (!configPath) {
    return null;
  }

  const module = await importContentConfigModule(configPath);
  const raw = module.collections as Record<string, unknown> | undefined;
  if (!raw || typeof raw !== "object") {
    throw new Error(
      `Content config "${configPath}" must export a "collections" object.`
    );
  }

  const config: CollectionConfigMap = {};
  for (const [name, entry] of Object.entries(raw)) {
    if (!entry || typeof entry !== "object") {
      throw new Error(`Invalid collection definition for "${name}".`);
    }
    const candidate = entry as Partial<CollectionDefinition<unknown>>;
    if (!candidate.schema) {
      throw new Error(`Collection "${name}" is missing a Zod schema.`);
    }
    config[name] = {
      type: candidate.type ?? "content",
      schema: candidate.schema as z.ZodType<unknown>,
      // Preserve every optional flag (sanitize above all: dropping it
      // silently disabled sanitization for collections declared untrusted).
      sanitize: candidate.sanitize,
      live: candidate.live,
      loader: candidate.loader,
      cacheTtl: candidate.cacheTtl,
    };
  }

  return config;
}

async function importContentConfigModule(
  configPath: string
): Promise<Record<string, unknown>> {
  try {
    return await importModuleByPath(configPath);
  } catch (error) {
    if (!shouldTranspileTsContentConfig(configPath, error)) {
      throw error;
    }

    const transpiledPath = await transpileTsContentConfig(configPath);
    try {
      return await importModuleByPath(transpiledPath);
    } finally {
      await fsp.rm(transpiledPath, { force: true });
    }
  }
}

async function importModuleByPath(filePath: string): Promise<Record<string, unknown>> {
  const moduleUrl = `${pathToFileURL(filePath).href}?t=${Date.now()}`;
  return (await import(/* @vite-ignore */ moduleUrl)) as Record<string, unknown>;
}

function shouldTranspileTsContentConfig(configPath: string, error: unknown): boolean {
  const ext = path.extname(configPath);
  if (ext !== ".ts" && ext !== ".tsx") {
    return false;
  }

  const code =
    typeof error === "object" &&
    error !== null &&
    "code" in error &&
    typeof (error as { code?: unknown }).code === "string"
      ? (error as { code: string }).code
      : "";
  return code === "ERR_UNKNOWN_FILE_EXTENSION";
}

async function transpileTsContentConfig(configPath: string): Promise<string> {
  let typescript: typeof import("typescript");
  try {
    typescript = (await import("typescript")) as typeof import("typescript");
  } catch {
    throw new Error(
      `Failed to load "${configPath}". TypeScript content configs require the "typescript" package to be installed.`
    );
  }

  const source = await fsp.readFile(configPath, "utf-8");
  const transpiled = typescript.transpileModule(source, {
    fileName: configPath,
    compilerOptions: {
      target: typescript.ScriptTarget.ES2020,
      module: typescript.ModuleKind.ESNext,
      moduleResolution: typescript.ModuleResolutionKind.Bundler,
      jsx: typescript.JsxEmit.Preserve,
      esModuleInterop: true,
    },
  });

  const fileName = `.neutron-content-config-${process.pid}-${Date.now()}-${Math.random()
    .toString(36)
    .slice(2)}.mjs`;
  const transpiledPath = path.join(path.dirname(configPath), fileName);
  await fsp.writeFile(transpiledPath, transpiled.outputText, "utf-8");
  return transpiledPath;
}

async function resolveContentConfigPath(rootDir: string): Promise<string | null> {
  for (const candidate of CONTENT_CONFIG_CANDIDATES) {
    const fullPath = path.join(rootDir, candidate);
    if (fs.existsSync(fullPath)) {
      return fullPath;
    }
  }
  return null;
}

async function loadManifestStore(rootDir: string): Promise<CollectionStore | null> {
  const manifestPath = path.join(rootDir, "dist", CONTENT_MANIFEST_DIST_NAME);
  if (!fs.existsSync(manifestPath)) {
    return null;
  }

  const raw = await fsp.readFile(manifestPath, "utf-8");
  const parsed = JSON.parse(raw) as {
    collections?: Record<string, Array<SerializedCollectionEntry>>;
  };
  if (!parsed.collections || typeof parsed.collections !== "object") {
    return null;
  }

  const collections: Record<string, Array<CollectionEntry<unknown>>> = {};
  for (const [collectionName, entries] of Object.entries(parsed.collections)) {
    collections[collectionName] = (entries || []).map((entry) =>
      createEntry({
        id: entry.id,
        slug: entry.slug,
        collection: collectionName,
        filePath: entry.filePath,
        body: entry.body,
        html: entry.html,
        data: entry.data,
        sourceType: entry.sourceType ?? "data",
        sanitize: entry.sanitize,
      })
    );
  }

  return {
    collections,
    generatedTypes: "/* generated from manifest */\n",
  };
}

async function readCollectionEntries(
  rootDir: string,
  collectionName: string,
  definition: CollectionDefinition<unknown>,
  markdownConfig?: NeutronMarkdownConfig
): Promise<Array<CollectionEntry<unknown>>> {
  validateLiveCollection(definition);
  if (definition.live) {
    const rows = await definition.loader!();
    if (!Array.isArray(rows)) throw new TypeError(`Live collection "${collectionName}" loader must return an array`);
    const ids = new Set<string>();
    return rows.map((row, index) => {
      const data = definition.schema.parse(row);
      const id = data && typeof data === "object" ? (data as { id?: unknown }).id : undefined;
      if (typeof id !== "string" || !id || ids.has(id)) throw new TypeError(`Live collection "${collectionName}" row ${index} requires a unique nonempty schema-validated string id`);
      ids.add(id);
      return createEntry({ id: `${collectionName}/${id}`, slug: id, collection: collectionName,
        filePath: "", body: "", html: "", data, sourceType: "data", sanitize: definition.sanitize });
    });
  }
  const collectionDir = path.join(rootDir, "src", "content", collectionName);
  if (!fs.existsSync(collectionDir)) {
    return [];
  }

  const files = await collectCollectionFiles(collectionDir);
  const entries: Array<CollectionEntry<unknown>> = [];

  for (const relativeFilePath of files) {
    const ext = path.extname(relativeFilePath).toLowerCase();
    const filePath = path.join(collectionDir, relativeFilePath);
    if (definition.sanitize && ext === ".mdx") throw new Error("Untrusted MDX is not supported: sanitize:true requires Markdown or data, because MDX executes JavaScript.");
    const raw = await fsp.readFile(filePath, "utf-8");
    const slug = relativeFilePath
      .slice(0, -ext.length)
      .split(path.sep)
      .join("/");
    const id = `${collectionName}/${slug}`;

    if (definition.type === "data") {
      try {
        const parsedData = parseDataFile(raw, ext);
        const data = definition.schema.parse(parsedData);
        entries.push(createEntry({
          id,
          slug,
          collection: collectionName,
          filePath,
          body: raw,
          html: "",
          data,
          sourceType: "data",
        }));
      } catch (error) {
        throw withCollectionContext(
          collectionName,
          relativeFilePath,
          `Failed to parse or validate data entry`,
          error
        );
      }
      continue;
    }

    // HTML passthrough — no compilation, just frontmatter extraction
    if (ext === ".html" || ext === ".htm") {
      try {
        const parsed = await frontmatter(raw);
        const data = definition.schema.parse(parsed.data);
        entries.push(createEntry({
          id,
          slug,
          collection: collectionName,
          filePath,
          body: parsed.content,
          html: parsed.content,
          data,
          sourceType: "html",
          sanitize: definition.sanitize,
        }));
      } catch (error) {
        throw withCollectionContext(
          collectionName,
          relativeFilePath,
          `Failed to parse or validate HTML content entry`,
          error
        );
      }
      continue;
    }

    try {
      const parsed = await frontmatter(raw);
      const data = definition.schema.parse(parsed.data);
      const sourceType = ext === ".mdx" ? "mdx" : "markdown";

      // Lazy rendering. Rendering every entry's body through KaTeX/Shiki/MDX at
      // load time and pinning the resulting HTML in the content-store cache for
      // the whole build is what pushed large content sets (thousands of entries)
      // past the V8 heap limit — the rendered HTML for the entire collection sat
      // in memory even though listing pages only read frontmatter and each page
      // renders its own body exactly once. Defer rendering into render() so the
      // HTML is produced on demand and collected by GC after each page is
      // written. The closure captures the already-retained body string, so it
      // adds no per-entry memory.
      //
      // Frontmatter parsing and schema validation stay eager (above), so malformed
      // frontmatter still fails fast at load. Only body *rendering* defers — its
      // errors (e.g. MDX compile failures) now surface when render() is called,
      // wrapped in the same collection context as before so messages are identical.
      const cacheKey = renderCacheKey(sourceType, parsed.content);
      // Known, deliberate limitation: no in-flight de-duplication. If several
      // requests for the same uncached body arrive concurrently (SSR cold
      // cache), each misses and compiles before the first populates the cache —
      // a brief double-compile, not a correctness issue (the output is
      // identical), self-healing once the entry lands. A static build renders
      // sequentially and never hits this. De-duping would require tracking an
      // in-flight Promise per key; left out as not worth the extra state for a
      // transient cold-start cost.
      const lazyMarkup = async (): Promise<RenderedMarkup> => {
        const cached = getCachedMarkup(cacheKey);
        if (cached) return cached;
        try {
          renderCacheMisses++;
          const rendered = await renderMarkup(
            parsed.content,
            sourceType,
            relativeFilePath,
            markdownConfig
          );
          setCachedMarkup(cacheKey, rendered);
          return rendered;
        } catch (error) {
          throw withCollectionContext(
            collectionName,
            relativeFilePath,
            `Failed to render content entry`,
            error
          );
        }
      };

      entries.push(createEntry({
        id,
        slug,
        collection: collectionName,
        filePath,
        body: parsed.content,
        html: "",
        data,
        sourceType,
        sanitize: definition.sanitize,
        lazyMarkup,
      }));
    } catch (error) {
      throw withCollectionContext(
        collectionName,
        relativeFilePath,
        `Failed to parse, validate, or render content entry`,
        error
      );
    }
  }

  return entries;
}

async function collectCollectionFiles(collectionDir: string): Promise<string[]> {
  const files: string[] = [];
  const stack = [collectionDir];

  while (stack.length > 0) {
    const current = stack.pop();
    if (!current) continue;
    const dirEntries = await fsp.readdir(current, { withFileTypes: true });
    for (const entry of dirEntries) {
      const fullPath = path.join(current, entry.name);
      if (entry.isDirectory()) {
        stack.push(fullPath);
        continue;
      }
      const ext = path.extname(entry.name).toLowerCase();
      if (!COLLECTION_FILE_EXTENSIONS.has(ext)) {
        continue;
      }
      files.push(path.relative(collectionDir, fullPath));
    }
  }

  files.sort((a, b) => a.localeCompare(b));
  return files;
}

function createEntry(input: {
  id: string;
  slug: string;
  collection: string;
  filePath: string;
  body: string;
  html: string;
  data: unknown;
  sourceType: "markdown" | "mdx" | "html" | "data";
  sanitize?: boolean;
  renderFactory?: () => Promise<{ Content: preact.FunctionComponent<any> }>;
  // Defers body rendering (markdown/MDX) until render() is first called, so the
  // rendered HTML is not held in the content-store cache for every entry. See
  // readCollectionEntries.
  lazyMarkup?: () => Promise<{
    html: string;
    renderFactory?: () => Promise<{ Content: preact.FunctionComponent<any> }>;
  }>;
}): CollectionEntry<unknown> {
  const fallbackRender = async () => {
    // Local content files are trusted authored content and rendered faithfully.
    // When the collection is marked `sanitize: true` (untrusted source), run the
    // real parser-based sanitizer first. There is no regex fallback — a regex
    // cannot safely sanitize HTML.
    const html = input.sanitize ? await sanitizeHtml(input.html) : input.html;
    return {
      Content: () => h("div", { dangerouslySetInnerHTML: { __html: html } }),
    };
  };

  // Render the body on demand. The result is intentionally NOT memoized onto the
  // (long-lived, cached) entry: a static build renders each page once, so caching
  // would simply re-accumulate the whole collection's HTML in memory — the exact
  // problem lazy rendering exists to avoid.
  const lazyRender = input.lazyMarkup
    ? async () => {
        const rendered = await input.lazyMarkup!();
        if (rendered.renderFactory && !input.sanitize) {
          return rendered.renderFactory();
        }
        const html = input.sanitize ? await sanitizeHtml(rendered.html) : rendered.html;
        return {
          Content: () => h("div", { dangerouslySetInnerHTML: { __html: html } }),
        };
      }
    : undefined;

  const { renderFactory, lazyMarkup, ...rest } = input;
  const entry = rest as CollectionEntry<unknown>;
  // Expose the lazy renderer non-enumerably so serialization (manifest writes)
  // can materialize the HTML for entries that were never rendered during build.
  if (lazyMarkup) {
    Object.defineProperty(entry, '__lazyMarkup', {
      value: lazyMarkup,
      writable: false,
      enumerable: false,
      configurable: false,
    });
  }
  Object.defineProperty(entry, 'render', {
    value: (!input.sanitize && renderFactory) || lazyRender || fallbackRender,
    writable: false,
    enumerable: false,
    configurable: false,
  });
  return entry;
}

function parseDataFile(raw: string, ext: string): unknown {
  let parsed: unknown;

  if (ext === ".json") {
    parsed = JSON.parse(raw);
  } else if (ext === ".yaml" || ext === ".yml") {
    // SECURITY: Use safe YAML parsing options to prevent attacks
    // - merge: false - Prevents YAML merge key attacks (<<: *anchor)
    // - schema: 'core' - Restricts to JSON-compatible types, blocks custom types
    parsed = YAML.parse(raw, { merge: false, schema: 'core' });
  } else {
    throw new Error(
      `Unsupported data file extension "${ext}". Use .json, .yaml, or .yml for data collections.`
    );
  }

  // SECURITY: Validate against prototype pollution
  if (hasPrototypePollution(parsed)) {
    throw new Error(
      `Data file contains potentially malicious prototype pollution properties (__proto__, constructor, prototype)`
    );
  }

  return parsed;
}

async function renderMarkup(
  source: string,
  sourceType: "markdown" | "mdx",
  filePathForErrors?: string,
  markdownConfig?: NeutronMarkdownConfig
): Promise<{
  html: string;
  renderFactory?: () => Promise<{ Content: preact.FunctionComponent<any> }>;
}> {
  if (sourceType === "mdx") {
    const compiled = await compileMdx(source, filePathForErrors, markdownConfig);
    return {
      html: compiled.html,
      renderFactory: compiled.renderFactory,
    };
  }

  const markedInstance = new Marked();
  // Heading IDs, generated with the exact slugify() extractToc() already uses
  // to build each page's "on this page" nav — without this, the TOC sidebar
  // links to #anchors that don't exist on any element and silently no-op.
  // Scoped per parse call (not module-level) so duplicate heading text across
  // unrelated documents can't leak a shared counter.
  const seenSlugs = new Map<string, number>();
  markedInstance.use({
    renderer: {
      heading({ tokens, depth }) {
        const text = this.parser.parseInline(tokens);
        const plain = text.replace(/<[^>]*>/g, "");
        const base = slugify(plain);
        const count = seenSlugs.get(base) ?? 0;
        seenSlugs.set(base, count + 1);
        const slug = count === 0 ? base : `${base}-${count}`;
        return `<h${depth} id="${slug}">${text}</h${depth}>\n`;
      },
    },
  });
  // Syntax highlighting via Shiki. Highlighting runs in the extension's async
  // walkTokens hook (Marked v15 renderers are sync-only), and degrades to plain
  // escaped <pre><code> when the optional `shiki` peer dependency is absent.
  // Enabled by default; opt out with `syntaxHighlight: false`.
  const syntaxHighlight =
    markdownConfig?.syntaxHighlight ?? activeMarkdownConfig?.syntaxHighlight;
  if (syntaxHighlight !== false) {
    markedInstance.use(markedShikiExtension(syntaxHighlight?.theme ?? "github-dark"));
  }
  // Apply user-supplied marked extensions (KaTeX, directive, custom tokens).
  // Each entry is forwarded directly to Marked.use(). Wired here so plain
  // `.md` content gets the same plugin opportunity that MDX has via
  // remark/rehype.
  const extList = markdownConfig?.markedExtensions ?? activeMarkdownConfig?.markedExtensions;
  if (extList?.length) {
    for (const ext of extList) {
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      markedInstance.use(ext as any);
    }
  }

  const html = await markedInstance.parse(source);
  return { html: typeof html === "string" ? html : String(html) };
}

// Rehype plugin: give every MDX heading an `id` using the exact same slugify()
// the TOC (extractToc) uses to build "on this page" links — without a matching
// id on the heading element those anchor links silently no-op. Dedups repeated
// heading text within a document (slug, slug-1, slug-2, ...) with the same
// scheme as the Marked path in renderMarkup(), so the plain-Markdown and MDX
// renderers produce identical ids for equivalent headings. Reuses slugify from
// toc.ts deliberately (not rehype-slug/github-slugger, which slugifies
// differently) to keep the two paths consistent.
function rehypeHeadingIds() {
  return (tree: unknown): void => {
    const seen = new Map<string, number>();
    const walk = (node: any): void => {
      if (
        node &&
        node.type === "element" &&
        typeof node.tagName === "string" &&
        /^h[1-6]$/.test(node.tagName)
      ) {
        node.properties = node.properties ?? {};
        if (node.properties.id == null) {
          const base = slugify(hastText(node));
          if (base) {
            const count = seen.get(base) ?? 0;
            seen.set(base, count + 1);
            node.properties.id = count === 0 ? base : `${base}-${count}`;
          }
        }
      }
      if (node && Array.isArray(node.children)) {
        for (const child of node.children) walk(child);
      }
    };
    walk(tree);
  };
}

// Concatenate the visible text of a hast node (heading text for slugifying).
function hastText(node: any): string {
  if (!node) return "";
  if (node.type === "text") return typeof node.value === "string" ? node.value : "";
  if (Array.isArray(node.children)) return node.children.map(hastText).join("");
  return "";
}

async function compileMdx(
  source: string,
  filePathForErrors?: string,
  markdownConfig?: NeutronMarkdownConfig
): Promise<{
  html: string;
  renderFactory: () => Promise<{ Content: preact.FunctionComponent<any> }>;
}> {
  let evaluated: { default?: preact.FunctionComponent<any> };
  try {
    const mdxOptions: Record<string, unknown> = {
      ...preactJsxRuntime,
      format: "mdx",
      development: false,
    };
    if (markdownConfig?.remarkPlugins?.length) {
      mdxOptions.remarkPlugins = markdownConfig.remarkPlugins;
    }
    // Always assign slugified heading ids (matching the Marked path), then run
    // any user-supplied rehype plugins after, so consuming sites get working
    // TOC anchors without opting in.
    mdxOptions.rehypePlugins = [
      rehypeHeadingIds,
      ...(markdownConfig?.rehypePlugins ?? []),
    ];
    const { evaluate } = await import("@mdx-js/mdx");
    evaluated = (await evaluate(source, mdxOptions as any)) as { default?: preact.FunctionComponent<any> };
  } catch (error) {
    const location =
      typeof filePathForErrors === "string" && filePathForErrors.length > 0
        ? ` in "${filePathForErrors}"`
        : "";
    throw new Error(
      `MDX compilation failed${location}: ${toErrorMessage(error)}`
    );
  }

  const Content = evaluated.default || (() => h("div", null, ""));
  let html = "";
  try {
    html = renderToString(h(Content, {}));
  } catch (error) {
    const location =
      typeof filePathForErrors === "string" && filePathForErrors.length > 0
        ? ` in "${filePathForErrors}"`
        : "";
    throw new Error(`MDX render failed${location}: ${toErrorMessage(error)}`);
  }

  return {
    html,
    renderFactory: async () => ({ Content }),
  };
}

function withCollectionContext(
  collectionName: string,
  relativeFilePath: string,
  summary: string,
  error: unknown
): Error {
  return new Error(
    `[content:${collectionName}] ${summary} for "${relativeFilePath}": ${toErrorMessage(error)}`
  );
}

function toErrorMessage(error: unknown): string {
  if (error instanceof Error) {
    return error.message;
  }
  return String(error);
}

// The fingerprint walk stats the config plus every content file. Without a
// memo, every getCollection() call — i.e. every SSR request — re-ran it:
// O(N) stat() syscalls per request on large collections. Memoized per root
// for a short window: change detection still happens within the TTL, and a
// genuine reload (force) does not consult the store cache anyway.
const FINGERPRINT_MEMO_TTL_MS = 1_000;
const fingerprintMemo = new Map<string, { value: string; expiresAt: number }>();

async function computeContentFingerprint(rootDir: string): Promise<string> {
  const cached = fingerprintMemo.get(rootDir);
  if (cached && cached.expiresAt > Date.now()) {
    return cached.value;
  }
  const value = await walkContentFingerprint(rootDir);
  fingerprintMemo.set(rootDir, {
    value,
    expiresAt: Date.now() + FINGERPRINT_MEMO_TTL_MS,
  });
  return value;
}

async function walkContentFingerprint(rootDir: string): Promise<string> {
  const parts: string[] = [];
  const configPath = await resolveContentConfigPath(rootDir);
  if (configPath && fs.existsSync(configPath)) {
    const stat = await fsp.stat(configPath);
    parts.push(`${configPath}:${stat.mtimeMs}:${stat.size}`);
  }

  const contentDir = path.join(rootDir, "src", "content");
  if (!fs.existsSync(contentDir)) {
    return parts.join("|");
  }

  const stack = [contentDir];
  while (stack.length > 0) {
    const current = stack.pop();
    if (!current) continue;
    const entries = await fsp.readdir(current, { withFileTypes: true });
    for (const entry of entries) {
      const fullPath = path.join(current, entry.name);
      if (entry.isDirectory()) {
        stack.push(fullPath);
        continue;
      }
      const ext = path.extname(entry.name).toLowerCase();
      if (!COLLECTION_FILE_EXTENSIONS.has(ext)) {
        continue;
      }
      const stat = await fsp.stat(fullPath);
      parts.push(`${fullPath}:${stat.mtimeMs}:${stat.size}`);
    }
  }

  return parts.sort().join("|");
}

function generateCollectionTypes(config: CollectionConfigMap): string {
  const lines: string[] = [];
  lines.push("// Auto-generated by Neutron. Do not edit.");
  lines.push('declare module "@neutron-build/core/content" {');
  lines.push("  interface ContentCollectionMap {");
  for (const [name, definition] of Object.entries(config)) {
    lines.push(`    "${name}": ${schemaToTs(definition.schema)};`);
  }
  lines.push("  }");
  lines.push("}");
  lines.push("");
  // `export {}` makes this file a module so the `declare module` block augments
  // (merges into) the real ContentCollectionMap instead of shadowing it.
  lines.push("export {};");
  lines.push("");
  return lines.join("\n");
}

async function toSerializableCollections(
  collections: Record<string, Array<CollectionEntry<unknown>>>
): Promise<Record<string, Array<SerializedCollectionEntry>>> {
  const result: Record<string, Array<SerializedCollectionEntry>> = {};
  for (const [name, entries] of Object.entries(collections)) {
    const serialized: SerializedCollectionEntry[] = [];
    for (const entry of entries) {
      // Lazily-rendered entries carry an empty html field until first render.
      // Materialize it here so a written manifest is self-contained.
      let html = entry.html;
      const lazyMarkup = (entry as { __lazyMarkup?: () => Promise<{ html: string }> }).__lazyMarkup;
      if (!html && typeof lazyMarkup === "function") {
        html = (await lazyMarkup()).html;
      }
      serialized.push({
        id: entry.id,
        slug: entry.slug,
        collection: entry.collection,
        body: entry.body,
        html,
        data: entry.data,
        filePath: entry.filePath,
        sourceType: entry.sourceType,
        sanitize: entry.sanitize,
      });
    }
    result[name] = serialized;
  }
  return result;
}

function schemaToTs(input: z.core.$ZodType): string {
  const schema = input as z.core.$ZodTypes;
  const def = schema._zod.def;
  switch (def.type) {
    case "string":
      return "string";
    case "number":
      return "number";
    case "boolean":
      return "boolean";
    case "date":
      return "Date";
    case "array":
      return `${schemaToTs(def.element)}[]`;
    case "optional":
      return `${schemaToTs(def.innerType)} | undefined`;
    case "nullable":
      return `${schemaToTs(def.innerType)} | null`;
    case "default":
      return schemaToTs(def.innerType);
    case "pipe":
      // .transform() pipes into a transform (type the input); z.preprocess()
      // pipes out of one (type the schema it feeds).
      return schemaToTs((def.in as z.core.$ZodTypes)._zod.def.type === "transform" ? def.out : def.in);
    case "enum":
      return Object.values(def.entries)
        .map((v) => (typeof v === "string" ? JSON.stringify(v) : String(v)))
        .join(" | ");
    case "literal":
      return def.values.map((v) => (typeof v === "string" ? JSON.stringify(v) : String(v))).join(" | ");
    case "union":
      return def.options.map((o) => schemaToTs(o)).join(" | ");
    case "object": {
      const props = Object.entries(def.shape).map(([key, field]) => {
        const fieldDef = (field as z.core.$ZodTypes)._zod.def;
        if (fieldDef.type === "optional") {
          return `${JSON.stringify(key)}?: ${schemaToTs(fieldDef.innerType)};`;
        }
        return `${JSON.stringify(key)}: ${schemaToTs(field)};`;
      });
      return `{ ${props.join(" ")} }`;
    }
  }
  return "unknown";
}
