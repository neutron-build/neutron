import * as fs from "node:fs";
import * as path from "node:path";
import { promisify } from "node:util";
import * as zlib from "node:zlib";
import { getMimeType } from "hono/utils/mime";
import { isCompressibleContentType } from "../server/compression.js";

/**
 * Build-time `.br` / `.gz` siblings for text outputs. `neutron-ts build`
 * writes them for client assets and prerendered HTML, which the production
 * server then sends as-is instead of compressing per request; the static
 * adapter writes them for hosts that serve precompressed files.
 */

/** Below this, `neutron-ts build` leaves a file uncompressed. */
export const PRECOMPRESS_MIN_BYTES = 1024;

/** Above this, brotli drops from quality 11 to 9 (~10x faster, ~2-4% larger). */
export const PRECOMPRESS_BROTLI_MAX_QUALITY_BYTES = 1_048_576;

/** Compression jobs in flight at once: libuv's default threadpool size. */
const CONCURRENCY = 4;

// Extensions the server's MIME table (hono) does not know, but which carry
// compressible text.
const EXTRA_PRECOMPRESSIBLE_EXTENSIONS = new Set([".cjs"]);

const brotliCompress = promisify(zlib.brotliCompress);
const gzip = promisify(zlib.gzip);

/**
 * Whether a file gets precompressed siblings: the same rule the server's
 * dynamic compression applies to the Content-Type it would send the file
 * with, so text, `.wasm` and `.glb` qualify while already-compressed formats
 * (png, jpeg, webp, woff2, ...) do not.
 */
export function isPrecompressibleFile(filePath: string): boolean {
  if (EXTRA_PRECOMPRESSIBLE_EXTENSIONS.has(path.extname(filePath).toLowerCase())) return true;
  const type = getMimeType(filePath);
  return type !== undefined && isCompressibleContentType(type);
}

/** Brotli quality for a source of `size` bytes. */
export function brotliQualityFor(size: number): number {
  return size > PRECOMPRESS_BROTLI_MAX_QUALITY_BYTES ? 9 : 11;
}

export interface PrecompressSummary {
  files: number;
  gzipBytesSaved: number;
  brotliBytesSaved: number;
  /** Wall-clock time of the whole pass. */
  durationMs: number;
}

export interface PrecompressOptions {
  minBytes?: number;
  /** Skip an entry, given its path relative to the root (posix separators). */
  skip?: (relativePath: string, isDirectory: boolean) => boolean;
}

interface Job {
  target: string;
  source: Buffer;
  sourceMtimeMs: number;
  encoding: "br" | "gzip";
}

/**
 * Write `<file>.br` and `<file>.gz` (level 9) next to every precompressible
 * file under `rootDir` of at least `minBytes`. Brotli runs at quality 11, or
 * 9 above 1 MiB where 11 costs seconds per file. Brotli and gzip run as
 * separate jobs on the zlib threadpool, a few at a time. A sibling is only
 * written when it is smaller than the source, and one already newer than its
 * source is kept, so a second pass over the same output is cheap.
 */
export async function precompressDirectory(
  rootDir: string,
  options: PrecompressOptions = {}
): Promise<PrecompressSummary> {
  const started = performance.now();
  const minBytes = options.minBytes ?? PRECOMPRESS_MIN_BYTES;
  const summary: PrecompressSummary = { files: 0, gzipBytesSaved: 0, brotliBytesSaved: 0, durationMs: 0 };
  if (!fs.existsSync(rootDir)) return summary;

  const files: { fullPath: string; size: number; mtimeMs: number }[] = [];
  const pending = [rootDir];
  while (pending.length > 0) {
    const dir = pending.pop()!;
    for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      const fullPath = path.join(dir, entry.name);
      const relativePath = path.relative(rootDir, fullPath).split(path.sep).join("/");
      if (entry.isDirectory()) {
        if (!options.skip?.(relativePath, true)) pending.push(fullPath);
        continue;
      }
      if (!entry.isFile() || !isPrecompressibleFile(entry.name) || options.skip?.(relativePath, false)) {
        continue;
      }
      const stat = fs.statSync(fullPath);
      if (stat.size < minBytes) continue;
      files.push({ fullPath, size: stat.size, mtimeMs: stat.mtimeMs });
    }
  }
  summary.files = files.length;

  // Largest first, so a big .wasm does not start last and stretch the tail.
  files.sort((a, b) => b.size - a.size);

  // Sources are read lazily by the jobs; each file's buffer is shared by its
  // two jobs and released once both are done.
  const sources = new Map<string, Promise<Buffer>>();
  const jobs: (Omit<Job, "source"> & { load: () => Promise<Buffer> })[] = [];
  for (const file of files) {
    const load = () => {
      let source = sources.get(file.fullPath);
      if (!source) {
        source = fs.promises.readFile(file.fullPath);
        sources.set(file.fullPath, source);
      }
      return source;
    };
    jobs.push({ target: `${file.fullPath}.br`, sourceMtimeMs: file.mtimeMs, encoding: "br", load });
    jobs.push({ target: `${file.fullPath}.gz`, sourceMtimeMs: file.mtimeMs, encoding: "gzip", load });
  }

  const remaining = new Map<string, number>(files.map(file => [file.fullPath, 2]));
  let next = 0;
  const worker = async () => {
    while (next < jobs.length) {
      const job = jobs[next++];
      const sourcePath = job.target.slice(0, -3);
      try {
        const saved = await writeSibling({ ...job, source: await job.load() });
        if (job.encoding === "br") summary.brotliBytesSaved += saved;
        else summary.gzipBytesSaved += saved;
      } finally {
        const left = remaining.get(sourcePath)! - 1;
        remaining.set(sourcePath, left);
        if (left === 0) sources.delete(sourcePath);
      }
    }
  };
  await Promise.all(Array.from({ length: Math.min(CONCURRENCY, jobs.length) }, worker));

  summary.durationMs = performance.now() - started;
  return summary;
}

/**
 * zlib stamps the gzip header's OS byte (RFC 1952 offset 9) with the build
 * host's platform: 3 on Linux, 19 on macOS, so the same input gave different
 * `.gz` bytes on different machines. Pin it to 3 (Unix) so a reproducible
 * build is reproducible across hosts. The header's MTIME is already 0 and the
 * byte is informational only; no decoder reads it.
 */
function withUnixGzipOs(gz: Buffer): Buffer {
  if (gz.length > 9) gz[9] = 3;
  return gz;
}

async function writeSibling(job: Job): Promise<number> {
  const { target, source } = job;
  try {
    const existing = await fs.promises.stat(target);
    if (existing.mtimeMs >= job.sourceMtimeMs) return Math.max(0, source.length - existing.size);
  } catch {
    // No sibling yet.
  }
  const compressed =
    job.encoding === "br"
      ? await brotliCompress(source, {
          params: {
            [zlib.constants.BROTLI_PARAM_QUALITY]: brotliQualityFor(source.length),
            [zlib.constants.BROTLI_PARAM_SIZE_HINT]: source.length,
          },
        })
      : withUnixGzipOs(await gzip(source, { level: 9 }));
  if (compressed.length >= source.length) {
    // A stale sibling from an earlier build must not outlive its source.
    await fs.promises.rm(target, { force: true });
    return 0;
  }
  await fs.promises.writeFile(target, compressed);
  return source.length - compressed.length;
}

/**
 * Precompress what the production server sends from a `neutron-ts build`
 * output: client assets, public files and prerendered HTML. The server
 * bundle (`server/`), dependency trees and dot-prefixed build metadata are
 * never served, so they are left alone.
 */
export function precompressBuildOutput(distDir: string): Promise<PrecompressSummary> {
  return precompressDirectory(distDir, {
    skip: (relativePath, isDirectory) => {
      const name = relativePath.slice(relativePath.lastIndexOf("/") + 1);
      if (name.startsWith(".")) return true;
      if (isDirectory) return relativePath === "server" || name === "node_modules";
      return false;
    },
  });
}
