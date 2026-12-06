import * as crypto from "node:crypto";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { brotliDecompressSync, gunzipSync } from "node:zlib";
import { afterEach, describe, expect, it, vi } from "vitest";

// Records the brotli quality each source size was compressed at.
const brotliQualities = vi.hoisted(() => new Map<number, number>());
vi.mock("node:zlib", async importOriginal => {
  const actual = await importOriginal<typeof import("node:zlib")>();
  const brotliCompress = (
    input: Buffer,
    options: import("node:zlib").BrotliOptions,
    callback: import("node:zlib").CompressCallback
  ) => {
    const quality = options.params?.[actual.constants.BROTLI_PARAM_QUALITY];
    if (typeof quality === "number") brotliQualities.set(input.length, quality);
    return actual.brotliCompress(input, options, callback);
  };
  return { ...actual, brotliCompress, default: { ...actual, brotliCompress } };
});
import {
  brotliQualityFor,
  isPrecompressibleFile,
  precompressBuildOutput,
  precompressDirectory,
} from "./precompress.js";

let dir = "";
afterEach(() => {
  brotliQualities.clear();
  if (dir) fs.rmSync(dir, { recursive: true, force: true });
  dir = "";
});

function write(relative: string, content: string | Buffer): string {
  const file = path.join(dir, relative);
  fs.mkdirSync(path.dirname(file), { recursive: true });
  fs.writeFileSync(file, content);
  return file;
}

const big = (label: string) => `<p>${label}</p>`.repeat(400);

describe("precompressBuildOutput", () => {
  it("writes br + gz siblings for served text outputs only", async () => {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), "neutron-precompress-"));
    const html = write("about/index.html", big("about"));
    const js = write("assets/app-abc.js", `console.log(${JSON.stringify(big("js"))});`);
    write("assets/tiny.css", "a{}");
    write("assets/logo.png", Buffer.alloc(4096, 1));
    write("server/start/entry.js", big("server"));
    write(".vite/manifest.json", JSON.stringify({ a: big("manifest") }));
    write("assets/node_modules/x.js", big("dep"));

    const pending = precompressBuildOutput(dir);
    expect(pending).toBeInstanceOf(Promise);
    const summary = await pending;
    expect(summary.files).toBe(2);
    expect(summary.durationMs).toBeGreaterThanOrEqual(0);
    expect(summary.brotliBytesSaved).toBeGreaterThan(0);
    expect(summary.gzipBytesSaved).toBeGreaterThan(0);

    for (const file of [html, js]) {
      const source = fs.readFileSync(file);
      expect(brotliDecompressSync(fs.readFileSync(`${file}.br`)).equals(source)).toBe(true);
      expect(gunzipSync(fs.readFileSync(`${file}.gz`)).equals(source)).toBe(true);
    }
    for (const skipped of [
      "assets/tiny.css",
      "assets/logo.png",
      "server/start/entry.js",
      ".vite/manifest.json",
      "assets/node_modules/x.js",
    ]) {
      expect(fs.existsSync(path.join(dir, `${skipped}.br`)), skipped).toBe(false);
      expect(fs.existsSync(path.join(dir, `${skipped}.gz`)), skipped).toBe(false);
    }
  });

  it("keeps current siblings and replaces stale ones", async () => {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), "neutron-precompress-"));
    const html = write("index.html", big("v1"));
    await precompressBuildOutput(dir);
    const firstMtime = fs.statSync(`${html}.br`).mtimeMs;

    await precompressBuildOutput(dir);
    expect(fs.statSync(`${html}.br`).mtimeMs).toBe(firstMtime);

    const future = new Date(Date.now() + 5_000);
    fs.writeFileSync(html, big("v2"));
    fs.utimesSync(html, future, future);
    await precompressBuildOutput(dir);
    expect(brotliDecompressSync(fs.readFileSync(`${html}.br`)).toString()).toBe(big("v2"));
  });

  it("precompresses .wasm and .glb, skips already-compressed formats", async () => {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), "neutron-precompress-"));
    const wasm = write("assets/app.wasm", Buffer.alloc(8192, 7));
    const glb = write("models/car.glb", Buffer.alloc(8192, 3));
    for (const name of ["a.png", "a.jpg", "a.webp", "a.woff2", "a.avif", "a.mp4"]) {
      write(`assets/${name}`, Buffer.alloc(8192, 1));
    }

    const summary = await precompressBuildOutput(dir);
    expect(summary.files).toBe(2);
    for (const file of [wasm, glb]) {
      expect(fs.existsSync(`${file}.br`), file).toBe(true);
      expect(fs.existsSync(`${file}.gz`), file).toBe(true);
    }
    for (const name of ["a.png", "a.jpg", "a.webp", "a.woff2", "a.avif", "a.mp4"]) {
      expect(fs.existsSync(path.join(dir, `assets/${name}.br`)), name).toBe(false);
      expect(fs.existsSync(path.join(dir, `assets/${name}.gz`)), name).toBe(false);
    }
  });

  it("matches the server's compressible content types", () => {
    for (const file of ["a.html", "a.js", "a.mjs", "a.cjs", "a.css", "a.json", "a.svg", "a.xml", "a.txt", "a.wasm", "a.glb"]) {
      expect(isPrecompressibleFile(file), file).toBe(true);
    }
    for (const file of ["a.png", "a.jpg", "a.webp", "a.woff2", "a.woff", "a.avif", "a.mp4", "a.zip", "a"]) {
      expect(isPrecompressibleFile(file), file).toBe(false);
    }
  });

  it("only writes siblings smaller than the source", async () => {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), "neutron-precompress-"));
    // Random bytes do not compress: both siblings would be larger.
    const js = write("assets/noise.js", crypto.randomBytes(4096));
    const summary = await precompressBuildOutput(dir);
    expect(summary.files).toBe(1);
    expect(summary.brotliBytesSaved).toBe(0);
    expect(summary.gzipBytesSaved).toBe(0);
    expect(fs.existsSync(`${js}.br`)).toBe(false);
    expect(fs.existsSync(`${js}.gz`)).toBe(false);
  });
});

describe("size-tiered brotli quality", () => {
  it("uses quality 11 up to 1 MiB and 9 above", () => {
    expect(brotliQualityFor(1024)).toBe(11);
    expect(brotliQualityFor(1_048_576)).toBe(11);
    expect(brotliQualityFor(1_048_577)).toBe(9);
    expect(brotliQualityFor(12_800_000)).toBe(9);
  });

  it("compresses each file at its tier's quality", async () => {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), "neutron-precompress-"));
    const small = write("small.js", `var a = ${JSON.stringify(big("s"))};`);
    const large = write("large.wasm", Buffer.alloc(1_048_576 + 1, 5));
    const exact = write("exact.wasm", Buffer.alloc(1_048_576, 6));
    const summary = await precompressDirectory(dir);
    expect(summary.files).toBe(3);
    expect(brotliQualities.get(fs.statSync(small).size)).toBe(11);
    expect(brotliQualities.get(fs.statSync(exact).size)).toBe(11);
    expect(brotliQualities.get(fs.statSync(large).size)).toBe(9);
    expect(brotliDecompressSync(fs.readFileSync(`${large}.br`)).length).toBe(1_048_577);
  });
});
