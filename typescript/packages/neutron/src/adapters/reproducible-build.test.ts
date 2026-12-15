import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { AdapterBuildContext, NeutronAdapter } from "./adapter.js";
import { adapterCloudflare } from "./cloudflare.js";
import { adapterDocker } from "./docker.js";
import { adapterNetlify } from "./netlify.js";
import { adapterNode } from "./node.js";
import { adapterStatic } from "./static.js";
import { adapterVercel } from "./vercel.js";
import { prepareContentCollections } from "../content/index.js";

/**
 * Reproducible builds: with SOURCE_DATE_EPOCH set, building the same input
 * twice, at different wall-clock times, produces a byte-identical output
 * directory. The comparison covers every file the build leaves behind, not
 * just the metadata that carries `generatedAt`, so precompressed siblings,
 * header files and object key order are pinned too.
 */

const EPOCH = "1700000000";
const EPOCH_ISO = "2023-11-14T22:13:20.000Z";

const tempDirs: string[] = [];
let savedEpoch: string | undefined;

beforeEach(() => {
  savedEpoch = process.env.SOURCE_DATE_EPOCH;
  vi.useFakeTimers({ toFake: ["Date"] });
});

afterEach(() => {
  vi.useRealTimers();
  if (savedEpoch === undefined) delete process.env.SOURCE_DATE_EPOCH;
  else process.env.SOURCE_DATE_EPOCH = savedEpoch;
  for (const dir of tempDirs.splice(0)) fs.rmSync(dir, { recursive: true, force: true });
});

function tempDir(): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "neutron-repro-"));
  tempDirs.push(dir);
  return dir;
}

/** Every file under `dir`, in sorted order, with its exact bytes. */
function snapshot(dir: string): Array<[string, string]> {
  const out: Array<[string, string]> = [];
  const walk = (current: string) => {
    for (const name of fs.readdirSync(current).sort()) {
      const full = path.join(current, name);
      if (fs.statSync(full).isDirectory()) walk(full);
      else out.push([path.relative(dir, full).split(path.sep).join("/"), fs.readFileSync(full).toString("base64")]);
    }
  };
  walk(dir);
  return out;
}

/** A small prerendered site: pages big enough to be precompressed, an asset. */
function writeSiteFixture(outDir: string): void {
  fs.rmSync(outDir, { recursive: true, force: true });
  fs.mkdirSync(path.join(outDir, "assets"), { recursive: true });
  fs.mkdirSync(path.join(outDir, "blog"), { recursive: true });
  fs.mkdirSync(path.join(outDir, "about"), { recursive: true });
  const page = (body: string) => `<!DOCTYPE html><html><body>${body}${" lorem ipsum".repeat(200)}</body></html>`;
  fs.writeFileSync(path.join(outDir, "index.html"), page("home"));
  fs.writeFileSync(path.join(outDir, "blog/index.html"), page("blog"));
  fs.writeFileSync(path.join(outDir, "about/index.html"), page("about"));
  fs.writeFileSync(path.join(outDir, "assets/app.js"), `export const value = "${"x".repeat(4000)}";\n`);
  fs.writeFileSync(
    path.join(outDir, ".neutron-static-headers.json"),
    JSON.stringify({ "/about": { "X-Test": "yes" }, "/": { "Cache-Control": "public, max-age=60" } })
  );
}

function context(outDir: string, app: boolean): AdapterBuildContext {
  return {
    rootDir: outDir,
    outDir,
    publicArtifacts: [],
    routes: app ? { total: 4, static: 3, app: 1 } : { total: 3, static: 3, app: 0 },
    log: () => {},
    ensureRuntimeBundle: async (target) => ({
      target,
      outDir: path.join(outDir, "server", target),
      entryPath: path.join(outDir, "server", target, "entry.js"),
      entryRelativePath: `server/${target}/entry.js`,
    }),
  };
}

const ADAPTERS: Array<{ name: string; make: () => NeutronAdapter; app: boolean; metadata: string }> = [
  { name: "static", make: () => adapterStatic(), app: false, metadata: ".neutron-adapter-static.json" },
  { name: "node", make: () => adapterNode(), app: true, metadata: ".neutron-adapter-node.json" },
  { name: "docker", make: () => adapterDocker(), app: true, metadata: ".neutron-adapter-docker.json" },
  { name: "vercel", make: () => adapterVercel(), app: true, metadata: ".neutron-adapter-vercel.json" },
  { name: "netlify", make: () => adapterNetlify(), app: true, metadata: ".neutron-adapter-netlify.json" },
  { name: "cloudflare pages", make: () => adapterCloudflare(), app: false, metadata: ".neutron-adapter-cloudflare.json" },
  {
    name: "cloudflare workers",
    make: () => adapterCloudflare({ mode: "workers", allowAppRoutes: true }),
    app: true,
    metadata: ".neutron-adapter-cloudflare.json",
  },
];

async function buildAt(when: string, adapter: () => NeutronAdapter, outDir: string, app: boolean) {
  vi.setSystemTime(new Date(when));
  writeSiteFixture(outDir);
  await adapter().adapt(context(outDir, app));
  return snapshot(outDir);
}

describe("reproducible builds (SOURCE_DATE_EPOCH)", () => {
  for (const { name, make, app, metadata } of ADAPTERS) {
    it(`${name}: two builds at different times are byte-identical`, async () => {
      process.env.SOURCE_DATE_EPOCH = EPOCH;
      const outDir = path.join(tempDir(), "site");

      const first = await buildAt("2030-01-01T00:00:00Z", make, outDir, app);
      const second = await buildAt("2031-06-15T12:34:56Z", make, outDir, app);

      expect(second).toEqual(first);
      const meta = JSON.parse(fs.readFileSync(path.join(outDir, metadata), "utf-8")) as { generatedAt: string };
      expect(meta.generatedAt).toBe(EPOCH_ISO);
    });
  }

  it("static: the policy file and precompressed siblings are covered", async () => {
    process.env.SOURCE_DATE_EPOCH = EPOCH;
    const outDir = path.join(tempDir(), "site");
    const files = (await buildAt("2030-01-01T00:00:00Z", () => adapterStatic(), outDir, false)).map(([f]) => f);
    expect(files).toContain(".neutron-static-policy.json");
    expect(files).toContain("index.html.gz");
    expect(files).toContain("assets/app.js.br");
    const policy = JSON.parse(fs.readFileSync(path.join(outDir, ".neutron-static-policy.json"), "utf-8")) as {
      generatedAt: string;
    };
    expect(policy.generatedAt).toBe(EPOCH_ISO);
    // gzip header: MTIME 0 and the OS byte pinned to Unix, whatever the host.
    const gz = fs.readFileSync(path.join(outDir, "index.html.gz"));
    expect([...gz.subarray(4, 8)]).toEqual([0, 0, 0, 0]);
    expect(gz[9]).toBe(3);
  });

  it("without SOURCE_DATE_EPOCH the metadata follows the clock (control)", async () => {
    delete process.env.SOURCE_DATE_EPOCH;
    const outDir = path.join(tempDir(), "site");
    const first = await buildAt("2030-01-01T00:00:00Z", () => adapterNode(), outDir, true);
    const second = await buildAt("2031-06-15T12:34:56Z", () => adapterNode(), outDir, true);
    expect(second).not.toEqual(first);
    const meta = JSON.parse(fs.readFileSync(path.join(outDir, ".neutron-adapter-node.json"), "utf-8")) as {
      generatedAt: string;
    };
    expect(meta.generatedAt).toBe("2031-06-15T12:34:56.000Z");
  });

  it("an invalid SOURCE_DATE_EPOCH fails the build before anything is written", () => {
    process.env.SOURCE_DATE_EPOCH = "yesterday";
    const outDir = path.join(tempDir(), "site");
    writeSiteFixture(outDir);
    const before = snapshot(outDir);
    expect(() => adapterStatic().adapt(context(outDir, false))).toThrow(/SOURCE_DATE_EPOCH/);
    expect(snapshot(outDir)).toEqual(before);
  });

  it("content manifest: two prepares at different times are byte-identical", async () => {
    process.env.SOURCE_DATE_EPOCH = EPOCH;
    const root = tempDir();
    fs.mkdirSync(path.join(root, "src", "content", "blog"), { recursive: true });
    fs.writeFileSync(
      path.join(root, "src", "content", "config.js"),
      `import { z } from "zod";\nexport const collections = { blog: { schema: z.object({ title: z.string() }) } };\n`
    );
    fs.writeFileSync(path.join(root, "src", "content", "blog", "b.md"), "---\ntitle: B\n---\n\n# B\n");
    fs.writeFileSync(path.join(root, "src", "content", "blog", "a.md"), "---\ntitle: A\n---\n\n# A\n");

    const prepare = async (when: string) => {
      vi.setSystemTime(new Date(when));
      fs.rmSync(path.join(root, "dist"), { recursive: true, force: true });
      await prepareContentCollections({ rootDir: root, writeTypes: false });
      return snapshot(path.join(root, "dist"));
    };
    const first = await prepare("2030-01-01T00:00:00Z");
    const second = await prepare("2031-06-15T12:34:56Z");

    expect(second).toEqual(first);
    const manifest = JSON.parse(fs.readFileSync(path.join(root, "dist", ".neutron-content.json"), "utf-8")) as {
      generatedAt: string;
    };
    expect(manifest.generatedAt).toBe(EPOCH_ISO);
  });
});
