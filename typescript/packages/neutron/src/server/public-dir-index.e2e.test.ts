import * as fs from "node:fs/promises";
import * as path from "node:path";
import * as net from "node:net";
import * as http from "node:http";
import { afterAll, describe, expect, it, vi } from "vitest";
import { createServer as createViteServer } from "vite";
import * as os from "node:os";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { createServer } from "./index.js";
import { adapterDocker } from "../adapters/docker.js";
import { neutronPlugin } from "../vite/plugin.js";
import { resolvePreactSsr, vitePreactAliases } from "../core/preact-ssr.js";

/**
 * Public directory indexes: a sub-app shipped as `public/room/index.html`
 * (plus its assets) answers `/room/`, and `/room` 308s there, ahead of a
 * `/:slug` page; a literal route at the directory's path wins instead. A
 * rewrite may target a public file. Route-rule headers (COOP/COEP) reach the
 * sub-app's files in `start` and in dev alike, and internal dist HTML
 * (dist/server/**) is never served as a page.
 */

const closers: Array<() => Promise<void>> = [];
const roots: string[] = [];

afterAll(async () => {
  await Promise.all(closers.map((close) => close()));
  for (const root of roots) {
    await fs.rm(root, { recursive: true, force: true });
  }
});

async function getFreePort(): Promise<number> {
  return await new Promise<number>((resolve, reject) => {
    const socket = net.createServer();
    socket.listen(0, "127.0.0.1", () => {
      const address = socket.address();
      if (!address || typeof address === "string") {
        reject(new Error("Failed to resolve test port"));
        return;
      }
      const { port } = address;
      socket.close((error) => (error ? reject(error) : resolve(port)));
    });
    socket.on("error", reject);
  });
}

const page = (text: string) => `
import { h } from "preact";
export const config = { mode: "app" };
export async function loader() { return { ok: true }; }
export default function Page() { return h("p", null, ${JSON.stringify(text)}); }
`;

const ROUTES: Record<string, string> = {
  "src/routes/[slug].tsx": page("slug-page"),
  "src/routes/arcade.tsx": page("arcade-route"),
};

const PUBLIC: Record<string, string> = {
  "room/index.html": "<!doctype html><html><body>room-app<script src=\"app.js\"></script></body></html>",
  "room/app.js": "console.log('room');\n",
  "arcade/index.html": "<!doctype html><html><body>arcade-public</body></html>",
};

const ISOLATION = {
  "Cross-Origin-Opener-Policy": "same-origin",
  "Cross-Origin-Embedder-Policy": "require-corp",
};

const RULES = {
  rewrites: [{ source: "/play/:path*", destination: "/room/index.html" }],
  headers: [
    { source: "/room/:path*", headers: ISOLATION },
    { source: "/play/:path*", headers: ISOLATION },
  ],
};

async function writeFiles(root: string, files: Record<string, string>): Promise<void> {
  for (const [file, body] of Object.entries(files)) {
    await fs.mkdir(path.dirname(path.join(root, file)), { recursive: true });
    await fs.writeFile(path.join(root, file), body, "utf-8");
  }
}

async function writeFixture(prefix: string): Promise<string> {
  // Inside the package dir so the Vite SSR runtime can resolve node_modules.
  const root = await fs.mkdtemp(path.join(process.cwd(), prefix));
  roots.push(root);
  await writeFiles(root, ROUTES);
  await writeFiles(
    root,
    Object.fromEntries(Object.entries(PUBLIC).map(([file, body]) => [`public/${file}`, body]))
  );
  return root;
}

async function bootProd(root: string): Promise<string> {
  // What `neutron build` leaves: public/ copied to the dist root and listed
  // in .neutron-public-files.json, and a preset server bundle under server/.
  await writeFiles(
    root,
    Object.fromEntries(Object.entries(PUBLIC).map(([file, body]) => [`dist/${file}`, body]))
  );
  await fs.writeFile(
    path.join(root, "dist", ".neutron-public-files.json"),
    JSON.stringify({ files: Object.keys(PUBLIC).map((file) => `/${file}`).sort() }),
    "utf-8"
  );
  await writeFiles(root, {
    "dist/server/leak.html": "<!doctype html>SERVER-LEAK",
    "dist/server/inner/index.html": "<!doctype html>SERVER-LEAK",
  });
  const port = await getFreePort();
  const running = await createServer({
    host: "127.0.0.1",
    port,
    rootDir: root,
    compress: false,
    serverBundle: false,
    routes: RULES,
  });
  closers.push(running.close);
  return `http://127.0.0.1:${port}`;
}

async function bootDev(root: string): Promise<string> {
  const port = await getFreePort();
  const preactSsr = resolvePreactSsr(root);
  const vite = await createViteServer({
    configFile: false,
    root,
    logLevel: "error",
    plugins: [
      neutronPlugin({
        routesDir: path.join(root, "src", "routes"),
        rootDir: root,
        routeRules: RULES,
      }),
    ],
    resolve: { alias: vitePreactAliases(preactSsr) },
    ssr: { noExternal: preactSsr.noExternal },
    server: { middlewareMode: true },
  });
  const httpServer = http.createServer();
  httpServer.on("request", vite.middlewares);
  closers.push(async () => {
    await vite.close();
    await new Promise<void>((resolve) => httpServer.close(() => resolve()));
  });
  await new Promise<void>((resolve, reject) => {
    httpServer.listen(port, "127.0.0.1", () => resolve());
    httpServer.on("error", reject);
  });
  return `http://127.0.0.1:${port}`;
}

async function get(base: string, pathname: string, init: RequestInit = {}) {
  const response = await fetch(`${base}${pathname}`, {
    redirect: "manual",
    ...init,
    headers: { Accept: "text/html", ...(init.headers as Record<string, string> | undefined) },
  });
  const body = init.method === "HEAD" ? "" : await response.text();
  return { response, body };
}

async function expectPublicDirectoryIndexes(base: string): Promise<void> {
  // `/room` redirects to the directory, keeping the query.
  const redirect = await get(base, "/room?a=1&b=2");
  expect(redirect.response.status).toBe(308);
  expect(redirect.response.headers.get("location")).toBe("/room/?a=1&b=2");
  const headRedirect = await get(base, "/room", { method: "HEAD" });
  expect(headRedirect.response.status).toBe(308);
  expect(headRedirect.response.headers.get("location")).toBe("/room/");

  // `/room/` is the sub-app, not the `/:slug` page, with the route-rule
  // isolation headers and the security defaults.
  const index = await get(base, "/room/");
  expect(index.response.status).toBe(200);
  expect(index.body).toContain("room-app");
  expect(index.body).not.toContain("slug-page");
  expect(index.response.headers.get("content-type")).toMatch(/^text\/html/);
  expect(index.response.headers.get("cross-origin-embedder-policy")).toBe("require-corp");
  expect(index.response.headers.get("cross-origin-opener-policy")).toBe("same-origin");
  expect(index.response.headers.get("x-content-type-options")).toBe("nosniff");

  // The sub-app's own files get them too.
  const script = await get(base, "/room/app.js");
  expect(script.response.status).toBe(200);
  expect(script.body).toContain("console.log('room')");
  expect(script.response.headers.get("cross-origin-embedder-policy")).toBe("require-corp");
  expect(script.response.headers.get("cross-origin-opener-policy")).toBe("same-origin");

  // The param route still answers everything else.
  const slug = await get(base, "/elsewhere");
  expect(slug.response.status).toBe(200);
  expect(slug.body).toContain("slug-page");

  // A literal route shadows public/arcade/index.html, with or without "/".
  for (const pathname of ["/arcade", "/arcade/"]) {
    const arcade = await get(base, pathname);
    expect(arcade.response.status, pathname).toBe(200);
    expect(arcade.body, pathname).toContain("arcade-route");
    expect(arcade.body, pathname).not.toContain("arcade-public");
  }

  // A rewrite onto a public file serves it (no trailing-slash redirect).
  const rewritten = await get(base, "/play/level-1");
  expect(rewritten.response.status).toBe(200);
  expect(rewritten.body).toContain("room-app");
  expect(rewritten.response.headers.get("cross-origin-embedder-policy")).toBe("require-corp");

  // Other methods are not redirected to the directory.
  const post = await get(base, "/room", { method: "POST" });
  expect(post.response.status).not.toBe(308);
}

describe("public directory indexes", () => {
  it("production (start)", { timeout: 30_000 }, async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    let base: string;
    try {
      base = await bootProd(await writeFixture(".tmp-neutron-public-dir-index-"));
      expect(warn.mock.calls.some((call) => String(call[0]).includes("/arcade/index.html is shadowed"))).toBe(true);
    } finally {
      warn.mockRestore();
    }
    await expectPublicDirectoryIndexes(base);

    // Internal bundle HTML under dist/server/ is never a page.
    for (const pathname of ["/server/leak", "/server/inner", "/server/inner/"]) {
      const leak = await get(base, pathname);
      expect(leak.body, pathname).not.toContain("SERVER-LEAK");
    }
  });

  it("dev: same resolution and headers as production", { timeout: 30_000 }, async () => {
    const base = await bootDev(await writeFixture(".tmp-neutron-dev-public-dir-index-"));
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      await expectPublicDirectoryIndexes(base);
      expect(warn.mock.calls.some((call) => String(call[0]).includes("/arcade/index.html is shadowed"))).toBe(true);
    } finally {
      warn.mockRestore();
    }
  });

  it("docker: same directory-index resolution, MIME types and headers", { timeout: 30_000 }, async () => {
    const out = await fs.mkdtemp(path.join(os.tmpdir(), "neutron-docker-public-dir-index-"));
    roots.push(out);
    const files: Record<string, string> = { ...PUBLIC, "room/model.glb": "glTF", "room/core.wasm": "wasm" };
    await writeFiles(out, files);
    await fs.writeFile(
      path.join(out, ".neutron-public-files.json"),
      JSON.stringify({ files: Object.keys(files).map((file) => `/${file}`).sort() })
    );
    await fs.writeFile(
      path.join(out, ".neutron-routes.json"),
      JSON.stringify({
        routes: [
          { id: "slug", path: "/:slug", file: "src/routes/[slug].tsx" },
          { id: "arcade", path: "/arcade", file: "src/routes/arcade.tsx" },
        ],
      })
    );
    const logs: string[] = [];
    await adapterDocker().adapt({
      rootDir: out,
      outDir: out,
      routes: { total: 2, static: 0, app: 2 },
      publicArtifacts: Object.keys(files),
      log: (message) => logs.push(message),
      async ensureRuntimeBundle() {
        const dir = path.join(out, "server/node");
        await fs.mkdir(dir, { recursive: true });
        const file = path.join(dir, "entry.js");
        // A runtime whose header rule nulls nosniff on /room/app.js, and
        // whose `/:slug` and `/arcade` routes answer every other path.
        await fs.writeFile(
          file,
          `export async function handleNeutronRequest(request) {
  const p = new URL(request.url).pathname;
  return new Response(p.startsWith("/arcade") ? "arcade-route" : "slug-page", { headers: { "content-type": "text/html" } });
}
export function handlesPath() { return true; }
export function staticHeaders(p) {
  const h = { "Cross-Origin-Embedder-Policy": "require-corp" };
  if (p !== "/room/app.js") h["X-Content-Type-Options"] = "nosniff";
  return h;
}
export function redirectsPath() { return false; }
export function rewritePath(p) { return p.startsWith("/play/") ? "/room/index.html" : null; }
`
        );
        return { target: "node", outDir: dir, entryPath: file, entryRelativePath: "server/node/entry.js" };
      },
    });
    expect(logs.some((line) => line.includes("/arcade/index.html is shadowed"))).toBe(true);
    const child = spawn(process.execPath, [path.join(out, "server.mjs")], {
      env: { ...process.env, PORT: "0" },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let output = "";
    const ready = new Promise<string>((resolve, reject) => {
      child.stdout.on("data", (chunk) => {
        output += chunk;
        const match = output.match(/listening on http:\/\/0\.0\.0\.0:(\d+)/);
        if (match) resolve(`http://127.0.0.1:${match[1]}`);
      });
      child.once("exit", (code) => reject(new Error(`Docker server exited ${code}`)));
      child.once("error", reject);
    });
    try {
      const base = await ready;
      const redirect = await get(base, "/room?a=1");
      expect(redirect.response.status).toBe(308);
      expect(redirect.response.headers.get("location")).toBe("/room/?a=1");

      const index = await get(base, "/room/");
      expect(index.response.status).toBe(200);
      expect(index.body).toContain("room-app");
      expect(index.response.headers.get("cross-origin-embedder-policy")).toBe("require-corp");
      expect(index.response.headers.get("cache-control")).toBe("public, max-age=0, must-revalidate");

      const script = await get(base, "/room/app.js");
      expect(script.response.status).toBe(200);
      // The rule nulled it: not re-added.
      expect(script.response.headers.get("x-content-type-options")).toBeNull();

      expect((await get(base, "/room/model.glb")).response.headers.get("content-type")).toBe("model/gltf-binary");
      expect((await get(base, "/room/core.wasm")).response.headers.get("content-type")).toBe("application/wasm");

      for (const pathname of ["/arcade", "/arcade/"]) {
        expect((await get(base, pathname)).body, pathname).toContain("arcade-route");
      }
      expect((await get(base, "/elsewhere")).body).toContain("slug-page");
      expect((await get(base, "/play/level-1")).body).toContain("room-app");
    } finally {
      const exited = once(child, "exit");
      child.kill("SIGTERM");
      await exited;
    }
  });
});
