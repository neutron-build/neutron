import * as http from "node:http";
import * as fs from "node:fs";
import * as path from "node:path";
import {
  compileRouteRules,
  discoverRoutes,
  mergeRouteRuleHeaders,
  prepareContentCollections,
  resolveRouteRuleHeaders,
  resolveRouteRuleRedirect,
  resolveRouteRuleRewrite,
  resolveRuntime,
  resolveSecurityHeadersConfig,
  type SecurityHeadersConfig,
} from "@neutron-build/core";
import { startServer } from "@neutron-build/core/server";
import { loadEnv } from "vite";
import { loadNeutronConfig } from "../lib/config.js";
import {
  isLoopbackHost,
  parsePreviewArgs,
  resolveNetworkHost,
  resolvePreviewHost,
} from "../lib/preview-host.js";

export async function preview(): Promise<void> {
  const cwd = process.cwd();
  applyEnv(cwd, "production");
  const neutronConfig = await loadNeutronConfig(cwd);
  await prepareContentCollections({
    rootDir: cwd,
    writeManifest: false,
    writeTypes: false,
  });
  const distDir = path.resolve(cwd, "dist");
  const routesDir = path.resolve(cwd, "src/routes");
  const port = neutronConfig.server?.port || 4173;
  const { host: cliHost } = parsePreviewArgs(process.argv.slice(3));
  const host = resolvePreviewHost(cliHost, neutronConfig.server?.host);
  const compiledRouteRules = compileRouteRules(neutronConfig.routes);
  // Same security defaults as `neutron start`, so a static preview answers
  // with the headers a deployment will send.
  const securityHeadersConfig = resolveSecurityHeadersConfig(neutronConfig.server?.securityHeaders);

  if (!fs.existsSync(distDir)) {
    console.error(`Build output not found: ${distDir}`);
    console.error(`Run 'neutron build' first.`);
    process.exit(1);
  }

  const hasAppRoutes = detectAppRoutes(routesDir);
  if (hasAppRoutes) {
    // This runs the SSR runtime against your built output using the local
    // toolchain (Vite + src/). It is a LOCAL preview, not the deployed
    // artifact: a real deployment runs the preset-generated entry
    // (`build --preset <target>`), which ships no Vite. Preview needs src/
    // and dev dependencies present; use it to smoke-test locally, and the
    // preset build to validate the actual production artifact.
    console.log(
      "\nDetected app routes. Starting local preview server (SSR via the dev toolchain — not the deployed artifact)...\n"
    );
    await startServer({
      ...neutronConfig.server,
      routes: neutronConfig.routes,
      runtime: resolveRuntime(neutronConfig),
      rootDir: cwd,
      distDir: "dist",
      routesDir: "src/routes",
      host,
      port,
    });
    return;
  }

  console.log("\nDetected static-only build. Starting static preview server...\n");

  const server = http.createServer((req, res) => {
    const requestUrl = resolveRequestUrl(req);
    if (!requestUrl) {
      res.statusCode = 400;
      res.setHeader("Content-Type", "text/plain");
      res.end("Bad Request");
      return;
    }

    const pathname = normalizePathname(requestUrl.pathname);
    if (!pathname) {
      res.statusCode = 400;
      res.setHeader("Content-Type", "text/plain");
      res.end("Bad Request");
      return;
    }

    const redirect = resolveRouteRuleRedirect(compiledRouteRules, pathname, requestUrl.search);
    if (redirect) {
      res.statusCode = redirect.status;
      res.setHeader("Location", redirect.location);
      res.end();
      return;
    }

    const rewrite = resolveRouteRuleRewrite(compiledRouteRules, pathname);
    const effectivePathname = normalizePathname(rewrite?.pathname || pathname);
    if (!effectivePathname) {
      res.statusCode = 400;
      res.setHeader("Content-Type", "text/plain");
      res.end("Bad Request");
      return;
    }

    // Serve static files
    let filePath = resolveDistFilePath(distDir, effectivePathname);
    if (!filePath) {
      res.statusCode = 403;
      res.setHeader("Content-Type", "text/plain");
      res.end("Forbidden");
      return;
    }

    // Try index.html for directories
    if (fs.existsSync(filePath) && fs.statSync(filePath).isDirectory()) {
      filePath = path.join(filePath, "index.html");
      if (!isWithinDirectory(distDir, filePath)) {
        res.statusCode = 403;
        res.setHeader("Content-Type", "text/plain");
        res.end("Forbidden");
        return;
      }
    }

    // Try .html extension
    if (!fs.existsSync(filePath)) {
      const htmlPath = filePath + ".html";
      if (fs.existsSync(htmlPath) && isWithinDirectory(distDir, htmlPath)) {
        filePath = htmlPath;
      }
    }

    if (fs.existsSync(filePath) && fs.statSync(filePath).isFile()) {
      const ext = path.extname(filePath).toLowerCase();
      res.setHeader("Content-Type", STATIC_MIME_TYPES[ext] || "application/octet-stream");
      applyPreviewHeaders(
        res,
        resolveRouteRuleHeaders(compiledRouteRules, pathname),
        securityHeadersConfig
      );

      const stream = fs.createReadStream(filePath);
      stream.pipe(res);
      stream.on("error", () => {
        res.statusCode = 500;
        res.end("Internal Server Error");
      });
    } else {
      res.statusCode = 404;
      applyPreviewHeaders(
        res,
        resolveRouteRuleHeaders(compiledRouteRules, pathname),
        securityHeadersConfig
      );
      // The nearest prerendered not-found page (`<dir>/404.html`, written
      // from not-found.tsx), as static hosts answer an unknown path.
      const notFoundPage = findNotFoundPage(distDir, effectivePathname);
      if (notFoundPage) {
        res.setHeader("Content-Type", "text/html; charset=utf-8");
        res.end(fs.readFileSync(notFoundPage));
        return;
      }
      res.setHeader("Content-Type", "text/plain");
      res.end("Not Found");
    }
  });

  server.listen(port, host, () => {
    console.log(`\n  Preview server running:\n`);
    if (isLoopbackHost(host)) {
      console.log(`  Local:   http://localhost:${port}\n`);
    } else {
      const networkHost = resolveNetworkHost(host);
      if (networkHost) {
        console.log(`  Network: http://${networkHost}:${port}\n`);
      } else {
        console.log(`  Local:   http://localhost:${port}\n`);
      }
    }
    console.log(`  Press Ctrl+C to stop\n`);
  });

  process.on("SIGTERM", () => {
    console.log("\nShutting down...");
    server.close();
    process.exit(0);
  });

  process.on("SIGINT", () => {
    console.log("\nShutting down...");
    server.close();
    process.exit(0);
  });
}

function detectAppRoutes(routesDir: string): boolean {
  if (!fs.existsSync(routesDir)) {
    return false;
  }

  const routes = discoverRoutes({ routesDir });
  return routes.some((route) => !route.file.includes("_layout") && route.config.mode === "app");
}

function applyEnv(cwd: string, mode: string): void {
  const env = loadEnv(mode, cwd, "");
  for (const [key, value] of Object.entries(env)) {
    if (process.env[key] === undefined) {
      process.env[key] = value;
    }
  }
}

function normalizePathname(pathname: string): string {
  if (!pathname) {
    return "/";
  }

  let decoded: string;
  try {
    decoded = decodeURIComponent(pathname);
  } catch {
    return "";
  }

  if (!decoded.startsWith("/") || decoded.includes("..")) {
    return "";
  }

  if (decoded.length > 1 && decoded.endsWith("/")) {
    return decoded.slice(0, -1);
  }
  return decoded;
}

const STATIC_MIME_TYPES: Record<string, string> = {
  ".html": "text/html; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".mjs": "text/javascript; charset=utf-8",
  ".json": "application/json",
  ".map": "application/json",
  ".txt": "text/plain; charset=utf-8",
  ".xml": "application/xml",
  ".webmanifest": "application/manifest+json",
  ".wasm": "application/wasm",
  ".png": "image/png",
  ".jpg": "image/jpeg",
  ".jpeg": "image/jpeg",
  ".gif": "image/gif",
  ".webp": "image/webp",
  ".avif": "image/avif",
  ".svg": "image/svg+xml",
  ".ico": "image/x-icon",
  ".woff": "font/woff",
  ".woff2": "font/woff2",
  ".glb": "model/gltf-binary",
  ".gltf": "model/gltf+json",
  ".mp3": "audio/mpeg",
  ".ogg": "audio/ogg",
  ".mp4": "video/mp4",
};

/**
 * The header pass `neutron start` runs: matched `routes.headers` rules are
 * merged (the last matching rule wins per header) and set where the response
 * has no such header yet, then the security defaults fill what is left,
 * except headers a rule nulled for this path.
 */
function applyPreviewHeaders(
  response: http.ServerResponse,
  matches: Array<{ headers: Record<string, string | null> }>,
  securityHeadersConfig: SecurityHeadersConfig | null
): void {
  const { set, suppressed } = mergeRouteRuleHeaders(matches);
  for (const [name, value] of set) {
    if (!response.hasHeader(name)) {
      response.setHeader(name, value);
    }
  }
  if (!securityHeadersConfig) {
    return;
  }
  for (const [name, value] of Object.entries(securityHeadersConfig.defaults)) {
    if (!suppressed.has(name.toLowerCase()) && !response.hasHeader(name)) {
      response.setHeader(name, value);
    }
  }
}

function resolveRequestUrl(req: http.IncomingMessage): URL | null {
  const host = req.headers.host || "localhost";
  try {
    return new URL(req.url || "/", `http://${host}`);
  } catch {
    return null;
  }
}

function resolveDistFilePath(distDir: string, pathname: string): string | null {
  const resolved = path.resolve(distDir, `.${pathname}`);
  return isWithinDirectory(distDir, resolved) ? resolved : null;
}

function isWithinDirectory(baseDir: string, candidatePath: string): boolean {
  const relative = path.relative(baseDir, candidatePath);
  return (
    relative === "" ||
    (!relative.startsWith("..") && !path.isAbsolute(relative))
  );
}

function findNotFoundPage(distDir: string, pathname: string): string | null {
  const segments = pathname.split("/").filter(Boolean);
  for (let depth = segments.length; depth >= 0; depth--) {
    const candidate = path.join(distDir, ...segments.slice(0, depth), "404.html");
    if (isWithinDirectory(distDir, candidate) && fs.existsSync(candidate) && fs.statSync(candidate).isFile()) {
      return candidate;
    }
  }
  return null;
}
