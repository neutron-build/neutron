import * as fs from "node:fs";
import * as path from "node:path";
import { assertServerFeaturesServable, type AdapterBuildContext, type NeutronAdapter } from "./adapter.js";
import { readStaticHeadersMap, toCloudflareHeadersFile } from "./headers.js";
import { precompressDirectory } from "../core/precompress.js";
import { buildTimestamp } from "../core/build-timestamp.js";

export interface StaticAdapterOptions {
  allowAppRoutes?: boolean;
  precompress?: boolean;
  writeHeadersFile?: boolean;
  /**
   * Additional or overridden per-path HTTP headers merged into `_headers` and
   * `.neutron-static-policy.json` (e.g. `Permissions-Policy`, `Cache-Control`
   * for `/sw.js`, or `Content-Security-Policy`). Set a header value to `null`
   * to suppress an inherited default header on that path.
   */
  headers?: Record<string, Record<string, string | null>>;
}

export function adapterStatic(options: StaticAdapterOptions = {}): NeutronAdapter {
  return {
    name: "static",
    adapt(context: AdapterBuildContext) {
      assertServerFeaturesServable("static", context, false);
      // Resolved before any file is written: an invalid SOURCE_DATE_EPOCH
      // fails the build without leaving half its output behind.
      const generatedAt = buildTimestamp();
      if (context.routes.app > 0 && !options.allowAppRoutes) {
        throw new Error(
          `Static adapter cannot package app routes (${context.routes.app} found). ` +
            "Set allowAppRoutes: true if this is intentional."
        );
      }

      const defaultHeaders: Array<{ source: string; headers: Record<string, string> }> = [
        {
          // Security headers on every response. nosniff and X-Frame-Options are
          // the load-bearing ones for static hosting; emitting them by default
          // means deployed sites aren't left bare unless the operator opts out.
          source: "/*",
          headers: {
            "X-Content-Type-Options": "nosniff",
            "X-Frame-Options": "DENY",
            "Referrer-Policy": "strict-origin-when-cross-origin",
          },
        },
        {
          source: "/assets/*",
          headers: {
            "Cache-Control": "public, max-age=31536000, immutable",
          },
        },
      ];
      const htmlRouteHeaders = toHtmlRouteHeaderRules(context.outDir);
      const staticRouteHeaders = readStaticHeadersMap(context.outDir);
      const mergedHeaders = mergeHeaderRules(
        [...defaultHeaders, ...htmlRouteHeaders],
        staticRouteHeaders,
        options.headers
      );

      if (options.writeHeadersFile !== false) {
        const headersPath = path.join(context.outDir, "_headers");
        fs.writeFileSync(
          headersPath,
          toCloudflareHeadersFile(mergedHeaders),
          "utf-8"
        );
        context.log(`Static headers file written: ${path.relative(context.rootDir, headersPath)}`);
      }

      const policyPath = path.join(context.outDir, ".neutron-static-policy.json");
      fs.writeFileSync(
        policyPath,
        JSON.stringify(
          {
            generatedAt,
            headers: mergedHeaders,
          },
          null,
          2
        ),
        "utf-8"
      );
      context.log(`Static policy written: ${path.relative(context.rootDir, policyPath)}`);

      // Validation above throws synchronously; only the file work is async.
      return (async () => {
        const compressionSummary =
          options.precompress === false
            ? { enabled: false, files: 0, gzipBytesSaved: 0, brotliBytesSaved: 0 }
            : await precompressFiles(context.outDir, context);

        const metadata = {
          adapter: "static",
          routes: context.routes,
          compression: compressionSummary,
          generatedAt,
        };
        const metadataPath = path.join(context.outDir, ".neutron-adapter-static.json");
        fs.writeFileSync(metadataPath, JSON.stringify(metadata, null, 2), "utf-8");
        context.log(`Static adapter metadata written: ${path.relative(context.rootDir, metadataPath)}`);
      })();
    },
  };
}

function mergeHeaderRules(
  defaultRules: Array<{ source: string; headers: Record<string, string> }>,
  routeHeaders: Record<string, Record<string, string>>,
  customHeaders?: Record<string, Record<string, string | null>>
): Record<string, Record<string, string>> {
  const merged: Record<string, Record<string, string>> = {};

  for (const rule of defaultRules) {
    merged[rule.source] = { ...rule.headers };
  }

  for (const [route, headers] of Object.entries(routeHeaders)) {
    merged[route] = {
      ...(merged[route] || {}),
      ...headers,
    };
  }

  if (customHeaders) {
    for (const [route, headers] of Object.entries(customHeaders)) {
      if (/[\r\n]/.test(route)) {
        throw new Error(`Invalid static header path pattern (contains newline): ${JSON.stringify(route)}`);
      }
      const next: Record<string, string> = { ...(merged[route] || {}) };
      for (const [name, value] of Object.entries(headers)) {
        if (/[\r\n]/.test(name)) {
          throw new Error(`Invalid static header name (contains newline): ${JSON.stringify(name)}`);
        }
        if (value === null) {
          delete next[name];
          continue;
        }
        if (/[\r\n]/.test(value)) {
          throw new Error(`Invalid static header value for ${name} (contains newline)`);
        }
        next[name] = value;
      }
      if (Object.keys(next).length > 0) {
        merged[route] = next;
      } else {
        delete merged[route];
      }
    }
  }

  return merged;
}

function toHtmlRouteHeaderRules(
  outDir: string
): Array<{ source: string; headers: Record<string, string> }> {
  const routes = collectHtmlRoutes(outDir);
  return routes.map((route) => ({
    source: route,
    headers: {
      "Cache-Control": "public, max-age=0, must-revalidate",
    },
  }));
}

function collectHtmlRoutes(outDir: string): string[] {
  const htmlFiles = collectFilesByExtension(outDir, ".html");
  const routes = new Set<string>();

  for (const filePath of htmlFiles) {
    const relative = path.relative(outDir, filePath).split(path.sep).join("/");
    if (relative === "index.html") {
      routes.add("/");
      continue;
    }

    if (relative.endsWith("/index.html")) {
      const route = "/" + relative.slice(0, -"/index.html".length);
      routes.add(route);
      routes.add(`${route}/`);
    }
  }

  return [...routes].sort();
}

function collectFilesByExtension(dir: string, extension: string): string[] {
  const output: string[] = [];
  const entries = fs.readdirSync(dir, { withFileTypes: true });

  for (const entry of entries) {
    const fullPath = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      output.push(...collectFilesByExtension(fullPath, extension));
      continue;
    }
    if (entry.isFile() && entry.name.toLowerCase().endsWith(extension)) {
      output.push(fullPath);
    }
  }

  return output;
}

async function precompressFiles(
  outDir: string,
  context: AdapterBuildContext
): Promise<{ enabled: boolean; files: number; gzipBytesSaved: number; brotliBytesSaved: number }> {
  const { files, gzipBytesSaved, brotliBytesSaved, durationMs } = await precompressDirectory(outDir, {
    minBytes: 128,
  });

  context.log(
    `Static precompression complete: ${files} files (${formatBytes(
      gzipBytesSaved
    )} gzip saved, ${formatBytes(brotliBytesSaved)} brotli saved) in ${(durationMs / 1000).toFixed(1)}s`
  );

  return {
    enabled: true,
    files,
    gzipBytesSaved,
    brotliBytesSaved,
  };
}

function formatBytes(bytes: number): string {
  if (bytes < 1024) {
    return `${bytes} B`;
  }
  const kb = bytes / 1024;
  if (kb < 1024) {
    return `${kb.toFixed(1)} KB`;
  }
  return `${(kb / 1024).toFixed(2)} MB`;
}
