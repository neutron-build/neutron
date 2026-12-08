/**
 * Build-time PWA precache manifest writer. Split out of build.ts (which
 * imports vite at load time) so it can be unit-tested directly from source.
 */
import * as crypto from "node:crypto";
import * as fs from "node:fs";
import * as path from "node:path";
import type { NeutronPwaConfig } from "@neutron-build/core";

export interface PrecacheManifestResult {
  filePath: string;
  relativePath: string;
  version: string;
  assets: string[];
}

export interface WritePrecacheManifestOptions {
  outputDir: string;
  publicArtifacts: Iterable<string>;
  staticRoutes: Iterable<string>;
  pwa: NeutronPwaConfig;
}

const DEFAULT_PRECACHE_FILENAME = "neutron-precache.json";
const DEFAULT_EXCLUDED_FILES = new Set(["/sw.js", "/service-worker.js"]);

function normalizeUrlPath(raw: string): string {
  const forward = raw.replace(/\\/g, "/");
  return forward.startsWith("/") ? forward : `/${forward}`;
}

function isExcluded(urlPath: string, patterns: readonly string[]): boolean {
  for (const raw of patterns) {
    const pattern = normalizeUrlPath(raw);
    if (pattern.endsWith("/")) {
      if (urlPath.startsWith(pattern)) return true;
    } else if (urlPath === pattern) {
      return true;
    }
  }
  return false;
}

function isPrecacheableArtifact(relativePath: string, manifestRelPath: string): boolean {
  const normalized = relativePath.replace(/\\/g, "/").replace(/^\/+/, "");
  if (!normalized) return false;
  // Never precache internal dot-files/directories (e.g. .vite/, .neutron-*).
  if (normalized.split("/").some((segment) => segment.startsWith("."))) return false;
  // Precompressed siblings and source maps are not direct SW fetch targets.
  if (normalized.endsWith(".gz") || normalized.endsWith(".br") || normalized.endsWith(".map")) {
    return false;
  }
  // Static HTML pages are contributed via canonical `staticRoutes` so `404.html`,
  // app routes, and raw index.html duplicates never enter the precache list.
  if (normalized.endsWith(".html")) return false;
  if (normalized === manifestRelPath) return false;
  const urlPath = `/${normalized}`;
  if (DEFAULT_EXCLUDED_FILES.has(urlPath)) return false;
  return true;
}

/**
 * Emit a deterministic precache manifest JSON inside `outputDir` listing
 * immutable browser bundle assets, public static files, and prerendered static
 * HTML routes. App routes and service worker scripts are excluded by design.
 */
export function writePrecacheManifest(
  options: WritePrecacheManifestOptions
): PrecacheManifestResult {
  const { outputDir, publicArtifacts, staticRoutes, pwa } = options;
  const rawName =
    typeof pwa.precacheManifest === "string" && pwa.precacheManifest.trim()
      ? pwa.precacheManifest.trim()
      : DEFAULT_PRECACHE_FILENAME;

  const resolvedOutDir = path.resolve(outputDir);
  const targetPath = path.resolve(resolvedOutDir, rawName);
  if (!targetPath.startsWith(resolvedOutDir + path.sep)) {
    throw new Error(
      `Invalid pwa.precacheManifest path "${rawName}": must stay inside the build output directory.`
    );
  }

  const relativePath = path.relative(resolvedOutDir, targetPath).split(path.sep).join("/");
  const excludes = pwa.exclude ?? [];
  const assetSet = new Set<string>();

  for (const route of staticRoutes) {
    const urlPath = normalizeUrlPath(route);
    if (!isExcluded(urlPath, excludes)) {
      assetSet.add(urlPath);
    }
  }

  for (const artifact of publicArtifacts) {
    if (!isPrecacheableArtifact(artifact, relativePath)) continue;
    const urlPath = normalizeUrlPath(artifact);
    if (!isExcluded(urlPath, excludes)) {
      assetSet.add(urlPath);
    }
  }

  for (const extra of pwa.include ?? []) {
    const urlPath = normalizeUrlPath(extra);
    if (!isExcluded(urlPath, excludes)) {
      assetSet.add(urlPath);
    }
  }

  const assets = [...assetSet].sort();

  // Content-based revision hash: changes whenever the precache list or any
  // on-disk asset content changes, so service workers can bust old caches cleanly.
  const hasher = crypto.createHash("sha256");
  for (const asset of assets) {
    hasher.update(asset);
    hasher.update("\0");
    const candidateFile = asset === "/"
      ? path.join(resolvedOutDir, "index.html")
      : path.join(resolvedOutDir, asset.replace(/^\/+/, ""));
    const htmlFallback =
      !fs.existsSync(candidateFile) && !path.extname(candidateFile)
        ? path.join(candidateFile, "index.html")
        : null;
    const fileToHash = fs.existsSync(candidateFile) && fs.statSync(candidateFile).isFile()
      ? candidateFile
      : htmlFallback && fs.existsSync(htmlFallback) && fs.statSync(htmlFallback).isFile()
        ? htmlFallback
        : null;
    if (fileToHash) {
      hasher.update(fs.readFileSync(fileToHash));
    }
    hasher.update("\0");
  }
  const version = hasher.digest("hex").slice(0, 12);

  fs.mkdirSync(path.dirname(targetPath), { recursive: true });
  fs.writeFileSync(
    targetPath,
    JSON.stringify({ version, assets }, null, 2) + "\n",
    "utf-8"
  );

  return {
    filePath: targetPath,
    relativePath,
    version,
    assets,
  };
}
