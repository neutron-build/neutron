// Fails the build when a page in dist/ would break under the CSP in
// ../Caddyfile: an inline script whose hash isn't allowed, an inline event
// handler, a javascript: URL, or a script, stylesheet, font or image from an
// origin the policy doesn't list. Run after `neutron-ts build`.
import { createHash } from "node:crypto";
import { readFileSync, readdirSync, existsSync } from "node:fs";
import { join, relative, dirname } from "node:path";
import { fileURLToPath } from "node:url";

const siteDir = join(dirname(fileURLToPath(import.meta.url)), "..");
const distDir = join(siteDir, "dist");
const caddyfile = readFileSync(join(siteDir, "Caddyfile"), "utf8");

const match = caddyfile.match(/Content-Security-Policy\s+"([^"]+)"/);
if (!match) fail(["Caddyfile has no Content-Security-Policy header"]);
const policy = new Map(
  match[1]
    .split(";")
    .map((d) => d.trim().split(/\s+/))
    .filter((parts) => parts[0])
    .map(([name, ...sources]) => [name, sources]),
);
const sourcesFor = (directive) => policy.get(directive) ?? policy.get("default-src") ?? [];

if (!existsSync(distDir)) fail([`${relative(siteDir, distDir)} not found; build the site first`]);

// Script types the browser executes, so CSP applies to them. Data blocks
// such as application/json and application/ld+json are not executed.
const executable = new Set(["", "text/javascript", "application/javascript", "module", "speculationrules", "importmap"]);

const errors = [];
const usedHashes = new Set();
let pages = 0;

for (const file of walk(distDir)) {
  if (!file.endsWith(".html")) continue;
  pages++;
  const page = relative(distDir, file);
  const html = readFileSync(file, "utf8");

  for (const script of html.matchAll(/<script\b([^>]*)>([\s\S]*?)<\/script>/gi)) {
    const attrs = script[1];
    const src = attr(attrs, "src");
    if (src !== null) {
      checkOrigin(page, "script-src", src);
      continue;
    }
    const type = (attr(attrs, "type") ?? "").toLowerCase();
    if (!executable.has(type) || script[2].trim() === "") continue;
    const hash = `'sha256-${createHash("sha256").update(script[2], "utf8").digest("base64")}'`;
    usedHashes.add(hash);
    if (!sourcesFor("script-src").includes(hash)) {
      errors.push(`${page}: inline ${type || "script"} not allowed by script-src; add ${hash}`);
    }
  }

  // Scan tags only, with script bodies removed, so code samples (which are
  // HTML-escaped) and JSON data blocks don't produce false positives.
  const markup = html.replace(/<script\b[^>]*>[\s\S]*?<\/script>/gi, "<script>");
  for (const tag of markup.matchAll(/<([a-z][a-z0-9-]*)\b([^>]*)>/gi)) {
    const [, name, attrs] = tag;
    const handler = attrs.match(/\s(on[a-z]+)\s*=/i);
    if (handler) errors.push(`${page}: inline event handler ${handler[1]} on <${name}>`);
    if (/=\s*["']?\s*javascript:/i.test(attrs)) errors.push(`${page}: javascript: URL on <${name}>`);
    const lower = name.toLowerCase();
    if (lower === "link" && /\bstylesheet\b/i.test(attr(attrs, "rel") ?? "")) {
      checkOrigin(page, "style-src", attr(attrs, "href"));
    } else if (lower === "link" && /\bpreload\b/i.test(attr(attrs, "rel") ?? "") && attr(attrs, "as") === "font") {
      checkOrigin(page, "font-src", attr(attrs, "href"));
    } else if (lower === "img" || lower === "source") {
      checkOrigin(page, "img-src", attr(attrs, "src"));
    } else if (lower === "iframe") {
      errors.push(`${page}: <iframe> present; the policy has no frame-src`);
    }
  }
}

if (pages === 0) errors.push("no HTML pages found in dist/");
for (const source of sourcesFor("script-src")) {
  if (source.startsWith("'sha256-") && !usedHashes.has(source)) {
    console.warn(`[csp] warning: ${source} in script-src matches no inline script; remove it`);
  }
}
if (errors.length > 0) fail(errors);
console.log(`[csp] ${pages} pages checked against the Caddyfile policy: OK`);

function checkOrigin(page, directive, url) {
  if (!url || url.startsWith("data:")) {
    if (url && !sourcesFor(directive).includes("data:")) errors.push(`${page}: data: URL not allowed by ${directive}`);
    return;
  }
  let origin;
  try {
    const parsed = new URL(url, "https://self.invalid/");
    origin = parsed.origin === "https://self.invalid" ? "'self'" : parsed.origin;
  } catch {
    errors.push(`${page}: unparseable URL ${url}`);
    return;
  }
  if (!sourcesFor(directive).includes(origin)) errors.push(`${page}: ${origin} not allowed by ${directive} (${url})`);
}

function attr(attrs, name) {
  const found = attrs.match(new RegExp(`\\s${name}\\s*=\\s*(?:"([^"]*)"|'([^']*)'|([^\\s>]+))`, "i"));
  if (found) return (found[1] ?? found[2] ?? found[3]).replaceAll("&amp;", "&");
  return new RegExp(`\\s${name}(\\s|$)`, "i").test(attrs) ? "" : null;
}

function* walk(dir) {
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) yield* walk(path);
    else yield path;
  }
}

function fail(messages) {
  for (const message of messages.slice(0, 50)) console.error(`[csp] ${message}`);
  if (messages.length > 50) console.error(`[csp] ... and ${messages.length - 50} more`);
  process.exit(1);
}
