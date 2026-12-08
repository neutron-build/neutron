import crypto from "node:crypto";
import { describe, it, expect } from "vitest";
import type { Plugin } from "vite";
import { computeHtmlCspHeader, cspPlugin, extractScriptHashes } from "./csp-plugin.js";

const HTML = `<html><head><title>t</title><script>console.log(1)</script><style>.a{color:red}</style></head><body></body></html>`;

function transform(plugin: Plugin, html: string): string {
  const hook = plugin.transformIndexHtml as unknown as
    | ((html: string, ctx: unknown) => unknown)
    | { handler: (html: string, ctx: unknown) => unknown };
  const fn = typeof hook === "function" ? hook : hook.handler;
  return fn(html, undefined) as string;
}

function resolve(plugin: Plugin, command: "build" | "serve"): void {
  const hook = plugin.configResolved as unknown as
    | ((config: unknown) => void)
    | { handler: (config: unknown) => void };
  if (typeof hook === "function") {
    hook({ command });
  } else if (hook && typeof hook === "object" && typeof hook.handler === "function") {
    hook.handler({ command });
  }
}

describe("cspPlugin nonce mode", () => {
  it("dev (serve): nonce is per-request", () => {
    const plugin = cspPlugin({ enabled: true, useNonce: true, directives: {} });
    resolve(plugin, "serve");

    const first = transform(plugin as Plugin, HTML);
    const second = transform(plugin as Plugin, HTML);

    expect(first).toMatch(/'nonce-/);
    expect(second).toMatch(/'nonce-/);
    expect(first).not.toBe(second);
  });

  it("build: a build-time nonce is shared by every served copy, so the plugin must fall back to hashes", () => {
    const plugin = cspPlugin({ enabled: true, useNonce: true, directives: {} });
    resolve(plugin, "build");

    const out = transform(plugin as Plugin, HTML);

    // Hash-based policy covering the same inline content instead of a nonce
    // that every visitor shares (a shared nonce protects nothing).
    expect(out).toMatch(/'sha256-/);
    expect(out).not.toMatch(/'nonce-/);
    expect(out).not.toMatch(/<script nonce=/);
  });
});

describe("computeHtmlCspHeader (static HTML hash CSP)", () => {
  it("hashes exact raw bytes of inline scripts (including speculationrules) and ignores application/ld+json", () => {
    const rawScript = "\n  window.__ok = true;\n";
    const expectedHash = crypto.createHash("sha256").update(rawScript, "utf8").digest("base64");
    const html = [
      '<html><head>',
      '<script type="application/ld+json">{"@type":"WebSite"}</script>',
      `<script>${rawScript}</script>`,
      '<script type="module" src="/assets/app.js"></script>',
      '<style>neutron-island{display:contents}</style>',
      '</head><body></body></html>',
    ].join("");

    const scriptHashes = extractScriptHashes(html);
    expect(scriptHashes.has(`'sha256-${expectedHash}'`)).toBe(true);
    expect(scriptHashes.size).toBe(1);

    const { headerName, value } = computeHtmlCspHeader(html, {
      enabled: true,
      directives: {
        "default-src": ["'self'"],
        "script-src": ["'self'"],
        "style-src": ["'self'"],
      },
    });
    expect(headerName).toBe("Content-Security-Policy");
    expect(value).toContain(`script-src 'self' 'sha256-${expectedHash}'`);
    expect(value).toContain("style-src 'self' 'sha256-");
  });

  it("does not append style hashes when style-src explicitly allows 'unsafe-inline' (CSP3 spec)", () => {
    const html = '<html><head><style>.a{color:red}</style></head><body style="color:blue"></body></html>';
    const { value } = computeHtmlCspHeader(html, {
      enabled: true,
      directives: {
        "style-src": ["'self'", "'unsafe-inline'"],
      },
    });
    expect(value).toBe("style-src 'self' 'unsafe-inline'");
  });

  it("adds 'unsafe-hashes' when inline style attributes are hashed under strict style-src", () => {
    const html = '<html><head></head><body><div style="color:red">hi</div></body></html>';
    const { value } = computeHtmlCspHeader(html, {
      enabled: true,
      directives: {
        "style-src": ["'self'"],
      },
    });
    expect(value).toContain("style-src 'self' 'unsafe-hashes' 'sha256-");
  });

  it("respects reportOnly header name", () => {
    const { headerName } = computeHtmlCspHeader("<html><head></head><body></body></html>", {
      enabled: true,
      reportOnly: true,
      directives: { "default-src": ["'self'"] },
    });
    expect(headerName).toBe("Content-Security-Policy-Report-Only");
  });
});
