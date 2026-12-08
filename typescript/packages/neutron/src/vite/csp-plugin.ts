/**
 * Content Security Policy (CSP) Plugin
 * Inspired by Astro 6's hash-based CSP approach
 *
 * Automatically generates CSP headers with SHA-256 hashes of inline scripts/styles
 * Works on static hosts without server-side nonce generation
 */

import crypto from 'node:crypto';
import type { Plugin } from 'vite';

export interface CspDirectives {
  'default-src'?: string[];
  'script-src'?: string[];
  'style-src'?: string[];
  'img-src'?: string[];
  'font-src'?: string[];
  'connect-src'?: string[];
  'frame-src'?: string[];
  'object-src'?: string[];
  'media-src'?: string[];
  'worker-src'?: string[];
  'manifest-src'?: string[];
  'base-uri'?: string[];
  'form-action'?: string[];
  'frame-ancestors'?: string[];
  'upgrade-insecure-requests'?: boolean;
  'block-all-mixed-content'?: boolean;
}

export interface CspConfig {
  /**
   * Enable CSP generation
   */
  enabled: boolean;

  /**
   * CSP directives
   */
  directives: CspDirectives;

  /**
   * Report violations to this URL
   */
  reportUri?: string;

  /**
   * Use report-only mode (doesn't block, only reports)
   */
  reportOnly?: boolean;

  /**
   * Use nonce-based CSP instead of hash-based CSP
   *
   * SECURITY: Nonces are cryptographically random tokens generated per-request
   * that are more secure than hashes for dynamic content. However, they require
   * server-side generation on each request, making them incompatible with static
   * hosting.
   *
   * When enabled:
   * - A random nonce is generated for each request
   * - The nonce is added to script-src and style-src directives
   * - Inline scripts/styles are injected with nonce attributes
   *
   * @default false (uses hash-based CSP)
   */
  useNonce?: boolean;
}

/**
 * Extracts inline scripts from HTML and calculates SHA-256 hashes.
 *
 * Per CSP3, hashes are computed over the exact UTF-8 bytes between `>` and
 * `</script>` (no trimming). Non-executable JSON data blocks (like
 * `application/ld+json`) are skipped; `<script type="speculationrules">` IS
 * hashed because browsers enforce `script-src` on it.
 *
 * SECURITY: Uses string scanning instead of backtracking regexes to avoid ReDoS.
 */
export function extractScriptHashes(html: string): Set<string> {
  const hashes = new Set<string>();

  let pos = 0;
  while (pos < html.length) {
    const openStart = html.indexOf('<script', pos);
    if (openStart === -1) break;

    const openEnd = html.indexOf('>', openStart);
    if (openEnd === -1) break;

    const tagContent = html.substring(openStart, openEnd + 1);
    const closeStart = html.indexOf('</script>', openEnd);
    if (closeStart === -1) break;

    // External scripts and JSON-only data scripts don't need inline hashes.
    const isExternal = /\ssrc(?:\s*=|\s|>)/i.test(tagContent);
    const isJsonData = /\stype\s*=\s*["']application\/(?:ld\+)?json["']/i.test(tagContent);
    if (!isExternal && !isJsonData) {
      const raw = html.substring(openEnd + 1, closeStart);
      if (raw.trim()) {
        const hash = crypto.createHash('sha256').update(raw, 'utf8').digest('base64');
        hashes.add(`'sha256-${hash}'`);
      }
    }

    pos = closeStart + 9; // '</script>'.length
  }

  return hashes;
}

/**
 * Extracts inline `<style>` elements and `style="..."` attributes from HTML
 * and calculates their SHA-256 hashes.
 *
 * SECURITY: Uses string scanning instead of complex regexes to avoid ReDoS.
 */
export function extractStyleHashes(html: string): Set<string> {
  const { elementHashes, attributeHashes } = extractStyleHashesDetailed(html);
  return new Set([...elementHashes, ...attributeHashes]);
}

function extractStyleHashesDetailed(html: string): {
  elementHashes: Set<string>;
  attributeHashes: Set<string>;
} {
  const elementHashes = new Set<string>();
  const attributeHashes = new Set<string>();

  // Find all <style> elements using safe string operations
  let pos = 0;
  while (pos < html.length) {
    const openStart = html.indexOf('<style', pos);
    if (openStart === -1) break;

    const openEnd = html.indexOf('>', openStart);
    if (openEnd === -1) break;

    const closeStart = html.indexOf('</style>', openEnd);
    if (closeStart === -1) break;

    const raw = html.substring(openEnd + 1, closeStart);
    if (raw.trim()) {
      const hash = crypto.createHash('sha256').update(raw, 'utf8').digest('base64');
      elementHashes.add(`'sha256-${hash}'`);
    }

    pos = closeStart + 8; // '</style>'.length
  }

  // Also handle inline style attributes (CSP3 requires 'unsafe-hashes' for these)
  const styleAttrRegex = /\sstyle="([^"]*)"/gi;
  let match;
  while ((match = styleAttrRegex.exec(html)) !== null) {
    const raw = match[1];
    if (raw.trim()) {
      const hash = crypto.createHash('sha256').update(raw, 'utf8').digest('base64');
      attributeHashes.add(`'sha256-${hash}'`);
    }
  }

  return { elementHashes, attributeHashes };
}

/**
 * Builds a CSP header string from directives and extracted hashes (or nonce).
 *
 * CSP3 note: adding a hash or nonce to a directive causes browsers to ignore
 * `'unsafe-inline'` in that directive. When a directive explicitly includes
 * `'unsafe-inline'` (e.g. for dynamic runtime `el.style` mutations), hashes
 * are not appended to that directive so the caller's policy isn't silently
 * broken.
 */
export function buildCspHeader(
  directives: CspDirectives,
  scriptHashes: Set<string>,
  styleHashes: Set<string>,
  reportUri?: string,
  nonce?: string,
  hasStyleAttributeHashes: boolean = false
): string {
  const finalDirectives: CspDirectives = { ...directives };

  if (nonce) {
    finalDirectives['script-src'] = dedupeTokens([
      ...(finalDirectives['script-src'] || ["'self'"]),
      `'nonce-${nonce}'`,
    ]);

    finalDirectives['style-src'] = dedupeTokens([
      ...(finalDirectives['style-src'] || ["'self'"]),
      `'nonce-${nonce}'`,
    ]);
  } else {
    const baseScriptSrc = finalDirectives['script-src'] || ["'self'"];
    if (scriptHashes.size > 0 && !baseScriptSrc.includes("'unsafe-inline'")) {
      finalDirectives['script-src'] = dedupeTokens([
        ...baseScriptSrc,
        ...Array.from(scriptHashes),
      ]);
    }

    const baseStyleSrc = finalDirectives['style-src'] || ["'self'"];
    if (styleHashes.size > 0 && !baseStyleSrc.includes("'unsafe-inline'")) {
      finalDirectives['style-src'] = dedupeTokens([
        ...baseStyleSrc,
        ...(hasStyleAttributeHashes ? ["'unsafe-hashes'"] : []),
        ...Array.from(styleHashes),
      ]);
    }
  }

  // Build header string
  const parts: string[] = [];

  for (const [key, value] of Object.entries(finalDirectives)) {
    if (value === true) {
      parts.push(key);
    } else if (Array.isArray(value)) {
      parts.push(`${key} ${value.join(' ')}`);
    }
  }

  if (reportUri) {
    parts.push(`report-uri ${reportUri}`);
  }

  return parts.join('; ');
}

function dedupeTokens(tokens: string[]): string[] {
  return [...new Set(tokens)];
}

/**
 * Compute the hash-based CSP header name and value for a prerendered HTML
 * document. Intended for static builds (`neutron-ts build` / `adapterStatic`)
 * where per-request nonces are impossible and hashes must cover the actual
 * rendered HTML (including framework `<style>` and speculation-rules tags).
 */
export function computeHtmlCspHeader(
  html: string,
  config: CspConfig
): { headerName: string; value: string } {
  const scriptHashes = extractScriptHashes(html);
  const { elementHashes, attributeHashes } = extractStyleHashesDetailed(html);
  const styleHashes = new Set([...elementHashes, ...attributeHashes]);
  const value = buildCspHeader(
    config.directives,
    scriptHashes,
    styleHashes,
    config.reportUri,
    undefined,
    attributeHashes.size > 0
  );
  const headerName = config.reportOnly
    ? 'Content-Security-Policy-Report-Only'
    : 'Content-Security-Policy';
  return { headerName, value };
}

/**
 * Generates a cryptographically random nonce
 *
 * SECURITY: Uses crypto.randomBytes for cryptographic randomness.
 * The nonce is base64-encoded and suitable for CSP nonce values.
 */
function generateNonce(): string {
  const bytes = crypto.randomBytes(16);
  return bytes.toString('base64');
}

/**
 * Injects nonce attribute into inline scripts and styles
 *
 * SECURITY: Adds nonce="..." to all inline <script> and <style> tags
 * so they will be allowed by the nonce-based CSP policy.
 */
function injectNonce(html: string, nonce: string): string {
  let result = html;

  // Inject nonce into inline scripts
  result = result.replace(
    /<script(?![^>]*\ssrc=)([^>]*)>/gi,
    (match, attrs) => {
      // Skip if already has nonce
      if (attrs.includes('nonce=')) {
        return match;
      }
      return `<script nonce="${nonce}"${attrs}>`;
    }
  );

  // Inject nonce into inline styles
  result = result.replace(
    /<style([^>]*)>/gi,
    (match, attrs) => {
      // Skip if already has nonce
      if (attrs.includes('nonce=')) {
        return match;
      }
      return `<style nonce="${nonce}"${attrs}>`;
    }
  );

  return result;
}

/**
 * Vite plugin for CSP header generation
 */
export function cspPlugin(config: CspConfig): Plugin {
  if (!config.enabled) {
    return {
      name: 'neutron:csp-disabled',
    };
  }

  let command: 'build' | 'serve' = 'serve';
  let warnedStaticNonce = false;

  return {
    name: 'neutron:csp',
    configResolved(resolvedConfig) {
      command = resolvedConfig.command;
    },
    transformIndexHtml: {
      order: 'post',
      handler(html: string) {
        let finalHtml = html;
        let nonce: string | undefined;

        // Generate nonce if enabled. In dev (`serve`) the handler runs per
        // request, so the nonce is genuinely per-request. In `build` there is
        // exactly one nonce baked into the emitted HTML — identical for every
        // visitor, which protects nothing. Fall back to hashes there (the
        // plugin's own doc: nonces are "incompatible with static hosting").
        const useNonce = config.useNonce && command === 'serve';
        if (config.useNonce && command === 'build' && !warnedStaticNonce) {
          warnedStaticNonce = true;
          console.warn(
            '[neutron:csp] useNonce is ignored in builds: a build-time nonce is ' +
              'shared by every served copy. Using hash-based CSP instead.'
          );
        }
        if (useNonce) {
          nonce = generateNonce();
          // Inject nonce into inline scripts and styles
          finalHtml = injectNonce(html, nonce);
        }

        // Extract hashes from inline scripts and styles (for hash-based CSP)
        const scriptHashes = useNonce ? new Set<string>() : extractScriptHashes(html);
        const styleDetail = useNonce
          ? { elementHashes: new Set<string>(), attributeHashes: new Set<string>() }
          : extractStyleHashesDetailed(html);
        const styleHashes = new Set([...styleDetail.elementHashes, ...styleDetail.attributeHashes]);

        // Build CSP header
        const cspHeader = buildCspHeader(
          config.directives,
          scriptHashes,
          styleHashes,
          config.reportUri,
          nonce,
          styleDetail.attributeHashes.size > 0
        );

        // Inject as meta tag
        const headerName = config.reportOnly
          ? 'Content-Security-Policy-Report-Only'
          : 'Content-Security-Policy';

        const metaTag = `<meta http-equiv="${headerName}" content="${cspHeader}">`;

        // Insert after <head> tag
        return finalHtml.replace(/<head>/, `<head>\n  ${metaTag}`);
      },
    },
  };
}

/**
 * Default CSP configuration (strict)
 */
export const defaultCspConfig: CspDirectives = {
  'default-src': ["'self'"],
  'script-src': ["'self'"],
  'style-src': ["'self'"],
  'img-src': ["'self'", 'data:', 'https:'],
  'font-src': ["'self'", 'data:'],
  'connect-src': ["'self'"],
  'frame-src': ["'none'"],
  'object-src': ["'none'"],
  'base-uri': ["'self'"],
  'form-action': ["'self'"],
  'upgrade-insecure-requests': true,
};
