import { Marked, type Token, type Tokens } from "marked";
import { photoAttributes } from "./images.js";
import { isSafeUrl } from "./safe-url.js";
import { fileLabel } from "./files.js";

const attribute = (value: string) => value.replace(/&(?!\w+;|#\d+;)/g, "&amp;").replace(/"/g, "&quot;").replace(/</g, "&lt;");

const renderer = {
  // A link that could run code keeps its words and loses the link.
  link(this: { parser: { parseInline(tokens: Token[]): string } }, { href, title, tokens }: Tokens.Link) {
    if (!isSafeUrl(href)) return this.parser.parseInline(tokens);
    // A link to a file in Media says so, so a site can show it as a download button.
    if (!fileLabel(href.split(/[?#]/)[0])) return false;
    return `<a class="file" href="${attribute(href)}"${title ? ` title="${attribute(title)}"` : ""} download>${this.parser.parseInline(tokens)}</a>`;
  },
  image({ href, title, text }: Tokens.Image) {
    if (!isSafeUrl(href)) return attribute(text);
    const titled = title ? ` title="${attribute(title)}"` : "";
    // A size lets the browser reserve the space and leave images below the fold until they're near.
    // A thumbnail, when there is one, saves most screens the full image.
    const { src, width, height, srcset, sizes } = photoAttributes(href, "(min-width: 800px) 768px, 100vw");
    const sized = width ? ` width="${width}" height="${height}"` : "";
    const responsive = srcset ? ` srcset="${attribute(srcset)}" sizes="${sizes}"` : "";
    return `<img src="${attribute(src)}"${responsive} alt="${attribute(text)}"${titled}${sized} loading="lazy" decoding="async">`;
  },
};

const marked = new Marked({ gfm: true, breaks: true, renderer });

// For Markdown from somewhere you don't control, such as a README fetched from GitHub: its HTML shows as text.
const escapeHtml = (text: string) => text.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
const untrusted = new Marked({ gfm: true, breaks: true, renderer: { ...renderer, html: ({ text }: Tokens.HTML | Tokens.Tag) => escapeHtml(text) } });

export interface RenderMarkdownOptions {
  breaks?: boolean;
  /** `false` shows raw HTML as text, for Markdown you don't control. */
  html?: boolean;
  /** Prefixes root-relative URLs (`/media/a.webp`, not `//cdn…`) in `src`, `href` and `srcset`, for feeds and email. */
  baseUrl?: string;
}

const rootRelative = (url: string, base: string) => (url.startsWith("/") && !url.startsWith("//") ? base + url : url);

/** Every root-relative `src`, `href` and `srcset` candidate inside a tag, made absolute. Text between tags is left alone. */
function absolutize(html: string, base: string) {
  return html.replace(/<[a-z][^>]*>/gi, (tag) =>
    tag
      .replace(/(\s(?:src|href)\s*=\s*)(["'])(.*?)\2/gi, (_, name, quote, url) => `${name}${quote}${rootRelative(url, base)}${quote}`)
      .replace(/(\ssrcset\s*=\s*)(["'])(.*?)\2/gi, (_, name, quote, list: string) => {
        const candidates = list.split(",").map((candidate) => candidate.replace(/^(\s*)(\S+)/, (__, space, url) => space + rootRelative(url, base)));
        return `${name}${quote}${candidates.join(",")}${quote}`;
      }),
  );
}

/**
 * Markdown to HTML, as the site shows it. Pass `html: false` for text you don't control: its raw HTML shows as text.
 * Pass `baseUrl` (such as `https://example.com`) where the HTML leaves the site, as in a feed: root-relative links and images get it in front.
 */
export const renderMarkdown = (source: string, options: RenderMarkdownOptions = {}) => {
  const { html = true, baseUrl, ...rest } = options;
  const out = (html ? marked : untrusted).parse(source, { async: false, ...rest });
  const base = baseUrl?.trim().replace(/\/+$/, "");
  return base ? absolutize(out, base) : out;
};

/** The description if there is one, otherwise the opening of the post. */
export function summarize(post: { description: string; body: string }, length = 160): string {
  if (post.description.trim()) return post.description.trim();
  const text = renderMarkdown(post.body)
    .replace(/<(iframe|figure|script|style)\b[\s\S]*?<\/\1>/gi, " ")
    .replace(/<[^>]+>/g, " ")
    .replace(/&amp;/g, "&")
    .replace(/&#39;/g, "'")
    .replace(/&quot;/g, '"')
    .replace(/\s+/g, " ")
    .trim();
  return text.length <= length ? text : `${text.slice(0, length - 1).replace(/\s+\S*$/, "")}…`;
}

export const firstImage = (body: string) => body.match(/!\[(?:\\.|[^\]\\])*\]\(([^)\s]+)/)?.[1] ?? null;
