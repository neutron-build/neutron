import { describe, it, expect, afterEach, vi } from "vitest";
import { buildRssFeed } from "./rss.js";
import { renderAttrs } from "./seo.js";

describe("buildRssFeed", () => {
  it("escapes the CDATA terminator in content:encoded to prevent breakout", () => {
    const xml = buildRssFeed({
      title: "Feed",
      description: "d",
      link: "https://example.com",
      items: [
        {
          title: "Post",
          link: "https://example.com/p",
          content: "before]]><script>alert(1)</script>after",
        },
      ],
    });
    // The raw "]]>" terminator must not survive verbatim inside the CDATA.
    expect(xml).not.toContain("]]><script>");
    expect(xml).toContain("]]]]><![CDATA[>");
  });

  it("escapes an unparseable pubDate instead of emitting it raw", () => {
    const xml = buildRssFeed({
      title: "Feed",
      description: "d",
      link: "https://example.com",
      items: [
        {
          title: "Post",
          link: "https://example.com/p",
          pubDate: "Tue, <script>alert(1)</script> definitely-not-a-date",
        },
      ],
    });
    expect(xml).not.toContain("<pubDate>Tue, <script>");
    expect(xml).toContain("&lt;script&gt;");
  });
});

describe("renderAttrs", () => {
  it("drops event-handler attribute names", () => {
    const out = renderAttrs({ lang: "en", onload: "alert(1)", onClick: "x" });
    expect(out).toContain('lang="en"');
    expect(out).not.toContain("onload");
    expect(out.toLowerCase()).not.toContain("onclick");
  });
});

describe("buildRssFeed lastBuildDate", () => {
  afterEach(() => {
    vi.unstubAllEnvs();
  });

  const feed = () => buildRssFeed({ title: "Feed", description: "d", link: "https://example.com", items: [] });

  it("uses SOURCE_DATE_EPOCH, so a prerendered feed is reproducible", () => {
    vi.stubEnv("SOURCE_DATE_EPOCH", "1700000000");
    const first = feed();
    expect(first).toContain("<lastBuildDate>Tue, 14 Nov 2023 22:13:20 GMT</lastBuildDate>");
    expect(feed()).toBe(first);
  });

  it("uses the current time when SOURCE_DATE_EPOCH is unset", () => {
    vi.stubEnv("SOURCE_DATE_EPOCH", "");
    const match = /<lastBuildDate>([^<]+)<\/lastBuildDate>/.exec(feed());
    expect(match).not.toBeNull();
    expect(Math.abs(Date.parse(match![1]) - Date.now())).toBeLessThan(5000);
  });
});
