import { describe, expect, it } from "vitest";
import {
  buildMetaTags,
  renderMetaTags,
  buildSitemapXml,
  buildRobotsTxt,
  mergeSeoMetaInput,
  renderDocumentHead,
} from "./seo.js";

describe("seo utilities", () => {
  it("builds and renders meta tags", () => {
    const tags = buildMetaTags({
      title: "Neutron",
      description: "Framework benchmark leader",
      canonical: "https://example.com",
      openGraph: {
        image: "https://example.com/og.png",
      },
    });
    const html = renderMetaTags(tags);

    expect(tags.length).toBeGreaterThan(0);
    expect(html).toContain("<title>Neutron</title>");
    expect(html).toContain('name="description"');
    expect(html).toContain('property="og:image"');
  });

  it("builds sitemap xml", () => {
    const xml = buildSitemapXml([
      { url: "https://example.com/" },
      { url: "https://example.com/pricing", priority: 0.8 },
    ]);

    expect(xml).toContain("<urlset");
    expect(xml).toContain("<loc>https://example.com/</loc>");
    expect(xml).toContain("<priority>0.8</priority>");
  });

  it("builds robots.txt", () => {
    const robots = buildRobotsTxt({
      rules: [
        {
          userAgent: "*",
          allow: ["/"],
          disallow: ["/admin"],
        },
      ],
      sitemap: "https://example.com/sitemap.xml",
    });

    expect(robots).toContain("User-agent: *");
    expect(robots).toContain("Allow: /");
    expect(robots).toContain("Disallow: /admin");
    expect(robots).toContain("Sitemap: https://example.com/sitemap.xml");
  });

  it("merges layered seo metadata with route-level override precedence", () => {
    const merged = mergeSeoMetaInput(
      {
        title: "Layout Title",
        description: "Layout description",
        openGraph: {
          title: "Layout OG Title",
          image: "/layout.png",
        },
      },
      {
        title: "Page Title",
        openGraph: {
          image: "/page.png",
        },
      }
    );

    expect(merged?.title).toBe("Page Title");
    expect(merged?.description).toBe("Layout description");
    expect(merged?.openGraph?.title).toBe("Layout OG Title");
    expect(merged?.openGraph?.image).toBe("/page.png");
  });

  it("renders document head with default title fallback and custom fragments", () => {
    const html = renderDocumentHead("/about/team", undefined, [
      '<meta name="x-test" content="on">',
    ]);

    expect(html).toContain("<title>about - team</title>");
    expect(html).toContain('name="x-test"');
  });

  it("does not add fallback title when custom title is present", () => {
    const html = renderDocumentHead("/about", { title: "Custom Page" });
    expect(html).toContain("<title>Custom Page</title>");
    expect(html).not.toContain("<title>about - Neutron</title>");
  });

  it("emits custom <link> tags (e.g. favicon)", () => {
    const html = renderMetaTags(
      buildMetaTags({ link: { rel: "icon", type: "image/svg+xml", href: "/favicon.svg" } }),
    );
    expect(html).toContain("<link");
    expect(html).toContain('rel="icon"');
    expect(html).toContain('href="/favicon.svg"');
  });

  it("keeps multiple same-rel links (e.g. preconnect) instead of deduping them", () => {
    const html = renderMetaTags(
      buildMetaTags({
        link: [
          { rel: "preconnect", href: "https://a.example" },
          { rel: "preconnect", href: "https://b.example" },
        ],
      }),
    );
    expect(html).toContain('href="https://a.example"');
    expect(html).toContain('href="https://b.example"');
  });

  it("merges link tags from layout and route", () => {
    const merged = mergeSeoMetaInput(
      { link: { rel: "icon", href: "/favicon.svg" } },
      { link: { rel: "manifest", href: "/site.webmanifest" } },
    );
    const links = Array.isArray(merged?.link) ? merged?.link : [merged?.link];
    expect(links?.length).toBe(2);
  });

  it("sanitizes attribute names in renderMetaTags (no attribute injection)", () => {
    const html = renderMetaTags([
      {
        tag: "link",
        attrs: {
          rel: "icon",
          'href="/evil" onclick="alert(1)': "payload",
        } as Record<string, string>,
      },
    ]);
    expect(html).not.toContain('onclick="');
    expect(html).not.toContain('href="/evil"');
  });

  it("drops event-handler attribute names in renderMetaTags", () => {
    const html = renderMetaTags([
      {
        tag: "link",
        attrs: { rel: "icon", href: "/ok", onload: "alert(1)" } as Record<string, string>,
      },
    ]);
    expect(html).not.toContain("onload");
    expect(html).toContain('rel="icon"');
  });
});

describe("island marker base style", () => {
  // The marker is a hydration boundary, not a layout box: display: contents
  // keeps flex/grid/inline layout as if it were absent.
  it("makes <neutron-island> layout-transparent", () => {
    const head = renderDocumentHead("/", null);
    expect(head).toContain("<style>neutron-island{display:contents}</style>");
    expect(head).not.toContain("width:100%");
  });

  it("threads the CSP nonce onto both framework inline <style> tags when present", () => {
    const head = renderDocumentHead("/", null, [], "abc123-_=");
    expect(head).toContain('<style nonce="abc123-_=">html{background:var(--neutron-bg,#0A0A0A);color-scheme:var(--neutron-color-scheme,dark)}</style>');
    expect(head).toContain('<style nonce="abc123-_=">neutron-island{display:contents}</style>');
  });

  it("rejects hostile nonce values on inline <style> tags", () => {
    const head = renderDocumentHead("/", null, [], 'bad" onload="alert(1)');
    expect(head).toContain("<style>neutron-island{display:contents}</style>");
    expect(head).not.toContain("onload");
  });
});

describe("defaultTitle", () => {
  // A layout declares the site's title once; pages without one inherit it
  // instead of a title guessed from the URL ("forgot-password | Fylun").
  const layout = { defaultTitle: "Fylun", titleTemplate: "%s | Fylun" };

  it("titles a page that sets none, as written, with no URL guess", () => {
    const head = renderDocumentHead("/forgot-password", mergeSeoMetaInput(layout, { description: "Reset" }));
    expect(head).toContain("<title>Fylun</title>");
    expect(head).not.toContain("forgot-password");
  });

  it("yields to a page title, which takes the template", () => {
    const head = renderDocumentHead("/pricing", mergeSeoMetaInput(layout, { title: "Pricing" }));
    expect(head).toContain("<title>Pricing | Fylun</title>");
    expect(head.match(/<title>/g)).toHaveLength(1);
  });

  it("is inherited and overridable like other fields", () => {
    const section = mergeSeoMetaInput(layout, { defaultTitle: "Fylun Studio" });
    expect(renderDocumentHead("/studio/x", section)).toContain("<title>Fylun Studio</title>");
  });

  it("leaves the URL guess as the fallback when nothing declares a title", () => {
    expect(renderDocumentHead("/about", { titleTemplate: "%s | Site" })).toContain("<title>about | Site</title>");
  });
});
