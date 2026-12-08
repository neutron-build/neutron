import { describe, it, expect } from "vitest";
import { h } from "preact";
import { renderToString } from "preact-render-to-string";
import { Island } from "./island.js";

function Inner() {
  return h("span", null, "inner");
}

function Outer() {
  return h("div", null, h(Island, { component: Inner, client: "load" }));
}

describe("<Island>", () => {
  it("renders a hydration marker around a top-level island", () => {
    const html = renderToString(h(Island, { component: Inner, client: "load", __src: "/i.tsx" }));
    expect(html).toMatch(/^<neutron-island [^>]*data-src="\/i.tsx"[^>]*><span>inner<\/span><\/neutron-island>$/);
  });

  // An <Island> inside another island is rendered inline: the outer island
  // owns the subtree, and a second marker would be hydrated a second time.
  it("renders a nested island inline, without its own marker", () => {
    const html = renderToString(h(Island, { component: Outer, client: "load" }));
    expect(html.match(/<neutron-island/g)?.length).toBe(1);
    expect(html).toContain("<div><span>inner</span></div>");
  });

  it('skips executing the component during SSR for client="only"', () => {
    let called = false;
    function BrowserOnlyMap(): preact.VNode | null {
      called = true;
      throw new Error("should not execute on SSR");
    }

    const html = renderToString(
      h(Island, {
        component: BrowserOnlyMap,
        client: "only",
        __src: "/src/components/Map.tsx",
        zoom: 12,
      })
    );

    expect(called).toBe(false);
    expect(html).toMatch(
      /^<neutron-island [^>]*data-component="BrowserOnlyMap"[^>]*data-client="only"[^>]*data-props="\{&quot;zoom&quot;:12\}"[^>]*data-src="\/src\/components\/Map\.tsx"><\/neutron-island>$/
    );
  });

  it('renders fallback without serializing it into data-props for client="only"', () => {
    function BrowserOnly(): preact.VNode | null {
      throw new Error("should not run on server");
    }

    const html = renderToString(
      h(Island, {
        component: BrowserOnly,
        client: "only",
        __src: "/src/components/BrowserOnly.tsx",
        fallback: h("div", { class: "skeleton" }, "Loading map…"),
        city: "Austin",
      })
    );

    expect(html).toContain('<div class="skeleton">Loading map…</div>');
    expect(html).toContain('data-props="{&quot;city&quot;:&quot;Austin&quot;}"');
    expect(html).not.toContain("skeleton&quot;");
  });

  it('uses __componentName when SSR stripped component={null} for client="only"', () => {
    const html = renderToString(
      h(Island, {
        component: null,
        client: "only",
        __src: "/src/components/MapShell.tsx",
        __componentName: "MapShell",
        fallback: h("span", null, "booting"),
      })
    );

    expect(html).toContain('data-component="MapShell"');
    expect(html).toContain('data-src="/src/components/MapShell.tsx"');
    expect(html).toContain("<span>booting</span>");
    expect(html).not.toContain("__componentName");
  });
});
