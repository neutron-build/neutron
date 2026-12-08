// @vitest-environment happy-dom
import { describe, it, expect, beforeEach, afterEach, vi } from "vitest";
import { h } from "preact";
import { useState } from "preact/hooks";
import { initIslands, resolveIslandExport } from "./island-runtime.js";

/** Flush microtasks + a macrotask so dynamic-import + hydrate settle. */
function flush(): Promise<void> {
  return new Promise((r) => setTimeout(r, 0));
}

// A hook-using component, served via the manifest (no SPA registry entry), to
// mirror a real island whose code lives in its own code-split chunk.
function Counter({ start = 0 }: { start?: number }) {
  const [count, setCount] = useState(start);
  return h(
    "button",
    { onClick: () => setCount((c: number) => c + 1) },
    `count:${count}`
  );
}

describe("resolveIslandExport", () => {
  it("prefers default when it is a function", () => {
    expect(resolveIslandExport({ default: Counter, Other: () => null }, null)).toBe(Counter);
  });

  it("picks the sole named function export (ThemeToggle / CopyCommand shape)", () => {
    const ThemeToggle = () => h("button", null, "t");
    expect(resolveIslandExport({ ThemeToggle }, "theme-toggle")).toBe(ThemeToggle);
  });

  it("matches data-component id to PascalCase export name", () => {
    const ThemeToggle = () => h("button", null, "t");
    const Nav = () => h("nav", null);
    expect(resolveIslandExport({ ThemeToggle, Nav }, "theme-toggle")).toBe(ThemeToggle);
  });

  it("matches fuzzy id (copy-cmd → CopyCommand)", () => {
    const CopyCommand = () => h("code", null, "x");
    const Other = () => h("span", null);
    expect(resolveIslandExport({ CopyCommand, Other }, "copy-cmd")).toBe(CopyCommand);
  });

  it("returns null for empty / non-function modules", () => {
    expect(resolveIslandExport({}, null)).toBeNull();
    expect(resolveIslandExport({ value: 1 }, null)).toBeNull();
    expect(resolveIslandExport(null, null)).toBeNull();
  });
});

describe("initIslands — standalone manifest hydration", () => {
  beforeEach(() => {
    document.body.innerHTML = "";
    delete (window as any).__ISLAND_COMPONENTS__;
  });

  it("dynamic-imports the island via manifest[data-src] when the SPA registry misses", async () => {
    document.body.innerHTML =
      '<neutron-island data-component="Counter" data-client="load" ' +
      'data-props=\'{"start":5}\' data-src="/src/components/Counter.tsx">' +
      "<button>count:5</button></neutron-island>";

    const importer = vi.fn(async () => ({ default: Counter }));
    initIslands({ "/src/components/Counter.tsx": importer });

    await flush();

    expect(importer).toHaveBeenCalledTimes(1);
    const island = document.querySelector("neutron-island") as HTMLElement & {
      __neutronHydrated?: boolean;
    };
    expect(island.__neutronHydrated).toBe(true);

    const button = island.querySelector("button")!;
    expect(button.textContent).toBe("count:5");
    button.click();
    await flush();
    expect(button.textContent).toBe("count:6");
  });

  it("hydrates named-only exports (no default) from the island chunk", async () => {
    // Mirrors Rollup output for `export function ThemeToggle` — no default.
    function ThemeToggle() {
      const [n, setN] = useState(0);
      return h("button", { class: "theme-toggle", onClick: () => setN(n + 1) }, String(n));
    }

    document.body.innerHTML =
      '<neutron-island data-component="theme-toggle" data-client="load" ' +
      'data-props="{}" data-src="/src/components/ThemeToggle.tsx">' +
      '<button class="theme-toggle">0</button></neutron-island>';

    const importer = vi.fn(async () => ({ ThemeToggle }));
    initIslands({ "/src/components/ThemeToggle.tsx": importer });

    await flush();

    expect(importer).toHaveBeenCalledTimes(1);
    const island = document.querySelector("neutron-island") as HTMLElement & {
      __neutronHydrated?: boolean;
    };
    expect(island.__neutronHydrated).toBe(true);
    const button = island.querySelector("button")!;
    button.click();
    await flush();
    expect(button.textContent).toBe("1");
  });

  it("prefers the SPA registry over the manifest (back-compat)", async () => {
    document.body.innerHTML =
      '<neutron-island data-component="Counter" data-client="load" ' +
      'data-props="{}" data-src="/src/components/Counter.tsx">' +
      "<button>count:0</button></neutron-island>";

    (window as any).__ISLAND_COMPONENTS__ = { Counter };
    const importer = vi.fn(async () => ({ default: Counter }));
    initIslands({ "/src/components/Counter.tsx": importer });

    await flush();

    expect(importer).not.toHaveBeenCalled();
    const island = document.querySelector("neutron-island") as HTMLElement & {
      __neutronHydrated?: boolean;
    };
    expect(island.__neutronHydrated).toBe(true);
  });

  it('replaces server fallback markup cleanly for client="only" islands', async () => {
    document.body.innerHTML =
      '<neutron-island data-component="Counter" data-client="only" ' +
      'data-props=\'{"start":9}\' data-src="/src/components/Counter.tsx">' +
      '<div class="fallback">Loading…</div></neutron-island>';

    const importer = vi.fn(async () => ({ default: Counter }));
    initIslands({ "/src/components/Counter.tsx": importer });

    await flush();

    expect(importer).toHaveBeenCalledTimes(1);
    const island = document.querySelector("neutron-island") as HTMLElement & {
      __neutronHydrated?: boolean;
    };
    expect(island.__neutronHydrated).toBe(true);
    expect(island.querySelector(".fallback")).toBeNull();

    const button = island.querySelector("button")!;
    expect(button.textContent).toBe("count:9");
    button.click();
    await flush();
    expect(button.textContent).toBe("count:10");
  });
});

describe("router-owned islands", () => {
  beforeEach(() => {
    document.body.innerHTML = "";
    (window as any).__ISLAND_COMPONENTS__ = undefined;
  });

  // Regression: <Island> renders h("neutron-island", …, h(Component)), so the
  // router's full-tree hydrate already mounts every island component. If
  // initIslands() then hydrates the same container it creates a SECOND Preact
  // root over the same DOM — statics match so nothing looks wrong at first,
  // but each root inserts its own dynamic nodes (a percentage rendered as
  // "16%%", two progress bars). hydrateApp() claims them by setting
  // __neutronHydrated; this locks in that initIslands() honours the claim.
  it("skips islands already claimed by the app root", async () => {
    document.body.innerHTML = `
      <neutron-island data-island-id="i9" data-component="counter"
        data-client="load" data-props="{}" data-src="/src/components/Counter.tsx">
        <button>count:0</button>
      </neutron-island>`;

    const island = document.querySelector("neutron-island") as HTMLElement & {
      __neutronHydrated?: boolean;
    };
    island.__neutronHydrated = true; // what hydrateApp() does

    let imported = 0;
    initIslands({
      "/src/components/Counter.tsx": async () => {
        imported++;
        return { Counter };
      },
    });
    await flush();
    await flush();

    expect(imported).toBe(0);
    expect(island.querySelectorAll("button").length).toBe(1);
  });
});

describe("nested islands", () => {
  beforeEach(() => {
    document.body.innerHTML = "";
    (window as any).__ISLAND_COMPONENTS__ = undefined;
  });

  // <Island component={Outer}/> where Outer renders <Island component={Inner}/>:
  // hydrating Outer mounts Inner as part of its tree. A second root for an
  // inner marker would mount Inner twice over the same DOM.
  it("hydrates the outer island only; the inner marker belongs to it", async () => {
    const { Island } = await import("./island.js");
    const { useEffect } = await import("preact/hooks");
    let innerMounts = 0;
    function Inner() {
      useEffect(() => {
        innerMounts++;
      }, []);
      return h("span", null, "inner");
    }
    function Outer() {
      return h("div", null, h(Island, { component: Inner, client: "load", id: "Inner" }));
    }
    const { renderToString } = await import("preact-render-to-string");
    document.body.innerHTML = renderToString(h(Island, { component: Outer, client: "load", id: "Outer" }));
    (window as any).__ISLAND_COMPONENTS__ = { Outer, Inner };

    initIslands();
    await flush();
    await flush();

    // The nested <Island> renders inline (island.tsx): one marker, one root.
    const markers = Array.from(document.querySelectorAll("neutron-island")) as Array<
      HTMLElement & { __neutronHydrated?: boolean }
    >;
    expect(markers.length).toBe(1);
    expect(markers[0].__neutronHydrated).toBe(true);
    expect(innerMounts).toBe(1);
    expect(document.querySelectorAll("span").length).toBe(1);
  });

  // Regression: an island inside another island is part of the outer island's
  // client render. Hydrating it as well mounted a second Preact root over DOM
  // the outer root owns, so its content rendered twice.
  it("leaves a nested marker to the outer island", async () => {
    const Inner = () => h("span", { class: "inner" }, "inner");
    const Outer = () => h("div", null, h("neutron-island", { "data-client": "load" }, h(Inner, null)));
    document.body.innerHTML =
      '<neutron-island data-component="Outer" data-client="load" data-props="{}" data-src="/o.tsx">' +
      '<div><neutron-island data-component="Inner" data-client="load" data-props="{}" data-src="/i.tsx">' +
      '<span class="inner">inner</span></neutron-island></div></neutron-island>';

    const inner = vi.fn(async () => ({ default: Inner }));
    initIslands({ "/o.tsx": async () => ({ default: Outer }), "/i.tsx": inner });
    await flush();
    await flush();

    expect(inner).not.toHaveBeenCalled();
    expect(document.querySelectorAll("span.inner").length).toBe(1);
  });
});

describe('client="visible"', () => {
  // IntersectionObserver reports nothing for an element that generates no
  // box — a `display: contents` marker, the default (seo.ts). The stub
  // reports only boxed targets as intersecting, as browsers do.
  let observed: Element[] = [];
  let fire: () => void = () => {};
  beforeEach(() => {
    document.body.innerHTML = "";
    (window as any).__ISLAND_COMPONENTS__ = { Counter };
    observed = [];
    vi.stubGlobal(
      "IntersectionObserver",
      class {
        constructor(private callback: (entries: Array<{ target: Element; isIntersecting: boolean }>) => void) {
          fire = () =>
            this.callback(
              observed.map((target) => ({
                target,
                isIntersecting: getComputedStyle(target).display !== "contents",
              }))
            );
        }
        observe(target: Element) {
          observed.push(target);
        }
        disconnect() {}
      }
    );
  });

  it("hydrates a display: contents marker when its content scrolls into view", async () => {
    document.body.innerHTML =
      '<neutron-island style="display: contents" data-component="Counter" data-client="visible" data-props="{}">' +
      "<button>count:0</button></neutron-island>";
    initIslands();
    expect(observed.map((target) => target.tagName)).toEqual(["BUTTON"]);
    fire();
    await flush();
    const island = document.querySelector("neutron-island") as HTMLElement & { __neutronHydrated?: boolean };
    expect(island.__neutronHydrated).toBe(true);
    island.querySelector("button")!.click();
    await flush();
    expect(island.querySelector("button")!.textContent).toBe("count:1");
    vi.unstubAllGlobals();
  });

  it("observes the marker itself when it has a box, and the nearest boxed ancestor for text-only content", () => {
    document.body.innerHTML =
      '<neutron-island style="display: block" data-component="Counter" data-client="visible" data-props="{}"><button>count:0</button></neutron-island>' +
      '<section><neutron-island style="display: contents" data-component="Counter" data-client="visible" data-props="{}">text</neutron-island></section>';
    initIslands();
    expect(observed.map((target) => target.tagName)).toEqual(["NEUTRON-ISLAND", "SECTION"]);
    vi.unstubAllGlobals();
  });
});

describe("client=visible", () => {
  let observed: Element[];
  let trigger: (entries: Partial<IntersectionObserverEntry>[]) => void;

  beforeEach(() => {
    document.body.innerHTML = "";
    delete (window as any).__ISLAND_COMPONENTS__;
    observed = [];
    (globalThis as any).IntersectionObserver = class {
      constructor(cb: (entries: Partial<IntersectionObserverEntry>[]) => void) {
        trigger = cb;
      }
      observe(el: Element) {
        observed.push(el);
      }
      disconnect() {}
    };
  });
  afterEach(() => {
    delete (globalThis as any).IntersectionObserver;
  });

  // The marker is display:contents and has no box, so the observer must watch
  // its rendered children rather than the marker itself.
  it("observes the island's children and hydrates when one intersects", async () => {
    document.body.innerHTML =
      '<neutron-island style="display: contents" data-component="Counter" data-client="visible" ' +
      'data-props="{}" data-src="/c.tsx"><button>count:0</button></neutron-island>';
    const importer = vi.fn(async () => ({ default: Counter }));
    initIslands({ "/c.tsx": importer });

    expect(observed.map((el) => el.tagName)).toEqual(["BUTTON"]);
    expect(importer).not.toHaveBeenCalled();

    trigger([{ isIntersecting: true }]);
    await flush();
    expect(importer).toHaveBeenCalledTimes(1);
  });
});
