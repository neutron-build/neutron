import { h } from "preact";
import { useContext } from "preact/hooks";
import type { AnyJsxElement } from "./jsx-agnostic.js";
import { InsideIsland } from "./island-context.js";

type ClientDirective = "load" | "visible" | "idle" | "media" | "only";

interface IslandProps {
  component: preact.FunctionComponent<any> | null;
  client: ClientDirective;
  id?: string;
  media?: string;
  /**
   * Optional server-rendered placeholder for `client="only"` islands while the
   * client bundle loads. Stripped from serialized `data-props` and replaced on
   * mount when the island renders in the browser.
   */
  fallback?: any;
  /**
   * Resolved root-relative module id of the island component, injected by the
   * neutron Vite plugin (e.g. "/src/components/Counter.tsx"). Used by the
   * standalone islands runtime to dynamic-import the component's code-split
   * chunk via the `virtual:neutron-islands` manifest. Never rendered as a DOM
   * attribute under its prop name.
   */
  __src?: string;
  /**
   * Original local component name preserved by the SSR transform when a
   * `client="only"` island's component import is stripped on the server.
   * Never rendered as a DOM attribute under its prop name.
   */
  __componentName?: string;
  [key: string]: unknown;
}

const isServer = typeof window === "undefined";
let islandCounter = 0;
const componentIdMap = new WeakMap<preact.FunctionComponent<any>, string>();
const componentNameCounts = new Map<string, number>();

function IslandComponent({
  component: Component,
  client,
  id,
  media,
  fallback,
  __src,
  __componentName,
  ...props
}: IslandProps) {
  // Nested island: render the component inline as part of the outer island.
  // Emitting another marker would let the runtime hydrate it a second time.
  // A `client="only"` nested island still skips SSR execution on the server.
  if (useContext(InsideIsland)) {
    if (isServer && client === "only") {
      return fallback ?? (props as { children?: unknown }).children ?? null;
    }
    return Component ? h(Component, props) : null;
  }

  const islandId = `island-${islandCounter++}`;
  const componentId = resolveComponentId(Component, id ?? __componentName);

  // Client: register component for hydration
  if (!isServer && Component) {
    window.__ISLAND_COMPONENTS__ = window.__ISLAND_COMPONENTS__ || {};
    const existing = window.__ISLAND_COMPONENTS__[componentId];
    if (existing && existing !== Component) {
      console.warn(
        `[Neutron] Island id collision "${componentId}". Pass a unique id prop to <Island ... />.`
      );
    }
    window.__ISLAND_COMPONENTS__[componentId] = Component;
  }

  const serializableProps =
    client === "only"
      ? omitNonSerializableFallbackChildren(props)
      : props;

  // `client="only"` never executes the component during SSR — browser-only
  // components (WebGL/MapLibre, IndexedDB, window/document APIs) stay off the
  // server render path and mount fresh in the browser.
  const markerChildren =
    isServer && client === "only"
      ? (fallback ?? (props as { children?: unknown }).children ?? null)
      : Component
        ? h(InsideIsland.Provider, { value: true }, h(Component, props))
        : (fallback ?? null);

  // Render island marker + content
  return h(
    "neutron-island",
    {
      "data-island-id": islandId,
      "data-component": componentId,
      "data-client": client,
      "data-props": safeSerializeProps(serializableProps),
      ...(media ? { "data-media": media } : {}),
      ...(__src ? { "data-src": __src } : {}),
    },
    markerChildren as preact.ComponentChildren
  );
}

function omitNonSerializableFallbackChildren(
  props: Record<string, unknown>
): Record<string, unknown> {
  if (!("children" in props)) return props;
  const { children: _children, ...rest } = props;
  return rest;
}

function resolveComponentId(
  component: preact.FunctionComponent<any> | null | undefined,
  explicitId?: string
): string {
  if (explicitId) {
    return explicitId;
  }

  if (!component) {
    return "Component";
  }

  const existing = componentIdMap.get(component);
  if (existing) {
    return existing;
  }

  const baseName = (component as any).displayName || (component as any).name || "Component";
  const nextIndex = (componentNameCounts.get(baseName) || 0) + 1;
  componentNameCounts.set(baseName, nextIndex);
  const generatedId = nextIndex === 1 ? baseName : `${baseName}#${nextIndex}`;
  componentIdMap.set(component, generatedId);
  return generatedId;
}

function safeSerializeProps(props: Record<string, unknown>): string {
  try {
    return JSON.stringify(props);
  } catch {
    return "{}";
  }
}

/**
 * Island component for progressive hydration
 *
 * Usage:
 * ```tsx
 * import Counter from "./Counter.js";
 * <Island component={Counter} client="load" count={0} />
 * ```
 *
 * Typed for both JSX runtimes the framework supports, `preact` and
 * `react-compat`: the element an island renders is runtime-specific (a Preact
 * VNode is not a React ReactNode, so React's JSX types rejected `<Island>`),
 * the props are not. Returns {@link AnyJsxElement}, which both runtimes'
 * JSX element checks accept; the props stay strict.
 */
export const Island = IslandComponent as unknown as (props: IslandProps) => AnyJsxElement | null;

export type { ClientDirective };
export type { IslandProps };

// Global registry
declare global {
  interface Window {
    __ISLAND_COMPONENTS__?: Record<string, preact.FunctionComponent<any>>;
  }
}
