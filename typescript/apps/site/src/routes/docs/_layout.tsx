import { getCollection } from "@neutron-build/core";
import { SearchShell } from "../../components/docs/SearchShell";

interface DocEntry {
  slug: string;
  data: { title: string; description?: string };
}

interface DocsLayoutProps {
  children: any;
  data?: { entries?: DocEntry[]; currentPath?: string };
  currentPath?: string;
}

// Layout loader: feed the docs collection to the client-side Search island.
export async function loader({ request }: { request: Request }) {
  const docs = await getCollection("docs");
  const entries: DocEntry[] = docs.map((d: any) => ({
    slug: d.slug,
    data: { title: d.data.title, description: d.data.description },
  }));
  return { entries, currentPath: new URL(request.url).pathname.replace(/\/$/, "") || "/" };
}

export const docsNavigation = [
  {
    label: "Getting Started",
    items: [
      {
        label: "Installation",
        link: "/docs/getting-started/installation",
      },
      {
        label: "Project Structure",
        link: "/docs/getting-started/project-structure",
      },
      {
        label: "Your First Route",
        link: "/docs/getting-started/your-first-route",
      },
    ],
  },
  {
    label: "Routing",
    items: [
      {
        label: "File Conventions",
        link: "/docs/routing/file-conventions",
      },
      { label: "Static Routes", link: "/docs/routing/static-routes" },
      { label: "App Routes", link: "/docs/routing/app-routes" },
      { label: "Dynamic Routes", link: "/docs/routing/dynamic-routes" },
      { label: "Nested Layouts", link: "/docs/routing/nested-layouts" },
      {
        label: "Error Boundaries",
        link: "/docs/routing/error-boundaries",
      },
      {
        label: "Internationalization",
        link: "/docs/routing/internationalization",
      },
    ],
  },
  {
    label: "Data",
    items: [
      { label: "Loaders", link: "/docs/data/loaders" },
      { label: "Actions", link: "/docs/data/actions" },
      { label: "Forms", link: "/docs/data/forms" },
      { label: "Revalidation", link: "/docs/data/revalidation" },
      { label: "Type Safety", link: "/docs/data/type-safety" },
    ],
  },
  {
    label: "Data Layer",
    items: [
      { label: "Overview", link: "/docs/data-layer/overview" },
      { label: "Dragonfly", link: "/docs/data-layer/dragonfly" },
      {
        label: "Database & Drizzle",
        link: "/docs/data-layer/database",
      },
      { label: "Caching Loaders", link: "/docs/data-layer/caching" },
    ],
  },
  {
    label: "Rendering",
    items: [
      {
        label: "Static Rendering",
        link: "/docs/rendering/static-rendering",
      },
      {
        label: "Server-Side Rendering",
        link: "/docs/rendering/server-side-rendering",
      },
      { label: "Islands", link: "/docs/rendering/islands" },
      {
        label: "View Transitions",
        link: "/docs/rendering/view-transitions",
      },
    ],
  },
  {
    label: "Content",
    items: [
      {
        label: "Content Collections",
        link: "/docs/content/content-collections",
      },
      { label: "Schemas", link: "/docs/content/schemas" },
      { label: "Markdown & MDX", link: "/docs/content/markdown-mdx" },
      { label: "CMS", link: "/docs/content/cms" },
    ],
  },
  {
    label: "Middleware",
    items: [
      {
        label: "Global Middleware",
        link: "/docs/middleware/global-middleware",
      },
      {
        label: "Route Middleware",
        link: "/docs/middleware/route-middleware",
      },
      {
        label: "Request Context",
        link: "/docs/middleware/request-context",
      },
    ],
  },
  {
    label: "Deployment",
    items: [
      { label: "Adapters", link: "/docs/deployment/adapters" },
      { label: "Node.js", link: "/docs/deployment/node" },
      { label: "Cloudflare", link: "/docs/deployment/cloudflare" },
      { label: "Vercel", link: "/docs/deployment/vercel" },
      { label: "Netlify", link: "/docs/deployment/netlify" },
      { label: "Docker", link: "/docs/deployment/docker" },
      {
        label: "Static Hosting",
        link: "/docs/deployment/static-hosting",
      },
    ],
  },
  {
    label: "Configuration",
    items: [
      {
        label: "neutron.config.ts",
        link: "/docs/configuration/neutron-config",
      },
      { label: "TypeScript", link: "/docs/configuration/typescript" },
      {
        label: "Environment Variables",
        link: "/docs/configuration/environment-variables",
      },
    ],
  },
  {
    label: "API Reference",
    items: [
      { label: "Route Exports", link: "/docs/api/route-exports" },
      { label: "Components", link: "/docs/api/components" },
      { label: "Hooks", link: "/docs/api/hooks" },
      {
        label: "Server Utilities",
        link: "/docs/api/server-utilities",
      },
      { label: "Content API", link: "/docs/api/content-api" },
    ],
  },
  {
    label: "Modeling & Verification",
    items: [
      { label: "Architecture", link: "/docs/modeling/architecture" },
      { label: "Simulation", link: "/docs/modeling/modelica" },
      { label: "Verification tools", link: "/docs/verification/overview" },
      { label: "Kani", link: "/docs/verification/kani" },
      { label: "Shuttle", link: "/docs/verification/shuttle" },
      { label: "Verus", link: "/docs/verification/verus" },
      { label: "Lean 4", link: "/docs/verification/lean4" },
      { label: "Quint", link: "/docs/verification/quint" },
    ],
  },
  {
    label: "Nucleus",
    items: [
      { label: "Overview", link: "/docs/nucleus/overview" },
      { label: "Quick Start", link: "/docs/nucleus/quickstart" },
      { label: "SQL", link: "/docs/nucleus/sql" },
      { label: "Key-Value", link: "/docs/nucleus/key-value" },
      { label: "Vector Search", link: "/docs/nucleus/vector" },
      { label: "Documents", link: "/docs/nucleus/document" },
      { label: "Graph", link: "/docs/nucleus/graph" },
      { label: "Full-Text Search", link: "/docs/nucleus/fulltext" },
      { label: "Time Series", link: "/docs/nucleus/timeseries" },
      { label: "Columnar", link: "/docs/nucleus/columnar" },
      { label: "Blob Storage", link: "/docs/nucleus/blob" },
      { label: "Datalog", link: "/docs/nucleus/datalog" },
      { label: "Streams", link: "/docs/nucleus/streams" },
      { label: "Geospatial", link: "/docs/nucleus/geo" },
      { label: "Configuration", link: "/docs/nucleus/configuration" },
      { label: "PubSub", link: "/docs/nucleus/pubsub" },
      {
        label: "Change Data Capture",
        link: "/docs/nucleus/cdc",
      },
      { label: "Security", link: "/docs/nucleus/security" },
      { label: "Replication", link: "/docs/nucleus/replication" },
    ],
  },
  {
    label: "Rust Framework",
    items: [
      { label: "Overview", link: "/docs/rust/overview" },
      { label: "Quick Start", link: "/docs/rust/quickstart" },
      { label: "Routing", link: "/docs/rust/routing" },
      { label: "Middleware", link: "/docs/rust/middleware" },
      { label: "Authentication", link: "/docs/rust/authentication" },
      { label: "Database", link: "/docs/rust/database" },
      { label: "WebSocket & SSE", link: "/docs/rust/realtime" },
      { label: "Crates", link: "/docs/rust/crates" },
      { label: "Deployment", link: "/docs/rust/deployment" },
    ],
  },
  {
    label: "Go Framework",
    items: [
      { label: "Overview", link: "/docs/go/overview" },
      { label: "Quick Start", link: "/docs/go/quickstart" },
      { label: "Routing", link: "/docs/go/routing" },
      { label: "Middleware", link: "/docs/go/middleware" },
      { label: "Database", link: "/docs/go/database" },
      { label: "Real-Time", link: "/docs/go/realtime" },
      { label: "Jobs & Schedules", link: "/docs/go/jobs" },
      { label: "Authentication", link: "/docs/go/authentication" },
      { label: "Deployment", link: "/docs/go/deployment" },
    ],
  },
  {
    label: "Python Framework",
    items: [
      { label: "Overview", link: "/docs/python/overview" },
      { label: "Quick Start", link: "/docs/python/quickstart" },
      { label: "Routing", link: "/docs/python/routing" },
      { label: "Database", link: "/docs/python/database" },
      { label: "Middleware", link: "/docs/python/middleware" },
      { label: "Real-Time", link: "/docs/python/realtime" },
      { label: "Deployment", link: "/docs/python/deployment" },
    ],
  },
  {
    label: "Elixir Framework",
    items: [
      { label: "Overview", link: "/docs/elixir/index" },
      { label: "Getting Started", link: "/docs/elixir/getting-started" },
      { label: "Nucleus", link: "/docs/elixir/nucleus" },
      { label: "Real-Time", link: "/docs/elixir/realtime" },
    ],
  },
  {
    label: "CLI",
    items: [
      { label: "Overview", link: "/docs/cli/overview" },
      { label: "Commands", link: "/docs/cli/commands" },
      { label: "Multi-service applications", link: "/docs/cli/applications" },
    ],
  },
  {
    label: "Studio",
    items: [
      { label: "Overview", link: "/docs/studio/overview" },
      { label: "Query Editor", link: "/docs/studio/query-editor" },
      {
        label: "Schema Designer",
        link: "/docs/studio/schema-designer",
      },
    ],
  },
  {
    label: "Native (iOS/Android)",
    items: [
      { label: "Overview", link: "/docs/native/overview" },
      { label: "Components", link: "/docs/native/components" },
      { label: "Routing", link: "/docs/native/routing" },
      { label: "NeutronWind", link: "/docs/native/styling" },
      { label: "Turbo Modules", link: "/docs/native/turbomodules" },
    ],
  },
  {
    label: "Zig",
    items: [
      { label: "Overview", link: "/docs/zig/overview" },
      { label: "Quickstart", link: "/docs/zig/quickstart" },
      { label: "Layers", link: "/docs/zig/layers" },
      { label: "Nucleus Client", link: "/docs/zig/nucleus-client" },
    ],
  },
  {
    label: "Julia",
    items: [
      { label: "Overview", link: "/docs/julia/overview" },
      { label: "Nucleus Client", link: "/docs/julia/nucleus-client" },
      { label: "Ecosystem Extensions", link: "/docs/julia/ecosystem" },
    ],
  },
  {
    label: "Mojo",
    items: [
      { label: "Overview", link: "/docs/mojo/overview" },
      { label: "Tensors & Kernels", link: "/docs/mojo/tensors" },
      { label: "Quantization", link: "/docs/mojo/quantization" },
      { label: "Inference", link: "/docs/mojo/inference" },
    ],
  },
];

export default function DocsLayout({
  children,
  data,
  currentPath = "",
}: DocsLayoutProps) {
  const path = currentPath || data?.currentPath || "";
  const isLanding = path === "/docs";

  return (
    <div class={`docs-shell${isLanding ? " docs-shell--landing" : ""}`}>
        {!isLanding && <aside class="docs-sidebar">
          <div class="docs-sidebar__inner">
            <input class="docs-sidebar__toggle" type="checkbox" id="docs-navigation" />
            <label class="docs-sidebar__toggle-label" for="docs-navigation">
              Browse documentation <span aria-hidden="true">+</span>
            </label>
            <div class="docs-sidebar__panel">
              <div class="docs-sidebar__header">
                <a class="docs-sidebar__home" href="/docs">Documentation</a>
                <span>Neutron reference</span>
              </div>
              <SearchShell entries={data?.entries} />
              <nav class="docs-sidebar__nav" aria-label="Documentation">
                {docsNavigation.map((section) => {
                  const sectionActive = section.items.some((item) => item.link === path);
                  return (
                    <details class="docs-sidebar__section" open={sectionActive} key={section.label}>
                      <summary>{section.label}</summary>
                      <div class="docs-sidebar__items">
                        {section.items.map((item) => (
                          <a
                            href={item.link}
                            aria-current={path === item.link ? "page" : undefined}
                            key={item.link}
                          >
                            {item.label}
                          </a>
                        ))}
                      </div>
                    </details>
                  );
                })}
              </nav>
            </div>
          </div>
        </aside>}
        <main id="main-content" class="docs-main">
          <div class="docs-content-wrapper">{children}</div>
        </main>
    </div>
  );
}
