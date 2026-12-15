# neutron.build

This directory contains the public Neutron documentation and marketing site.
The site is built before deployment and served as static files by Caddy through Teploy.

From the `typescript/` directory:

```bash
pnpm install --frozen-lockfile
pnpm --filter @neutron-build/create build
pnpm --filter @neutron-build/core build
pnpm --filter @neutron-build/cli build
pnpm --dir apps/site build
```

Then run `teploy plan --project-dir typescript/apps/site` from the repository
root and deploy with `teploy deploy --project-dir typescript/apps/site`.
The site's `.teployignore` includes the generated, gitignored `dist/` directory
in the remote Docker build context. Check the live page after deploying; a
source merge alone does not publish new documentation.

## Security headers

The `Caddyfile` sets HSTS, a Content-Security-Policy and the usual hardening
headers. Scripts are allowed by hash only, so `pnpm build` ends with
`scripts/check-csp.mjs`, which fails if any built page has an inline script,
event handler, `javascript:` URL or external origin the policy doesn't allow.
When `@neutron-build/core` changes an inline script, copy the hash the check
prints into `script-src` and drop the hash it reports as unused.
