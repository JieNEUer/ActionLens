# ActionLens project website

This directory contains the static React + TypeScript introduction website for
ActionLens. Vite builds it into `dist/`; no Python service, API keys, or backend
server are required. The interactive examples run entirely in the browser.

## Local development and checks

Use Node.js **24 LTS** and **npm 11.6.2** (also pinned in CI). If necessary,
select it with `npm install --global npm@11.6.2`. Run these commands from `web/`:

```sh
npm ci
npm run dev
```

Before pushing changes:

```sh
npm run lint
npm test
npm run build
npm run preview
```

`lint` checks TypeScript types. `test` runs all existing `src/**/*.test.ts` tests
using Node's test runner through `tsx`. Commit both `package.json` and
`package-lock.json` when changing dependencies; CI installs with `npm ci`.
The lockfile includes the optional WASM bindings and their peer dependencies;
do not prune them based on the current operating system. When repairing a
lockfile, check it in a fresh Linux directory as well as on Windows. A dry run
with a different `--os` flag does not exercise the full Linux installation.
Vite, its plugins, Tailwind CSS, and the test tooling are development dependencies
and must be installed during the build (do not use `npm ci --omit=dev`).

## GitHub Pages deployment

The workflow is located at `../.github/workflows/deploy-web.yml`, relative to this
directory. It must stay in the **repository root's** `.github/workflows/` folder.
Push the whole ActionLens repository, including `web/`, to GitHub.

1. Open the repository on GitHub, then **Settings → Pages**.
2. Under **Build and deployment → Source**, select **GitHub Actions**.
3. Push these files to `main`. Alternatively, open **Actions → Deploy website to
   GitHub Pages → Run workflow**, select `main`, and run it manually.
4. Wait for both `build` and `deploy` to succeed. Open the URL shown in the
   `github-pages` deployment or **Settings → Pages**.

For `JieNEUer/ActionLens`, the default URL is:

<https://jieneuer.github.io/ActionLens/>

The workflow installs locked dependencies, checks types, runs tests, builds the
site, and uploads only `web/dist`. Pull requests targeting `main` run the same
checks without deploying. Changes to `web/**` or this workflow on `main` trigger
automatic redeployment. Production deployments are serialized to avoid
interrupting an active Pages deployment.

No repository secrets or personal access token are needed. Deployment uses
GitHub's built-in `GITHUB_TOKEN` with `pages: write` and `id-token: write` in the
deploy job. Repository or organization policies must allow GitHub Actions and
the official `actions/*` actions used in the workflow. If the `github-pages`
environment requires approval, approve the deployment under **Actions**, or
adjust its rules under **Settings → Environments → github-pages**.

Vite uses relative asset URLs (`base: './'`), so the single-page site supports
the case-sensitive `/ActionLens/` repository path and custom domains. Use Vite
imports for new assets rather than hardcoding root-relative `/src/...` URLs.
Navigation uses section anchors; no server-side routing fallback is needed.

Fonts currently load from Google Fonts. If that service is unavailable, the
configured system fonts provide a fallback; the website itself remains static.

If the repository's deployment branch is renamed, update the `push` and
`pull_request` branch filters and the deploy job's branch condition in the
workflow as well.
