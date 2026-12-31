# RuaPC landing page

A single, dependency-free static page for RuaPC. It is deployed from this
directory by [`.github/workflows/pages.yml`](../.github/workflows/pages.yml).

## Preview locally

```bash
python3 -m http.server 4173 --directory site
```

Open <http://127.0.0.1:4173/>. Relative asset paths also make the page work
under the project Pages prefix (`/ruapc/`).

## Validate

```bash
python3 site/scripts/check-site.py
```

The checker verifies local links and assets, in-page anchors, duplicate ids,
ARIA references, required social metadata and the canonical URL. CI runs it before each
deployment and on pull requests that change `site/` or the Pages workflow.

## Deploy

1. In the repository, open **Settings → Pages → Build and deployment** and set
   **Source** to **GitHub Actions**. This is a one-time repository setting; the
   workflow token cannot enable Pages on its own.
2. Push a change to `site/` or the Pages workflow on `main`, or run the
   **Landing page** workflow manually on `main` from the Actions tab.

The site publishes at <https://sf-zhou.github.io/ruapc/>. Pull requests run the
checker but do not deploy.

## Structure

| Path | Purpose |
|---|---|
| `index.html` | The complete page and its metadata. |
| `assets/styles.css` | Design tokens, layout, motion and responsive rules. |
| `assets/main.js` | Transport preview, code tabs, copy buttons, navigation, reveals and new-tab hints. |
| `assets/fonts/` | Self-hosted Bricolage Grotesque, Instrument Serif and IBM Plex Mono, with their OFL licenses. |
| `assets/img/` | Optimized mascot and social preview artwork. |
| `scripts/check-site.py` | Dependency-free pre-deploy validation. |
| `robots.txt`, `sitemap.xml` | Crawler metadata for the project Pages URL. |

There is no build step. The workflow stages `site/` as-is, excluding this
README and the checker, then uploads it as the Pages artifact.

## Updating

- The release version appears in the hero eyebrow, both install commands
  (including copy text and accessible labels), both docs.rs links and
  structured data.
  Update them together when the crate version changes. Keep the OG artwork
  free of release version numbers.
- The hero headline, social card, title/description and structured data carry
  the current positioning. Update them together when the core story changes.
- The three code tabs form one `src/main.rs`. Run them together with the
  [example dependencies](../README.md#example) after editing the snippets.
- The "Measured on two hosts" panel summarizes
  [`docs/benchmark-results.md`](../docs/benchmark-results.md). Refresh the
  release, revision, date, concurrency and results together after a new
  two-host run.
- The "Wrap every call" section summarizes
  [`docs/middleware.md`](../docs/middleware.md) and
  [`docs/builtin-services.md#unary-http-request-metadata`](../docs/builtin-services.md#unary-http-request-metadata).
  Its snippet extends the three tabs with application-supplied credentials
  and a `verify_credentials(&[u8]) -> Option<Principal>` function. Keep both
  buffer attachments on the `uppercase` call.
- The "QoS per request" strip and "RDMA under control" card summarize
  [`docs/rdma-connection.md`](../docs/rdma-connection.md) and
  [`docs/rdma-capacity.md`](../docs/rdma-capacity.md). Keep settings and names
  aligned with those guides.
- The "Shared client RDMA pool on Linux" strip summarizes
  [`docs/rdma-manager.md`](../docs/rdma-manager.md). Keep its capabilities and
  names aligned with that guide.
- Landing-page updates ship with the next release; do not add an "on `main`"
  banner for unreleased features.
- Keep landing-page copy concise and the toolkit compact: state the core idea
  in the hero, leave enhancements to later sections, lead with the main claim
  and one concrete point, and leave parameter lists, defaults and edge cases
  to the linked guides.
- The canonical URL, Open Graph metadata, sitemap and `robots.txt` use
  `https://sf-zhou.github.io/ruapc/`. Update all of them (and the root README
  link) together if the site moves to a custom domain.
- Font files are self-hosted to avoid third-party requests. Keep the OFL
  license files next to them.
- To regenerate the mascot WebP assets from `docs/logo.png`, use Pillow or a
  comparable image tool; do not link the original 1.6 MB PNG from the page.
