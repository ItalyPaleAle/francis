# Francis Docs

This folder contains the documentation for Francis, rendered with Hugo and deployed at [`https://gofrancis.dev`](https://gofrancis.dev). Vercel builds and serves the site, and the [Deploy docs](../.github/workflows/docs.yaml) workflow publishes to production when a release tag is pushed (excluding pre-releases such as `v1.2.0-rc.1`).

For manual deployments, run that workflow from `main` in the Actions tab and select the target ref and Vercel environment (`production` for `main` only, `preview`, or a custom environment).
