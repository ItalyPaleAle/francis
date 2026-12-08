# Development

## Cutting a release

Before tagging a new version, check the places in the documentation that mention a specific version, and update them when they are out of date:

- The container image tag in the `docker run` and Docker Compose examples in `docs/content/docs/deploying-the-runtime.md` and `docs/content/docs/backup-and-restore.md`: it is a major-version tag (such as `ghcr.io/italypaleale/francis:0`), so change it when the major version changes
- The Helm chart `--version` in the `helm install` examples in `docs/content/docs/deploying-the-runtime.md`: set it to the latest stable release, which the release workflow also uses as the chart version (the tag without the `v` prefix)

Run `grep -rnE 'francis:[0-9]|--version [0-9]' docs` to find them.
