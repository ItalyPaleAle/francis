package demo

import (
	"context"

	"github.com/italypaleale/francis/internal/buildinfo"
	"github.com/italypaleale/francis/internal/updatecheck"
)

// outdatedVersion is the version the demo reports when an update is available, which is older than sampleRelease
const outdatedVersion = "1.4.2"

// sampleRelease is the latest release the demo reports when an update is available, with notes that use the Markdown the dashboard renders
var sampleRelease = updatecheck.Release{
	Version: "v1.5.0",
	Link:    "https://github.com/ItalyPaleAle/francis/releases",
	ReleaseNotes: "This release adds workflow timers and speeds up the management API.\n\n" +
		"## Breaking changes\n\n" +
		"- **Breaking:** `bootstrap.hostPSK` must be at least 32 bytes\n" +
		"- **Breaking:** cron job names can no longer contain dots\n\n" +
		"## New features\n\n" +
		"- Workflows can wait on durable timers with `ctx.Sleep`\n" +
		"- The dashboard shows the [release notes](https://gofrancis.dev) of new releases\n\n" +
		"## Fixes\n\n" +
		"- Hosts no longer reconnect in a loop after the runtime restarts\n" +
		"- Fixed a race when two runtimes renew the same alarm lease\n\n" +
		"```yaml\nmanagement:\n  disableUpdateChecks: true\n```",
}

// demoVersion is the version of Francis that the demo's management API reports
func demoVersion(opts Options) string {
	if opts.UpdateAvailable {
		return outdatedVersion
	}
	return buildinfo.AppVersion
}

// demoLatestRelease reports the sample latest release when an update is available, and nothing otherwise
func demoLatestRelease(opts Options) func(ctx context.Context) (updatecheck.Release, bool) {
	if !opts.UpdateAvailable {
		return nil
	}
	return func(context.Context) (updatecheck.Release, bool) {
		return sampleRelease, true
	}
}
