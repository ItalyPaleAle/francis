// Version is a semantic version, without the build metadata that doesn't count when comparing versions
interface Version {
    major: number
    minor: number
    patch: number
    prerelease: boolean
}

// A release such as "1.2.3" or "v1.2.3", a prerelease such as "1.2.3-rc.1", or a Go pseudo-version such as "1.2.4-0.20261208100000-abcdef123456"
const versionPattern = /^v?(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(-[0-9A-Za-z.-]+)?(\+[0-9A-Za-z.-]+)?$/

// parseVersion parses a version, and returns null for a development build such as "canary" or "edge"
export function parseVersion(value: string): Version | null {
    const match = versionPattern.exec(value.trim())
    if (!match) {
        return null
    }
    return {
        major: Number(match[1]),
        minor: Number(match[2]),
        patch: Number(match[3]),
        prerelease: match[4] !== undefined,
    }
}

// beforeVersionEndpoint stands for a cluster that predates GET /api/v1/version, added in v0.4.0, which it answers with 404
// It's the lowest prerelease of v0.4.0, so such a cluster is older than v0.4.0 and every release after it, and its age isn't known beyond that
const beforeVersionEndpoint = '0.4.0-0'

// isUpdateAvailable reports whether the latest release is newer than the version of Francis the cluster runs
// clusterVersion is null for a cluster that predates the endpoint reporting it, and a development build never has an update
export function isUpdateAvailable(latest: string, clusterVersion: string | null): boolean {
    const l = parseVersion(latest)
    const c = parseVersion(clusterVersion ?? beforeVersionEndpoint)
    if (!l || !c || l.prerelease) {
        return false
    }

    const diff = l.major - c.major || l.minor - c.minor || l.patch - c.patch
    if (diff !== 0) {
        return diff > 0
    }

    // A release is newer than its own prereleases
    return c.prerelease
}
