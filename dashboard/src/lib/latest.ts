import latestDocument from './latest.json'

// LatestRelease is the latest stable release of Francis, in the format the docs site publishes at /latest
export type LatestRelease = {
    version: string
    link: string
    releaseNotes?: string
}

// latest is the latest release at the time the hosted dashboard was built, which the hosted build writes into latest.json
// The file in the source tree holds null, so every other build has no latest release compiled in
export const latest: LatestRelease | null = latestDocument

// parseLatestRelease checks the latest release before the page shows its notes and links to it
// A link that isn't https is refused, since the page puts it in an href
export function parseLatestRelease(value: unknown): LatestRelease | null {
    if (typeof value !== 'object' || value === null) {
        return null
    }

    const { version, link, releaseNotes } = value as Record<string, unknown>
    if (typeof version !== 'string' || typeof link !== 'string') {
        return null
    }
    try {
        if (new URL(link).protocol !== 'https:') {
            return null
        }
    } catch {
        return null
    }

    const release: LatestRelease = { version, link }
    if (typeof releaseNotes === 'string' && releaseNotes.trim() !== '') {
        release.releaseNotes = releaseNotes
    }
    return release
}
