import { getVersion, isApiError } from './api'
import { isHosted } from './endpoints.svelte'
import { formatVersion } from './format'
import { type LatestRelease, latest, parseLatestRelease } from './latest'
import { session } from './session.svelte'
import { dismissToast, notify } from './toasts.svelte'
import { isUpdateAvailable } from './versions'

// loadLatestRelease returns the latest release of Francis, or null when it's unknown
// The hosted build has it compiled in, while a runtime or "francis dashboard" fetches it from gofrancis.dev and serves it next to the page
async function loadLatestRelease(): Promise<LatestRelease | null> {
    if (isHosted) {
        return latest
    }

    try {
        const res = await fetch('/latest.json', {
            headers: { Accept: 'application/json' },
            cache: 'no-store',
            credentials: 'omit',
        })
        if (!res.ok) {
            return null
        }
        return parseLatestRelease(await res.json())
    } catch {
        // Without the latest release the dashboard only misses telling the user about it
        return null
    }
}

// loadClusterVersion returns the version of Francis the cluster runs, null when it predates the endpoint that reports it, and undefined when that's unknown
async function loadClusterVersion(): Promise<string | null | undefined> {
    try {
        const res = await getVersion()
        return res.version
    } catch (err) {
        if (isApiError(err) && err.status === 404) {
            return null
        }
        return undefined
    }
}

class Updates {
    // release is the newer release the cluster can upgrade to, and null when there's none or it's unknown
    release = $state.raw<LatestRelease | null>(null)
    // notesOpen shows the release notes of the newer release
    notesOpen = $state(false)

    private toastId: number | null = null

    // check looks for a release newer than the one the cluster runs, and tells the user about it with a notification that opens its release notes
    // It runs when the user signs in to a cluster, so reloading the page doesn't show the notification again
    async check() {
        this.clear()

        // The user may sign out, or into another cluster, while the requests are in flight, and the answers are then about a cluster they left
        const token = session.token
        const [release, clusterVersion] = await Promise.all([loadLatestRelease(), loadClusterVersion()])
        if (session.token !== token || !token || !release || clusterVersion === undefined) {
            return
        }
        if (!isUpdateAvailable(release.version, clusterVersion)) {
            return
        }

        // Clusters from before v0.4.0 don't report their version
        const running = clusterVersion === null ? 'an older release' : formatVersion(clusterVersion)
        this.release = release
        this.toastId = notify(`Francis ${release.version} is available. This cluster runs ${running}.`, 'neutral', {
            persistent: true,
            action: {
                label: "See what's new",
                run: () => {
                    this.notesOpen = true
                },
            },
        })
    }

    // clear hides the notification and the release notes, which belong to the cluster the user was last signed in to
    // Toasts only show while signed in, so a notification left from another cluster is cleared when the next check starts
    private clear() {
        if (this.toastId !== null) {
            dismissToast(this.toastId)
            this.toastId = null
        }
        this.release = null
        this.notesOpen = false
    }
}

export const updates = new Updates()
