import type { Page } from '@playwright/test'

import { EMBEDDED_URL, MANAGEMENT_TOKEN, STANDALONE_URL } from './cluster.mjs'
import { expect, heading, saveEndpoints, signIn, test } from './helpers'

// The e2e runtime and the standalone dashboard don't fetch the latest release, and they're development builds, so these tests answer for them
// The runtime still checks the token, since its real response is what gets changed

const release = {
    version: 'v1.5.0',
    link: 'https://github.com/ItalyPaleAle/francis/releases/tag/v1.5.0',
    releaseNotes: '## Fixes\n\n- Hosts **reconnect** after the runtime restarts\n- Fixed a race in `alarms`',
}

// serveLatest answers the page's request for the latest release, which a dashboard's own server answers
async function serveLatest(page: Page, dashboardURL: string, latest: object | null) {
    await page.route(`${dashboardURL}/latest.json`, (route) => route.fulfill({ json: latest }))
}

// serveVersion makes the cluster report the version, or answer 404 like a cluster from before the version endpoint
async function serveVersion(page: Page, version: string | null) {
    await page.route(`${EMBEDDED_URL}/api/v1/version`, async (route) => {
        const response = await route.fetch()
        if (version === null) {
            await route.fulfill({ response, status: 404, json: { code: 'notFound', message: 'no such route' } })
        } else {
            await route.fulfill({ response, json: { version } })
        }
    })
}

// notification finds the notification of a newer release
function notification(page: Page) {
    return page.getByText(/^Francis v[\d.]+ is available\./)
}

test('signing in to an outdated cluster tells of the newer release, which opens its notes', async ({ page }) => {
    await serveLatest(page, EMBEDDED_URL, release)
    await serveVersion(page, '1.4.2')
    await signIn(page)

    await expect(notification(page)).toHaveText('Francis v1.5.0 is available. This cluster runs v1.4.2.')

    // The notes are Markdown, which the dialog renders
    await page.getByRole('button', { name: "See what's new" }).click()
    const dialog = page.getByRole('dialog', { name: "What's new in Francis v1.5.0" })
    await expect(dialog.getByRole('heading', { name: 'Fixes' })).toBeVisible()
    await expect(dialog.getByRole('listitem')).toHaveText([
        'Hosts reconnect after the runtime restarts',
        'Fixed a race in alarms',
    ])
    await expect(dialog.locator('strong')).toHaveText('reconnect')

    // The release's page opens in a new tab
    const link = dialog.getByRole('link', { name: 'View the release on GitHub' })
    await expect(link).toHaveAttribute('href', release.link)
    await expect(link).toHaveAttribute('target', '_blank')

    // Closing the notes leaves the notification, which stays until it's dismissed
    await page.keyboard.press('Escape')
    await expect(dialog).toBeHidden()
    await expect(notification(page)).toBeVisible()
    await page.getByRole('button', { name: 'Dismiss' }).click()
    await expect(notification(page)).toBeHidden()
})

test('the notification comes with signing in, and goes with signing out', async ({ page }) => {
    await serveLatest(page, EMBEDDED_URL, release)
    await serveVersion(page, '1.4.2')
    await signIn(page)
    await expect(notification(page)).toBeVisible()

    // Reloading the page keeps the session, which isn't signing in again
    const versionRequests: string[] = []
    page.on('request', (req) => {
        if (req.url() === `${EMBEDDED_URL}/api/v1/version`) {
            versionRequests.push(req.url())
        }
    })
    await page.reload()
    await expect(heading(page)).toHaveText('Overview')
    await expect(page.getByText(/^Remote topology/)).toBeVisible()
    await expect(notification(page)).toBeHidden()
    expect(versionRequests).toEqual([])

    // Signing out leaves the cluster, and signing in again connects to it again
    await page.getByRole('button', { name: 'Sign out' }).click()
    await expect(page.getByLabel('API token')).toBeVisible()
    await signIn(page)
    await expect(notification(page)).toBeVisible()
    await page.getByRole('button', { name: 'Sign out' }).click()
    await expect(page.getByLabel('API token')).toBeVisible()
    await expect(notification(page)).toBeHidden()
})

test('a cluster on the latest release gets no notification', async ({ page }) => {
    await serveLatest(page, EMBEDDED_URL, release)
    await serveVersion(page, '1.5.0')

    const answered = page.waitForResponse(`${EMBEDDED_URL}/api/v1/version`)
    await signIn(page)
    await answered
    await expect(page.getByText(/^Remote topology/)).toBeVisible()
    await expect(notification(page)).toBeHidden()
})

test('a cluster that predates the version endpoint is older than v0.4.0', async ({ page }) => {
    await serveLatest(page, EMBEDDED_URL, { ...release, version: 'v0.4.0' })
    await serveVersion(page, null)
    await signIn(page)

    await expect(notification(page)).toHaveText('Francis v0.4.0 is available. This cluster runs an older release.')
})

test('the standalone dashboard asks its own server for the latest release, and the cluster for its version', async ({
    page,
}) => {
    // Only the standalone dashboard's server knows the latest release, so a page asking the cluster would find none
    await serveLatest(page, STANDALONE_URL, release)
    await serveVersion(page, '1.4.2')
    await saveEndpoints(page, [{ url: EMBEDDED_URL, name: 'E2E cluster' }])

    await page.goto(STANDALONE_URL)
    await page.getByRole('button', { name: 'E2E cluster' }).click()
    await page.getByLabel('API token').fill(MANAGEMENT_TOKEN)
    await page.getByRole('button', { name: 'Sign in' }).click()
    await expect(heading(page)).toHaveText('Overview')

    await expect(notification(page)).toHaveText('Francis v1.5.0 is available. This cluster runs v1.4.2.')
})
