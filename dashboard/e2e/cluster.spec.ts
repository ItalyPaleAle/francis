import { SEED_HOST_ADDRESS } from './cluster.mjs'
import { api, columnCell, expect, filterButton, heading, hostID, test, useToken } from './helpers'

test.beforeEach(async ({ page }) => {
    await useToken(page)
})

test('the overview summarizes the cluster', async ({ page }) => {
    await page.goto('/')
    await expect(page.getByText(/^Remote topology · observed/)).toBeVisible()
    await expect(page.getByText('Runtime replicas', { exact: true })).toBeVisible()

    // A new cluster starts at the latest feature level, which is 2
    const floor = page.getByText('Feature floor', { exact: true }).locator('..')
    await expect(floor.getByText('2', { exact: true })).toBeVisible()
    await expect(floor.getByText('All features enabled')).toBeVisible()

    // The seeded instances show in the workflow table, linked to the filtered instance list
    const row = page.getByRole('row', { name: /checkout/ })
    await expect(row).toBeVisible()
    await row.getByRole('link', { name: 'checkout', exact: true }).click()
    await expect(heading(page)).toHaveText('checkout')
})

test('the overview counts the actor types and links to their list', async ({ page }) => {
    await page.goto('/')
    const actors = page.locator('section', { has: page.getByRole('heading', { name: 'Actors', exact: true }) })
    const types = actors.getByText('Types', { exact: true }).locator('..')

    // The seeded host serves the checkout workflow, whose actor types are built in
    await expect(types.getByText(/^\d+ built-in$/)).toBeVisible()
    await types.getByRole('link').click()
    await expect(heading(page)).toHaveText('Actor types')
})

test('the overview leaves out what runtimes before v0.4.0 do not report', async ({ page }) => {
    // Hosted dashboards can connect to older runtimes that omit featureLevels and actorTypes
    await page.route('**/api/v1/cluster/summary', async (route) => {
        const response = await route.fetch()
        const { featureLevels, actorTypes, ...summary } = await response.json()
        expect(featureLevels).toBeDefined()
        expect(actorTypes).toBeDefined()
        await route.fulfill({ response, json: summary })
    })

    await page.goto('/')
    const main = page.getByRole('main')
    await expect(main.getByText('Runtime replicas', { exact: true })).toBeVisible()
    await expect(main.getByText('Placements', { exact: true })).toBeVisible()
    await expect(main.getByText('Feature floor', { exact: true })).toBeHidden()
    await expect(main.getByText('Types', { exact: true })).toBeHidden()
})

test('the overview links each job status to the filtered list', async ({ page }) => {
    await page.goto('/')
    await page.getByText('Dead', { exact: true }).locator('..').getByRole('link').click()
    await expect(page).toHaveURL('/jobs?status=dead')
    await expect(filterButton(page, 'Status')).toHaveText('dead')
})

test('hosts list their state and link to their page', async ({ page }) => {
    const id = await hostID()
    await page.goto('/hosts')

    const row = page.getByRole('row', { name: new RegExp(id) })
    await expect(row.getByText('connected', { exact: true })).toBeVisible()
    await expect(row.getByText(SEED_HOST_ADDRESS)).toBeVisible()
    await expect(await columnCell(row, 'Feature level')).toHaveText('2')

    // Filtering by a state no host is in shows an empty list
    await page.getByRole('link', { name: 'Unreachable', exact: true }).click()
    await expect(page).toHaveURL('/hosts?state=unreachable')
    await expect(page.getByText('No host is unreachable.')).toBeVisible()

    await page.getByRole('link', { name: 'All', exact: true }).click()
    await page.getByRole('link', { name: id, exact: true }).click()
    await expect(heading(page)).toHaveText(id)
})

test('a host page shows its registration, actor types, and activations', async ({ page }) => {
    const id = await hostID()
    await page.goto(`/hosts/${id}`)

    await expect(page.getByText(SEED_HOST_ADDRESS)).toBeVisible()
    await expect(page.getByText('Feature level', { exact: true }).locator('..').getByRole('definition')).toHaveText('2')
    await expect(page.getByRole('link', { name: 'counter', exact: true })).toBeVisible()
    await expect(page.getByRole('cell', { name: 'checkout', exact: true })).toBeVisible()

    // The activations come from the host itself, and filter by type, even one the host doesn't serve when a link names it
    await expect(page.getByRole('link', { name: 'user-01', exact: true })).toBeVisible()
    await page.goto(`/hosts/${id}?type=no-such-type`)
    await expect(filterButton(page, 'Actor type')).toHaveText('no-such-type')
    await expect(page.getByText('No no-such-type actor is active on this host.')).toBeVisible()
})

test('the runtime list marks the replica serving the page', async ({ page }) => {
    await page.goto('/runtimes')
    await expect(page.getByText('serving this page')).toBeVisible()

    // The replica is at the latest feature level
    const row = page.getByRole('row', { name: /serving this page/ })
    await expect(await columnCell(row, 'Feature level')).toHaveText('2')
})

interface ClusterCA {
    bundle: string
    roots: { algorithm: string; fingerprint: string; retired: boolean }[]
}

test('the runtime list shows the roots to pin', async ({ page }) => {
    const ca = await api<ClusterCA>('/cluster/ca')
    const pq = ca.roots.find((r) => r.algorithm === 'ML-DSA-87')
    const ed = ca.roots.find((r) => r.algorithm === 'Ed25519')
    if (!pq || !ed) {
        throw new Error('the cluster CA is missing a root')
    }

    await page.goto('/runtimes')
    await expect(page.getByRole('heading', { name: 'Certificate pinning' })).toBeVisible()

    // A new cluster starts at feature level 2, where Ed25519 is retired and only the ML-DSA-87 roots are pinned
    const pqRow = page.getByRole('row', { name: new RegExp(pq.fingerprint) })
    await expect(await columnCell(pqRow, 'Status')).toHaveText('pin')
    const edRow = page.getByRole('row', { name: new RegExp(ed.fingerprint) })
    await expect(await columnCell(edRow, 'Status')).toHaveText('retired')
    await expect(page.getByText('The cluster has retired Ed25519')).toBeVisible()

    // The bundle has each pinned root after a comment line with its fingerprint, as print-ca prints it
    const bundle = page.getByLabel('Bundle to pin')
    await expect(bundle).toContainText(`# ML-DSA-87, SHA-256 fingerprint ${pq.fingerprint}`)
    await expect(bundle).not.toContainText('Ed25519')

    // The page and the API are on this machine, so there's no warning about plain HTTP
    await expect(page.getByText('connected over plain HTTP')).toBeHidden()

    // The bundle downloads as a PEM file with the same content
    const download = page.waitForEvent('download')
    await page.getByRole('button', { name: 'Download' }).click()
    const file = await download
    expect(file.suggestedFilename()).toBe('francis-ca.pem')
    const stream = await file.createReadStream()
    const chunks: Buffer[] = []
    for await (const chunk of stream) {
        chunks.push(chunk as Buffer)
    }
    expect(Buffer.concat(chunks).toString()).toBe(ca.bundle)
})

test('the runtime list points to print-ca when the runtime predates the cluster CA route', async ({ page }) => {
    // A runtime from an earlier release answers the route like any unknown one, which the hosted dashboard can reach
    await page.route('**/api/v1/cluster/ca', (route) =>
        route.fulfill({
            status: 404,
            contentType: 'application/json',
            body: JSON.stringify({ code: 'notFound', message: 'no such route' }),
        })
    )

    await page.goto('/runtimes')
    await expect(page.getByText("This runtime doesn't serve its certificates to the dashboard")).toBeVisible()
    await expect(page.getByLabel('Bundle to pin')).toBeHidden()
})
