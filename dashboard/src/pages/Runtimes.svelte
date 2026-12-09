<script lang="ts">
import Badge from '$components/Badge.svelte'
import Button from '$components/Button.svelte'
import CopyButton from '$components/CopyButton.svelte'
import Empty from '$components/Empty.svelte'
import Icon from '$components/Icon.svelte'
import Id from '$components/Id.svelte'
import Loader from '$components/Loader.svelte'
import PageHeader from '$components/PageHeader.svelte'
import Section from '$components/Section.svelte'
import Time from '$components/Time.svelte'
import { getClusterCA, isApiError, listRuntimes } from '$lib/api'
import { plainHTTPToRemote } from '$lib/endpoint-url'
import { formatCount } from '$lib/format'
import { Query } from '$lib/query.svelte'
import { session } from '$lib/session.svelte'

const runtimes = new Query(() => ({ key: 'runtimes', load: (signal) => listRuntimes(signal) }))
const ca = new Query(() => ({ key: 'cluster-ca', load: (signal) => getClusterCA(signal) }))

// Over plain HTTP to another machine, anyone on the network path could have changed this page or the roots it shows
// In standalone mode the page and the management API are on different origins, so both are checked
const insecure = $derived(
    plainHTTPToRemote(window.location.origin) || plainHTTPToRemote(session.endpoint || window.location.origin)
)

// Browsers only let secure pages write to the clipboard, so elsewhere the bundle is offered as a download and as text to select
const canCopy = window.isSecureContext

// downloadBundle saves the bundle to pin as a PEM file
function downloadBundle(bundle: string) {
    const url = URL.createObjectURL(new Blob([bundle], { type: 'application/x-pem-file' }))
    const a = document.createElement('a')
    a.href = url
    a.download = 'francis-ca.pem'
    a.click()
    setTimeout(() => URL.revokeObjectURL(url), 1000)
}
</script>

<PageHeader title="Runtime replicas" />

{#if isApiError(runtimes.error, 'notApplicable')}
    <Empty>This cluster uses the local topology, where hosts embed the provider and there are no runtime replicas.</Empty>
{:else}
    <Loader query={runtimes} rows={3}>
        {#snippet children(page)}
            {#if page.items.length === 0}
                <Empty>No runtime replica has a live membership.</Empty>
            {:else}
                <div class="table-frame">
                    <table>
                        <thead>
                            <tr>
                                <th>Runtime</th>
                                <th>Address</th>
                                <th class="num">Connected hosts</th>
                                <th>Feature level</th>
                                <th>Last heartbeat</th>
                                <th>Membership expires</th>
                            </tr>
                        </thead>
                        <tbody>
                            {#each page.items as rt (rt.runtimeId)}
                                <tr>
                                    <td>
                                        <span class="inline-flex items-center gap-2">
                                            <span class="font-mono"><Id value={rt.runtimeId} /></span>
                                            {#if rt.self}<Badge>serving this page</Badge>{/if}
                                        </span>
                                        {#if rt.error}
                                            <p class="mt-1 max-w-md text-xs whitespace-normal text-red-700 dark:text-red-400">{rt.error}</p>
                                        {/if}
                                    </td>
                                    <td class="font-mono">{rt.address || '—'}</td>
                                    <td class="num">{rt.connectedHosts === null ? '—' : formatCount(rt.connectedHosts)}</td>
                                    <td>{rt.featureLevel ?? '—'}</td>
                                    <td><Time value={rt.lastHeartbeat} /></td>
                                    <td><Time value={rt.expiresAt} /></td>
                                </tr>
                            {/each}
                        </tbody>
                    </table>
                </div>
            {/if}
        {/snippet}
    </Loader>

    <!-- Remote hosts pin these roots to trust the runtimes, which only exist in the remote topology -->
    <Section title="Certificate pinning">
        <p class="mb-3 max-w-3xl text-[13px] leading-relaxed text-gray-600 dark:text-gray-400">
            Remote hosts pin these roots with <span class="font-mono">remote.WithPinnedCA</span> to verify the runtime on
            their first connection. They're the same roots <span class="font-mono">francis print-ca</span> derives from
            the runtime PSKs.
        </p>

        {#if insecure}
            <div
                role="alert"
                class="mb-4 flex max-w-3xl items-start gap-2 rounded-lg border border-amber-200 bg-amber-50 px-3 py-2.5 text-[13px] leading-relaxed text-amber-900 dark:border-amber-900 dark:bg-amber-950 dark:text-amber-200">
                <Icon name="alert" class="mt-0.5 size-4 shrink-0 text-amber-700 dark:text-amber-400" />
                <p>
                    This dashboard is connected over plain HTTP, so anyone on the network between you and the runtime
                    could have replaced these certificates with their own. Don't pin them from here: run
                    <span class="font-mono">francis print-ca</span> on the runtime instead, or connect to the management
                    API over HTTPS.
                </p>
            </div>
        {/if}

        <!-- A runtime from a release before the endpoint existed answers it like any unknown route, which the hosted dashboard can connect to -->
        {#if isApiError(ca.error, 'notFound')}
            <Empty>
                This runtime doesn't serve its certificates to the dashboard. Run
                <span class="font-mono">francis print-ca</span> on it to get the roots to pin, or upgrade it.
            </Empty>
        {:else}
            <Loader query={ca} rows={2}>
                {#snippet children(c)}
                    <p class="mb-3 max-w-3xl text-[13px] leading-relaxed text-gray-600 dark:text-gray-400">
                        {#if c.roots.some((r) => r.retired)}
                            The cluster has retired Ed25519, so the bundle to pin has only the ML-DSA-87 roots. Remove any
                            Ed25519 root from your remote hosts' pinned bundles.
                        {:else}
                            Pin every root in the bundle until the cluster reaches feature level 2, then keep only the
                            ML-DSA-87 roots.
                        {/if}
                    </p>

                    <div class="table-frame">
                        <table>
                            <thead>
                                <tr>
                                    <th>Algorithm</th>
                                    <th>SHA-256 fingerprint</th>
                                    <th>Status</th>
                                    {#if canCopy}<th><span class="sr-only">Copy</span></th>{/if}
                                </tr>
                            </thead>
                            <tbody>
                                {#each c.roots as root (root.fingerprint)}
                                    <tr>
                                        <td>{root.algorithm}</td>
                                        <td class="font-mono text-xs whitespace-normal wrap-anywhere">{root.fingerprint}</td>
                                        <td>
                                            <span class="inline-flex items-center gap-1.5">
                                                {#if root.retired}<Badge tone="amber">retired</Badge>{:else}<Badge tone="green">pin</Badge>{/if}
                                                {#if !root.primary}<Badge>additional PSK</Badge>{/if}
                                            </span>
                                        </td>
                                        {#if canCopy}
                                            <td><CopyButton value={root.pem} label={`Copy the ${root.algorithm} root`} /></td>
                                        {/if}
                                    </tr>
                                {/each}
                            </tbody>
                        </table>
                    </div>

                    <div class="mt-4 max-w-xl">
                        <div class="mb-2 flex items-center justify-between gap-2">
                            <h3 class="text-xs font-medium text-gray-700 dark:text-gray-300">Bundle to pin</h3>
                            <span class="inline-flex items-center gap-2">
                                {#if canCopy}<CopyButton value={c.bundle} label="Copy the bundle" />{/if}
                                <Button size="sm" onclick={() => downloadBundle(c.bundle)}>
                                    <Icon name="download" class="size-3.5" />Download
                                </Button>
                            </span>
                        </div>
                        <pre
                            aria-label="Bundle to pin"
                            class="max-h-72 overflow-auto rounded-lg border border-gray-200 bg-gray-0 p-3 font-mono text-xs leading-relaxed text-gray-900 dark:border-gray-850 dark:bg-gray-950 dark:text-gray-100">{c.bundle}</pre>
                    </div>
                {/snippet}
            </Loader>
        {/if}
    </Section>
{/if}
