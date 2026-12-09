<script lang="ts">
import { renderReleaseNotes } from '$lib/release-notes'
import { updates } from '$lib/updates.svelte'
import Dialog from './Dialog.svelte'

const release = $derived(updates.release)
const notesHtml = $derived(release?.releaseNotes ? renderReleaseNotes(release.releaseNotes) : null)
</script>

{#if release}
    <Dialog bind:open={updates.notesOpen} title={`What's new in Francis ${release.version}`} wide>
        {#if notesHtml}
            <!-- The notes scroll on their own, so the title and the link to the release stay in view -->
            <!-- Tailwind resets the styles of the elements the Markdown becomes, so the container styles them -->
            <div
                class="-mx-5 max-h-[min(60vh,36rem)] overflow-y-auto border-y border-gray-200 px-5 py-1 text-[13px] leading-relaxed text-gray-800 dark:border-gray-800 dark:text-gray-200 [&_:where(h1,h2,h3,h4)]:mt-5 [&_:where(h1,h2,h3,h4)]:font-semibold [&_:where(h1,h2,h3,h4)]:text-gray-950 dark:[&_:where(h1,h2,h3,h4)]:text-gray-50 [&_:where(p,ul,ol,blockquote,pre)]:my-2.5 [&_a]:underline [&_a]:underline-offset-2 [&_blockquote]:border-l-2 [&_blockquote]:border-gray-300 [&_blockquote]:pl-3 dark:[&_blockquote]:border-gray-700 [&_code]:rounded [&_code]:bg-gray-100 [&_code]:px-1 [&_code]:py-0.5 [&_code]:font-mono [&_code]:text-[12px] dark:[&_code]:bg-gray-900 [&_h1]:text-base [&_h2]:text-sm [&_li]:mt-1 [&_ol]:list-decimal [&_ol]:pl-5 [&_pre]:overflow-x-auto [&_pre]:rounded-md [&_pre]:bg-gray-100 [&_pre]:px-3 [&_pre]:py-2 dark:[&_pre]:bg-gray-900 [&_pre_code]:bg-transparent [&_pre_code]:p-0 [&_strong]:font-semibold [&_ul]:list-disc [&_ul]:pl-5">
                <!-- renderReleaseNotes escapes raw HTML and removes dangerous links -->
                {@html notesHtml}
            </div>
        {:else}
            <p class="text-[13px] text-gray-600 dark:text-gray-400">This release has no notes.</p>
        {/if}
        <p class="mt-4 text-[13px]">
            <a href={release.link} target="_blank" rel="noreferrer" class="link font-medium">View the release on GitHub</a>
        </p>
    </Dialog>
{/if}
