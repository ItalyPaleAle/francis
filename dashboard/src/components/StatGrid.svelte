<script lang="ts">
import type { Snippet } from 'svelte'

interface Props {
    // columns is how many figures the grid holds, so a wide screen shows them in one row with no empty cells
    columns: 2 | 3 | 4
    children: Snippet
}

let { columns, children }: Props = $props()

// Tailwind only generates the classes it finds spelled out in the source, so each layout is written whole
const layouts = {
    2: 'grid-cols-1 sm:grid-cols-2',
    3: 'grid-cols-1 sm:grid-cols-3',
    4: 'grid-cols-2 lg:grid-cols-4',
}
</script>

<!-- The gap shows the grid's background, which draws hairlines between the figures -->
<div
    class={`grid gap-px overflow-hidden rounded-lg border border-gray-200 bg-gray-200 dark:border-gray-850 dark:bg-gray-850 ${layouts[columns]}`}>
    {@render children()}
</div>
