import { describe, expect, it } from 'vitest'
import { renderReleaseNotes } from './release-notes'

describe('renderReleaseNotes', () => {
    it('renders Markdown', () => {
        const html = renderReleaseNotes(
            '## Fixes\n\n- **Breaking:** names can no longer contain `.`\n\n> Upgrade every host'
        )
        expect(html).toContain('<h2>Fixes</h2>')
        expect(html).toContain('<li><strong>Breaking:</strong> names can no longer contain <code>.</code></li>')
        expect(html).toContain('<blockquote>')
    })

    it('opens links in a new tab', () => {
        const html = renderReleaseNotes('See the [upgrade guide](https://gofrancis.dev/docs/upgrading)')
        expect(html).toContain(
            '<a target="_blank" rel="noreferrer" href="https://gofrancis.dev/docs/upgrading">upgrade guide</a>'
        )
    })

    it('escapes raw HTML', () => {
        const html = renderReleaseNotes(
            '<script>alert(1)</script>\n\nHello <img src=x onerror="alert(1)"> and <a href="https://example.com">a link</a>'
        )
        expect(html).not.toContain('<script')
        expect(html).not.toContain('<img')
        expect(html).toContain('&lt;script&gt;alert(1)&lt;/script&gt;')

        // Escaped HTML links aren't rewritten to open in a new tab
        expect(html).toContain('&lt;a href=&quot;https://example.com&quot;&gt;a link&lt;/a&gt;')
        expect(html).not.toContain('target=')
    })

    it('removes dangerous protocols from links', () => {
        const html = renderReleaseNotes('[Click](javascript:alert(1)) and <javascript:alert(2)>')
        expect(html).not.toMatch(/href="[^"]*javascript/i)
        expect(html).toContain('<a target="_blank" rel="noreferrer" href="">Click</a>')
    })
})
