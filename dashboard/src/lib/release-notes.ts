import { micromark } from 'micromark'

// renderReleaseNotes converts release notes from Markdown to HTML that's safe to put in the page
export function renderReleaseNotes(markdown: string): string {
    // The notes come from a server outside the cluster, so raw HTML in them is escaped and links with dangerous protocols lose their URL
    const html = micromark(markdown, {
        allowDangerousHtml: false,
        allowDangerousProtocol: false,
    })

    // Links open in a new tab, without telling the site where the user came from
    // micromark writes every link as `<a href="`, and escapes the same text in the notes, so this only matches the links it made
    return html.replaceAll('<a href="', '<a target="_blank" rel="noreferrer" href="')
}
