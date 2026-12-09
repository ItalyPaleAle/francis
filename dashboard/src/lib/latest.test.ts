import { describe, expect, it } from 'vitest'
import { parseLatestRelease } from './latest'

describe('parseLatestRelease', () => {
    const link = 'https://github.com/ItalyPaleAle/francis/releases/tag/v1.5.0'

    it('keeps a valid release', () => {
        expect(parseLatestRelease({ version: 'v1.5.0', link, releaseNotes: '## Fixes' })).toEqual({
            version: 'v1.5.0',
            link,
            releaseNotes: '## Fixes',
        })
    })

    it('drops empty release notes', () => {
        expect(parseLatestRelease({ version: 'v1.5.0', link, releaseNotes: '  ' })).toEqual({ version: 'v1.5.0', link })
    })

    it('returns null when the release is unknown', () => {
        expect(parseLatestRelease(null)).toBeNull()
    })

    for (const [name, value] of [
        ['no version', { link }],
        ['no link', { version: 'v1.5.0' }],
        ['a link that is not https', { version: 'v1.5.0', link: 'http://github.com/ItalyPaleAle/francis' }],
        ['a script link', { version: 'v1.5.0', link: 'javascript:alert(1)' }],
        ['a link that is not a URL', { version: 'v1.5.0', link: 'releases' }],
        ['not an object', 'v1.5.0'],
    ] as const) {
        it(`refuses a release with ${name}`, () => {
            expect(parseLatestRelease(value)).toBeNull()
        })
    }
})
