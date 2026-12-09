import { describe, expect, it } from 'vitest'
import { isUpdateAvailable, parseVersion } from './versions'

describe('parseVersion', () => {
    it('parses releases, with or without a "v"', () => {
        expect(parseVersion('1.2.3')).toEqual({ major: 1, minor: 2, patch: 3, prerelease: false })
        expect(parseVersion('v0.10.0')).toEqual({ major: 0, minor: 10, patch: 0, prerelease: false })
    })

    it('parses prereleases and Go pseudo-versions', () => {
        expect(parseVersion('1.3.0-rc.1')).toEqual({ major: 1, minor: 3, patch: 0, prerelease: true })
        expect(parseVersion('1.2.4-0.20261208100000-abcdef123456')).toEqual({
            major: 1,
            minor: 2,
            patch: 4,
            prerelease: true,
        })
    })

    it('ignores build metadata', () => {
        expect(parseVersion('1.2.3+build.5')).toEqual({ major: 1, minor: 2, patch: 3, prerelease: false })
    })

    for (const value of ['canary', 'edge', '', '1.2', 'v1.2.3.4', '01.2.3', 'version 1.2.3']) {
        it(`returns null for '${value}'`, () => {
            expect(parseVersion(value)).toBeNull()
        })
    }
})

describe('isUpdateAvailable', () => {
    it('is true when the latest release is newer', () => {
        expect(isUpdateAvailable('v1.5.0', '1.4.2')).toBe(true)
        expect(isUpdateAvailable('v2.0.0', '1.99.99')).toBe(true)
        expect(isUpdateAvailable('v1.10.0', '1.9.0')).toBe(true)
        expect(isUpdateAvailable('v1.4.3', '1.4.2')).toBe(true)
    })

    it('is false when the cluster runs the latest release or a newer one', () => {
        expect(isUpdateAvailable('v1.5.0', '1.5.0')).toBe(false)
        expect(isUpdateAvailable('v1.5.0', 'v1.5.0')).toBe(false)
        expect(isUpdateAvailable('v1.5.0', '1.6.0-rc.1')).toBe(false)
        expect(isUpdateAvailable('v1.5.0', '1.5.1-0.20261208100000-abcdef123456')).toBe(false)
    })

    it('is true when the cluster runs a prerelease of the latest release', () => {
        expect(isUpdateAvailable('v1.5.0', '1.5.0-rc.2')).toBe(true)
        expect(isUpdateAvailable('v1.5.0', '1.5.0-0.20261208100000-abcdef123456')).toBe(true)
    })

    it('is false for development builds', () => {
        expect(isUpdateAvailable('v1.5.0', 'canary')).toBe(false)
        expect(isUpdateAvailable('v1.5.0', 'edge')).toBe(false)
    })

    it('treats a cluster without a version as older than v0.4.0', () => {
        expect(isUpdateAvailable('v0.4.0', null)).toBe(true)
        expect(isUpdateAvailable('v1.0.0', null)).toBe(true)

        // Before v0.4.0 is the latest release, there's no telling whether such a cluster runs it
        expect(isUpdateAvailable('v0.3.0', null)).toBe(false)
    })

    it('is false when the latest release is not a release', () => {
        expect(isUpdateAvailable('v1.5.0-rc.1', '1.4.0')).toBe(false)
        expect(isUpdateAvailable('latest', '1.4.0')).toBe(false)
    })
})
