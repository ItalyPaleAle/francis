// Run with: node --test scripts/*.test.ts
// The tests create Git repositories and sign tags with SSH keys, so they need git and ssh-keygen

import assert from 'node:assert/strict'
import { execFileSync, spawnSync } from 'node:child_process'
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { devNull, tmpdir } from 'node:os'
import path from 'node:path'
import { after, before, describe, it } from 'node:test'

import {
    compareVersions,
    findLatestVersion,
    getReleaseNotes,
    gitHubEnvEntry,
    listTags,
    parseVersion,
} from './latest-version.ts'

const scriptPath = path.join(import.meta.dirname, 'latest-version.ts')

// Ignore the user's Git configuration, which could sign every tag or strip the Markdown headings from the messages
const gitEnv: NodeJS.ProcessEnv = {
    ...process.env,
    GIT_CONFIG_GLOBAL: devNull,
    GIT_CONFIG_NOSYSTEM: '1',
    GIT_AUTHOR_NAME: 'Test',
    GIT_AUTHOR_EMAIL: 'test@example.com',
    GIT_COMMITTER_NAME: 'Test',
    GIT_COMMITTER_EMAIL: 'test@example.com',
}

// GitHub Actions sets these when the tests run there, and the script must see only the values a test sets
delete gitEnv.GITHUB_ENV
delete gitEnv.GITHUB_REPOSITORY

const tempDirs: string[] = []
let signingKey = ''

function tempDir(): string {
    const dir = mkdtempSync(path.join(tmpdir(), 'latest-version-'))
    tempDirs.push(dir)
    return dir
}

before(() => {
    signingKey = path.join(tempDir(), 'key')
    execFileSync('ssh-keygen', ['-q', '-t', 'ed25519', '-N', '', '-f', signingKey])
})

after(() => {
    for (const dir of tempDirs) {
        rmSync(dir, { recursive: true, force: true })
    }
})

type TagOptions = {
    // Message of an annotated tag, which a lightweight tag doesn't have
    message?: string
    sign?: boolean
}

// createRepo creates a Git repository with one commit, and a function that tags it
function createRepo(): { dir: string; tag: (name: string, opts?: TagOptions) => void } {
    const dir = tempDir()
    const git = (...args: string[]) => execFileSync('git', args, { cwd: dir, env: gitEnv, stdio: 'pipe' })
    git('init', '--quiet')
    git('commit', '--quiet', '--allow-empty', '--message', 'Initial commit')

    const tag = (name: string, opts: TagOptions = {}) => {
        if (opts.message === undefined) {
            git('tag', name)
            return
        }

        // Releases are tagged from a file of notes, keeping the Markdown headings verbatim
        const notesFile = path.join(tempDir(), 'notes.md')
        writeFileSync(notesFile, opts.message)
        if (opts.sign) {
            git(
                '-c',
                'gpg.format=ssh',
                '-c',
                `user.signingKey=${signingKey}`,
                'tag',
                '--sign',
                '--cleanup=verbatim',
                '--file',
                notesFile,
                name
            )
        } else {
            git('tag', '--annotate', '--cleanup=verbatim', '--file', notesFile, name)
        }
    }

    return { dir, tag }
}

// runScript runs the script like the workflows do, in the repository and with the given environment variables
function runScript(cwd: string, args: string[], env: Record<string, string> = {}) {
    return spawnSync(process.execPath, [scriptPath, ...args], { cwd, env: { ...gitEnv, ...env }, encoding: 'utf8' })
}

const releaseNotes = '## Breaking changes\n\n- One\n\n## Fixes\n\n- Two\n- Three\n'

describe('parseVersion', () => {
    it('parses released versions', () => {
        assert.deepEqual(parseVersion('v3.0.0'), { major: 3, minor: 0, patch: 0 })
        assert.deepEqual(parseVersion('v2.10.13'), { major: 2, minor: 10, patch: 13 })
    })

    for (const tag of [
        // Prereleases and builds
        'v3.1.0-beta.1',
        'v3.1.0-rc.1',
        'v3.0.0+build.5',
        // Not complete versions
        'v3',
        'v3.1',
        'v3.1.0.1',
        // Missing "v" prefix or surrounding text
        '3.0.0',
        'V3.0.0',
        'version-3.0.0',
        'v3.0.0 ',
        'v3.0.0\n',
        // Leading zeros
        'v03.0.0',
        'v3.01.0',
        // Not safe integers
        'v99999999999999999999.0.0',
        '',
    ]) {
        it(`returns null for '${tag}'`, () => {
            assert.equal(parseVersion(tag), null)
        })
    }
})

describe('compareVersions', () => {
    it('compares major, then minor, then patch numerically', () => {
        const v = (major: number, minor: number, patch: number) => ({ major, minor, patch })
        assert.ok(compareVersions(v(3, 0, 0), v(2, 99, 99)) > 0)
        assert.ok(compareVersions(v(3, 10, 0), v(3, 9, 0)) > 0)
        assert.ok(compareVersions(v(3, 0, 10), v(3, 0, 9)) > 0)
        assert.ok(compareVersions(v(2, 9, 0), v(3, 0, 0)) < 0)
        assert.equal(compareVersions(v(3, 0, 0), v(3, 0, 0)), 0)
    })
})

describe('findLatestVersion', () => {
    it('returns the highest released version', () => {
        assert.equal(findLatestVersion(['v2.9.0', 'v3.0.0', 'v2.10.0', 'v3.0.1', 'v1.0.0']), 'v3.0.1')
    })

    it('compares numbers, not text', () => {
        assert.equal(findLatestVersion(['v3.9.0', 'v3.10.0', 'v3.2.0']), 'v3.10.0')
    })

    it('skips prereleases and tags that are not versions', () => {
        assert.equal(findLatestVersion(['v3.0.0', 'v3.1.0-beta.1', 'v4.0.0-rc.1', 'latest', 'v9']), 'v3.0.0')
    })

    it('counts a backport released after a newer version as older', () => {
        assert.equal(findLatestVersion(['v3.0.0', 'v2.9.1']), 'v3.0.0')
    })

    it('returns null when no tag is a released version', () => {
        assert.equal(findLatestVersion([]), null)
        assert.equal(findLatestVersion(['v3.1.0-beta.1', 'nightly']), null)
    })
})

describe('listTags', () => {
    it('lists every tag, annotated or lightweight', () => {
        const repo = createRepo()
        repo.tag('v1.0.0', { message: releaseNotes, sign: true })
        repo.tag('v1.1.0-rc.1', { message: 'Release candidate\n' })
        repo.tag('nightly')

        assert.deepEqual(listTags({ cwd: repo.dir }).sort(), ['nightly', 'v1.0.0', 'v1.1.0-rc.1'])
    })

    it('returns no tags for a repository without any', () => {
        const repo = createRepo()

        assert.deepEqual(listTags({ cwd: repo.dir }), [])
    })
})

describe('getReleaseNotes', () => {
    it('returns the notes of a signed tag without the signature', () => {
        const repo = createRepo()
        repo.tag('v1.0.0', { message: releaseNotes, sign: true })

        assert.equal(
            getReleaseNotes('v1.0.0', { cwd: repo.dir }),
            '## Breaking changes\n\n- One\n\n## Fixes\n\n- Two\n- Three'
        )
    })

    it('returns the notes of an unsigned tag', () => {
        const repo = createRepo()
        repo.tag('v1.0.0', { message: releaseNotes })

        assert.equal(
            getReleaseNotes('v1.0.0', { cwd: repo.dir }),
            '## Breaking changes\n\n- One\n\n## Fixes\n\n- Two\n- Three'
        )
    })

    it('returns null for a lightweight tag', () => {
        const repo = createRepo()
        repo.tag('v1.0.0')

        assert.equal(getReleaseNotes('v1.0.0', { cwd: repo.dir }), null)
    })

    it('returns null for a signed tag with no notes', () => {
        const repo = createRepo()
        repo.tag('v1.0.0', { message: '', sign: true })

        assert.equal(getReleaseNotes('v1.0.0', { cwd: repo.dir }), null)
    })

    it('fails rather than return a signature that Git does not recognize', () => {
        // Without a newline at the end of the notes, Git puts the signature on the same line as their last one
        const repo = createRepo()
        repo.tag('v1.0.0', { message: '## Fixes\n\n- One', sign: true })

        assert.throws(() => getReleaseNotes('v1.0.0', { cwd: repo.dir }))
    })

    it('fails for a tag that does not exist', () => {
        const repo = createRepo()
        repo.tag('v1.0.0', { message: releaseNotes, sign: true })

        assert.throws(() => getReleaseNotes('v2.0.0', { cwd: repo.dir }))
    })
})

describe('latest-version.ts', () => {
    it('prints the latest release with its notes', () => {
        const repo = createRepo()
        repo.tag('v0.9.0', { message: 'Older release\n', sign: true })
        repo.tag('v0.10.0')
        repo.tag('v1.0.0', { message: releaseNotes, sign: true })
        repo.tag('v1.1.0-rc.1', { message: 'Release candidate\n', sign: true })

        const res = runScript(repo.dir, ['ItalyPaleAle/francis'])
        assert.equal(res.status, 0, res.stderr)
        assert.deepEqual(JSON.parse(res.stdout), {
            version: 'v1.0.0',
            link: 'https://github.com/ItalyPaleAle/francis/releases/tag/v1.0.0',
            releaseNotes: '## Breaking changes\n\n- One\n\n## Fixes\n\n- Two\n- Three',
        })
    })

    it('leaves out the notes when the latest release has none', () => {
        const repo = createRepo()
        repo.tag('v0.9.0', { message: 'Older release\n', sign: true })
        repo.tag('v1.0.0')

        const res = runScript(repo.dir, ['ItalyPaleAle/francis'])
        assert.equal(res.status, 0, res.stderr)
        assert.deepEqual(JSON.parse(res.stdout), {
            version: 'v1.0.0',
            link: 'https://github.com/ItalyPaleAle/francis/releases/tag/v1.0.0',
        })
    })

    it('sets the document for the next steps of a GitHub Actions job', () => {
        const repo = createRepo()
        repo.tag('v1.0.0', { message: releaseNotes, sign: true })
        const envFile = path.join(tempDir(), 'github-env')
        writeFileSync(envFile, '')

        const res = runScript(repo.dir, ['--github-env', 'LATEST_DOCUMENT'], {
            GITHUB_ENV: envFile,
            GITHUB_REPOSITORY: 'ItalyPaleAle/francis',
        })
        assert.equal(res.status, 0, res.stderr)

        // GitHub Actions reads NAME<<DELIMITER, the value, then the delimiter on its own line
        const match = /^LATEST_DOCUMENT<<(\S+)\n([\s\S]*)\n\1\n$/.exec(readFileSync(envFile, 'utf8'))
        assert.ok(match)
        assert.deepEqual(JSON.parse(match[2] ?? ''), {
            version: 'v1.0.0',
            link: 'https://github.com/ItalyPaleAle/francis/releases/tag/v1.0.0',
            releaseNotes: '## Breaking changes\n\n- One\n\n## Fixes\n\n- Two\n- Three',
        })
    })

    it('fails when no tag is a released version', () => {
        const repo = createRepo()
        repo.tag('v1.0.0-rc.1', { message: 'Release candidate\n', sign: true })
        repo.tag('nightly')

        const res = runScript(repo.dir, ['ItalyPaleAle/francis'])
        assert.equal(res.status, 1)
        assert.equal(res.stdout, '')
    })

    it('refuses repositories that are not "owner/repo"', () => {
        const repo = createRepo()
        repo.tag('v1.0.0', { message: releaseNotes, sign: true })

        for (const name of [
            'francis',
            'ItalyPaleAle/francis/tags',
            '../francis',
            'ItalyPaleAle/..',
            'ItalyPaleAle/francis?x=1',
        ]) {
            const res = runScript(repo.dir, [name])
            assert.equal(res.status, 1, name)
            assert.equal(res.stdout, '', name)
        }
    })
})

describe('gitHubEnvEntry', () => {
    it('sets a value with newlines using a delimiter', () => {
        const value = 'line one\nline two\nEOF\n'
        const entry = gitHubEnvEntry('LATEST_DOCUMENT', value)

        const match = /^LATEST_DOCUMENT<<(EOF_[0-9a-f]{32})\n([\s\S]*)\n\1\n$/.exec(entry)
        assert.ok(match, entry)
        assert.equal(match[2], value)
    })

    it('uses a different delimiter each time', () => {
        const delimiter = (entry: string) => entry.slice(0, entry.indexOf('\n'))
        assert.notEqual(delimiter(gitHubEnvEntry('NAME', 'value')), delimiter(gitHubEnvEntry('NAME', 'value')))
    })

    it('refuses invalid names', () => {
        for (const name of ['', 'LATEST-DOCUMENT', '1LATEST', 'NAME<<EOF', 'NAME\nOTHER']) {
            assert.throws(() => gitHubEnvEntry(name, 'value'), /Invalid environment variable name/)
        }
    })
})
