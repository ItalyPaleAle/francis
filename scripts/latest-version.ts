#!/usr/bin/env node

// Builds the JSON document with the latest release: its version, the link to its GitHub release, and its release notes in Markdown
// It reads the tags of the Git repository in the current directory
// Each release is a tag whose message holds the release notes, and tags are the source rather than GitHub releases because a patch release on an older major version would otherwise become the latest
//
// Usage: node scripts/latest-version.ts [--github-env NAME] [owner/repo]
// The repository, which is only used in the link, defaults to GITHUB_REPOSITORY

import { execFileSync } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { appendFileSync } from 'node:fs'
import { parseArgs } from 'node:util'

export type Version = {
    major: number
    minor: number
    patch: number
}

// Stable semver tags only (vMAJOR.MINOR.PATCH, no prerelease or build metadata)
const versionPattern = /^v(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)$/

// parseVersion parses a stable "vMAJOR.MINOR.PATCH" tag, or returns null
export function parseVersion(tag: string): Version | null {
    const match = versionPattern.exec(tag)
    if (!match) {
        return null
    }

    const version = { major: Number(match[1]), minor: Number(match[2]), patch: Number(match[3]) }
    if (
        !Number.isSafeInteger(version.major) ||
        !Number.isSafeInteger(version.minor) ||
        !Number.isSafeInteger(version.patch)
    ) {
        return null
    }
    return version
}

export function compareVersions(a: Version, b: Version): number {
    return a.major - b.major || a.minor - b.minor || a.patch - b.patch
}

// findLatestVersion returns the highest stable version tag, or null if none match
export function findLatestVersion(tags: Iterable<string>): string | null {
    let latest: { tag: string; version: Version } | null = null
    for (const tag of tags) {
        const version = parseVersion(tag)
        if (version && (!latest || compareVersions(version, latest.version) > 0)) {
            latest = { tag, version }
        }
    }

    return latest?.tag ?? null
}

export type LatestDocument = {
    version: string
    link: string
    releaseNotes?: string
}

export type GitOptions = {
    // Directory of the Git repository, which defaults to the current directory
    cwd?: string
}

// listTags returns the names of all tags in the repository
export function listTags(opts: GitOptions = {}): string[] {
    return git(['for-each-ref', '--format=%(refname:strip=2)', 'refs/tags/'], opts)
        .split('\n')
        .filter((name) => name !== '')
}

// getReleaseNotes returns the message of an annotated tag without its signature, or null for lightweight tags and tags with no message
export function getReleaseNotes(tag: string, opts: GitOptions = {}): string | null {
    // Git finds the signature at the end of the message itself, and NUL separates the fields because a tag message can't contain one
    const out = git(
        ['for-each-ref', '--format=%(objecttype)%00%(contents)%00%(contents:signature)', `refs/tags/${tag}`],
        opts
    )
    if (out === '') {
        throw new Error(`Tag '${tag}' does not exist`)
    }

    // Lightweight tags point directly to a commit rather than a tag object, so they have no message
    const [type = '', contents = '', signature = ''] = out.split('\0')
    if (type !== 'tag') {
        return null
    }

    // Remove the signature, which for-each-ref follows with the newline that ends its line of output
    let notes = contents.trimEnd()
    const sig = signature.trimEnd()
    if (sig !== '' && notes.endsWith(sig)) {
        notes = notes.slice(0, -sig.length)
    }
    notes = notes.trim()

    // A message that doesn't end with a newline glues the signature to its last line, where Git doesn't recognize it, and publishing it would be worse than failing
    if (/-----BEGIN [A-Z ]*(SIGNATURE|SIGNED MESSAGE)-----/.test(notes)) {
        throw new Error(
            `Tag '${tag}' has a signature that Git doesn't recognize, likely because its message doesn't end with a newline`
        )
    }

    return notes === '' ? null : notes
}

function git(args: string[], opts: GitOptions): string {
    try {
        return execFileSync('git', args, { cwd: opts.cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] })
    } catch (err) {
        // Git explains what went wrong on stderr, which is more useful than the exit code
        const stderr = (err as { stderr?: unknown }).stderr
        const detail = typeof stderr === 'string' && stderr.trim() !== '' ? stderr.trim() : errorMessage(err)
        throw new Error(`Failed to run 'git ${args[0]}': ${detail}`)
    }
}

function validateRepo(repo: string): void {
    // Disallow "." and ".." repo names so the value can't traverse URL paths
    if (!/^[A-Za-z0-9-]+\/(?!\.\.?$)[A-Za-z0-9_.-]+$/.test(repo)) {
        throw new Error(`Invalid repository: '${repo}', which must be in the "owner/repo" format`)
    }
}

function errorMessage(err: unknown): string {
    return err instanceof Error ? err.message : String(err)
}

// gitHubEnvEntry formats a multiline GITHUB_ENV assignment using a random delimiter not present in value
export function gitHubEnvEntry(name: string, value: string): string {
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(name)) {
        throw new Error(`Invalid environment variable name: '${name}'`)
    }

    let delimiter: string
    do {
        delimiter = `EOF_${randomBytes(16).toString('hex')}`
    } while (value.includes(delimiter))

    return `${name}<<${delimiter}\n${value}\n${delimiter}\n`
}

function main(): void {
    const { values, positionals } = parseArgs({
        allowPositionals: true,
        options: {
            'github-env': { type: 'string' },
        },
    })
    const envName = values['github-env']
    const envFile = process.env.GITHUB_ENV
    if (envName !== undefined && !envFile) {
        throw new Error('--github-env works only in GitHub Actions, where GITHUB_ENV is set')
    }

    const repo = positionals[0] || process.env.GITHUB_REPOSITORY
    if (!repo) {
        throw new Error('Pass the repository as "owner/repo", or set GITHUB_REPOSITORY')
    }
    validateRepo(repo)

    // An empty list usually means the checkout didn't fetch the tags
    const tags = listTags()
    const latest = findLatestVersion(tags)
    if (!latest) {
        throw new Error(
            `None of the ${tags.length} tags in the repository is a released version: were the tags fetched?`
        )
    }

    const doc: LatestDocument = {
        version: latest,
        link: `https://github.com/${repo}/releases/tag/${encodeURIComponent(latest)}`,
    }
    const releaseNotes = getReleaseNotes(latest)
    if (releaseNotes) {
        doc.releaseNotes = releaseNotes
    }

    // Keep stdout clean so callers can capture the JSON
    console.error(`The latest of ${tags.length} tags is ${latest}, ${releaseNotes ? 'with' : 'without'} release notes`)
    const json = JSON.stringify(doc)
    console.log(json)

    if (envName !== undefined && envFile) {
        appendFileSync(envFile, gitHubEnvEntry(envName, json))
        console.error(`Set ${envName} for the next steps`)
    }
}

if (import.meta.main) {
    try {
        main()
    } catch (err) {
        console.error(errorMessage(err))
        process.exitCode = 1
    }
}
