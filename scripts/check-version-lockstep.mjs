#!/usr/bin/env node
import * as fs from 'node:fs'
import * as path from 'node:path'
import process from 'node:process'
import { fileURLToPath } from 'node:url'

const SCRIPT_DIR = path.dirname(fileURLToPath(import.meta.url))
const REPO_ROOT = path.resolve(SCRIPT_DIR, '..')

const paths = {
  workspace: path.join(REPO_ROOT, 'pnpm-workspace.yaml'),
  packageJson: path.join(REPO_ROOT, 'packages/qffect/package.json'),
  readme: path.join(REPO_ROOT, 'packages/qffect/README.md'),
  checkExamples: path.join(REPO_ROOT, '.agents/skills/effect-4/scripts/check-examples.mjs'),
}

const stripQuotes = (value) => {
  const trimmed = value.trim()
  if ((trimmed.startsWith("'") && trimmed.endsWith("'")) || (trimmed.startsWith('"') && trimmed.endsWith('"'))) {
    return trimmed.slice(1, -1)
  }
  return trimmed
}

const parseCatalog = (workspacePath) => {
  const catalog = new Map()
  let inCatalog = false

  for (const line of fs.readFileSync(workspacePath, 'utf8').split('\n')) {
    const trimmed = line.trim()

    if (!inCatalog) {
      if (/^catalog:\s*(?:#.*)?$/.test(line)) inCatalog = true
      continue
    }

    if (trimmed === '' || trimmed.startsWith('#')) continue
    if (/^\S/.test(line)) break

    const match = line.match(/^\s+([^:]+):\s*(.*?)\s*(?:#.*)?$/)
    if (!match) continue

    catalog.set(stripQuotes(match[1]), stripQuotes(match[2]))
  }

  return catalog
}

const failures = []

const fail = (file, message, expected, actual) => {
  failures.push({ actual, expected, file, message })
}

const requireCatalogPin = (catalog, packageName) => {
  const pin = catalog.get(packageName)
  if (pin === undefined || pin === '') {
    fail(paths.workspace, `missing catalog entry for ${packageName}`, 'catalog pin', pin ?? 'missing')
    return undefined
  }
  return pin
}

const catalog = parseCatalog(paths.workspace)
const expectedPins = {
  '@effect/sql-pg': requireCatalogPin(catalog, '@effect/sql-pg'),
  'drizzle-orm': requireCatalogPin(catalog, 'drizzle-orm'),
  effect: requireCatalogPin(catalog, 'effect'),
  typescript: requireCatalogPin(catalog, 'typescript'),
}

const peerPackages = ['effect', 'drizzle-orm', '@effect/sql-pg']

const packageJson = JSON.parse(fs.readFileSync(paths.packageJson, 'utf8'))
const peerDependencies = packageJson.peerDependencies ?? {}

for (const packageName of peerPackages) {
  const pin = expectedPins[packageName]
  if (pin === undefined) continue

  const actual = peerDependencies[packageName]
  const expected = `^${pin}`

  if (actual === undefined) {
    fail(paths.packageJson, `missing peer dependency for ${packageName}`, expected, 'missing')
  } else if (typeof actual !== 'string') {
    fail(paths.packageJson, `${packageName} peer dependency must be a string range`, expected, JSON.stringify(actual))
  } else if (!actual.startsWith('^')) {
    fail(paths.packageJson, `${packageName} peer dependency must use a caret range`, expected, actual)
  } else if (actual.slice(1) !== pin) {
    fail(paths.packageJson, `${packageName} peer dependency floor differs from catalog`, expected, actual)
  }
}

const readme = fs.readFileSync(paths.readme, 'utf8')
const readmeOccurrenceCounts = { 'drizzle-orm': 0, effect: 0 }
const readmeVersionPattern = /`(effect|drizzle-orm)@(\d[^`\s]*)`/g

for (const match of readme.matchAll(readmeVersionPattern)) {
  const packageName = match[1]
  const actualVersion = match[2]
  const expectedVersion = expectedPins[packageName]
  readmeOccurrenceCounts[packageName] += 1

  if (expectedVersion !== undefined && actualVersion !== expectedVersion) {
    fail(
      paths.readme,
      `${packageName} README floor differs from catalog`,
      `${packageName}@${expectedVersion}`,
      `${packageName}@${actualVersion}`,
    )
  }
}

for (const packageName of ['effect', 'drizzle-orm']) {
  const expectedVersion = expectedPins[packageName]
  if (expectedVersion !== undefined && readmeOccurrenceCounts[packageName] === 0) {
    fail(
      paths.readme,
      `missing backticked ${packageName}@<version> floor`,
      `one or more \`${packageName}@${expectedVersion}\` occurrences`,
      '0 occurrences',
    )
  }
}

const checkExamples = fs.readFileSync(paths.checkExamples, 'utf8')
const hardcodedVersionPatterns = [
  { label: 'EFFECT_VERSION', pattern: /\bEFFECT_VERSION\s*=\s*['"]\d/ },
  { label: 'TYPESCRIPT_VERSION', pattern: /\bTYPESCRIPT_VERSION\s*=\s*['"]\d/ },
]

for (const { label, pattern } of hardcodedVersionPatterns) {
  const match = checkExamples.match(pattern)
  if (match) {
    fail(
      paths.checkExamples,
      `${label} must be read from pnpm-workspace.yaml catalog`,
      'no hardcoded semver-looking literal',
      match[0],
    )
  }
}

if (failures.length > 0) {
  for (const failure of failures) {
    console.error(`${failure.file}: ${failure.message}`)
    console.error(`  expected: ${failure.expected}`)
    console.error(`  actual:   ${failure.actual}`)
  }
  process.exit(1)
}

console.log(
  [
    'OK: version lockstep checked',
    `effect ${expectedPins.effect}`,
    `drizzle-orm ${expectedPins['drizzle-orm']}`,
    `@effect/sql-pg ${expectedPins['@effect/sql-pg']}`,
    `typescript ${expectedPins.typescript}`,
  ].join('; '),
)
