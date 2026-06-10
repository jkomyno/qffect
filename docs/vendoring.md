# Vendoring

`qffect` keeps selected upstream source trees as read-only git submodules. These references are for implementation research and upgrade review only.

Do not edit files under `vendor/**`, and do not import from those paths.

## Provenance

| Path                 | Source                                            | Version                          | Commit                                     |
| -------------------- | ------------------------------------------------- | -------------------------------- | ------------------------------------------ |
| `vendor/effect`      | `https://github.com/Effect-TS/effect-smol.git`    | `effect@4.0.0-beta.78`           | `a948948de01de4a625dc2962de18c6b11c2636ef` |
| `vendor/drizzle-orm` | `https://github.com/drizzle-team/drizzle-orm.git` | `drizzle-orm@1.0.0-rc.4-5d5b77c` | `5d5b77c4fe30a3a16f98bb663f1d7bbf6e39227c` |

## Populate References

```bash
git submodule update --init vendor/effect vendor/drizzle-orm
```

## Refresh Effect

1. Choose the target npm version and matching source commit.
2. Update the catalog pin in `pnpm-workspace.yaml`.
3. Check out the matching source commit:

```bash
git -C vendor/effect fetch --tags origin
git -C vendor/effect checkout <commit-or-tag>
pnpm install
git add pnpm-workspace.yaml pnpm-lock.yaml vendor/effect
```

4. Add or update an ADR when the upgrade changes public APIs, runtime semantics, or architecture guidance.

## Refresh Drizzle ORM

1. Choose the target npm version and matching source commit.
2. Update the catalog pin in `pnpm-workspace.yaml`.
3. Check out the matching source commit:

```bash
git -C vendor/drizzle-orm fetch --tags origin
git -C vendor/drizzle-orm checkout <commit-or-tag>
pnpm install
git add pnpm-workspace.yaml pnpm-lock.yaml vendor/drizzle-orm
```

4. Add or update an ADR when the upgrade changes SQL adapter design, migration posture, or supported database behavior.

## Tooling Exclusions

The root Oxlint and Oxfmt configurations ignore `vendor/**`. The workspace package glob only includes `packages/*`, so vendored references are not pnpm workspace packages.
