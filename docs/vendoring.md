# Vendoring

`qffect` keeps selected upstream source trees as read-only git submodules. These references are for implementation research and upgrade review only.

Do not edit files under `vendor/**`, and do not import from those paths.

## Provenance

| Path                 | Source                                            | Version                  | Commit                                     |
| -------------------- | ------------------------------------------------- | ------------------------ | ------------------------------------------ |
| `vendor/effect`      | `https://github.com/Effect-TS/effect-smol.git`    | `effect@4.0.0-beta.83`   | `cd7ab658994104bd6fe8f841f1440bea32c387f5` |
| `vendor/drizzle-orm` | `https://github.com/drizzle-team/drizzle-orm.git` | `drizzle-orm@1.0.0-rc.4` | `748058e837d9c4247330e3d45580cbdae52bffda` |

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
