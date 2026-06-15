import type { Collection, LocalOnlyCollectionUtils } from '@tanstack/react-db'

export type LocalDashboardCollection<T extends object, TKey extends string | number> = Collection<
  T,
  TKey,
  LocalOnlyCollectionUtils,
  never,
  T
>

/**
 * Mirror `rows` into `collection` using at most three batched writes: one delete
 * for keys that disappeared, one insert for new keys, and one update for keys
 * that changed.
 *
 * The previous row-at-a-time approach emitted one change event per row, and
 * every event rebuilt the full array downstream (`collection.toArray`), so
 * applying the demo's ~2.4k jobs cost O(n^2) and ran for seconds. Batching keeps
 * each apply to a handful of change events regardless of snapshot size.
 */
export const replaceCollectionRows = <T extends object, TKey extends string | number>(
  collection: LocalDashboardCollection<T, TKey>,
  rows: readonly T[],
  getKey: (row: T) => TKey,
): void => {
  const nextKeys = new Set(rows.map(getKey))
  const deleteKeys = [...collection.keys()].filter((key) => !nextKeys.has(key))
  if (deleteKeys.length > 0) {
    collection.delete(deleteKeys)
  }

  const inserts: T[] = []
  const updateKeys: TKey[] = []
  const updateRows: T[] = []
  for (const row of rows) {
    const key = getKey(row)
    if (collection.has(key)) {
      updateKeys.push(key)
      updateRows.push(row)
    } else {
      inserts.push(row)
    }
  }

  if (inserts.length > 0) {
    collection.insert(inserts)
  }
  if (updateKeys.length > 0) {
    collection.update(updateKeys, (drafts) => {
      drafts.forEach((draft, index) => {
        Object.assign(draft, updateRows[index]!)
      })
    })
  }
}
