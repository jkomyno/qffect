import type { Collection, LocalOnlyCollectionUtils } from '@tanstack/react-db'

export type LocalDashboardCollection<T extends object, TKey extends string | number> = Collection<
  T,
  TKey,
  LocalOnlyCollectionUtils,
  never,
  T
>

/**
 * Mirror `rows` into `collection` using at most two batched writes: one delete
 * for the previous snapshot and one insert for the next snapshot.
 *
 * The previous row-at-a-time approach emitted one change event per row, and
 * every event rebuilt the full array downstream (`collection.toArray`), so
 * applying the demo's ~2.4k jobs cost O(n^2) and ran for seconds. Batching keeps
 * each apply to a handful of change events regardless of snapshot size, while
 * full replacement guarantees omitted optional fields cannot remain stale.
 */
export const replaceCollectionRows = <T extends object, TKey extends string | number>(
  collection: LocalDashboardCollection<T, TKey>,
  rows: readonly T[],
  _getKey: (row: T) => TKey,
): void => {
  const deleteKeys = [...collection.keys()]
  if (deleteKeys.length > 0) {
    collection.delete(deleteKeys)
  }

  if (rows.length > 0) {
    collection.insert([...rows])
  }
}
