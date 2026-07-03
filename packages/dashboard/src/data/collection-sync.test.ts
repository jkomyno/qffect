import { describe, expect, it } from 'vitest'
import { createCollection, localOnlyCollectionOptions } from '@tanstack/react-db'
import { replaceCollectionRows, type LocalDashboardCollection } from './collection-sync'

interface Row {
  readonly id: string
  readonly value: number
  readonly optional?: string
}

let collectionSequence = 0

const makeCollection = (): LocalDashboardCollection<Row, string> =>
  createCollection(
    localOnlyCollectionOptions<Row, string>({
      id: `collection-sync-test-${(collectionSequence += 1)}`,
      getKey: (row) => row.id,
    }),
  )

// Mirror how the store subscribes: rebuild the whole array on every change event.
// If a sync emits one event per row this counter blows up with the row count.
const countChangeEvents = (collection: LocalDashboardCollection<Row, string>): (() => number) => {
  let events = 0
  collection.subscribeChanges(
    () => {
      events += 1
      void collection.toArray
    },
    { includeInitialState: true },
  )
  return () => events
}

const rows = (count: number, value: number): readonly Row[] =>
  Array.from({ length: count }, (_, index) => ({ id: `row-${index}`, value }))

describe('replaceCollectionRows', () => {
  it('applies a large snapshot in a constant number of change events', () => {
    const collection = makeCollection()
    const events = countChangeEvents(collection)

    replaceCollectionRows(collection, rows(2000, 1), (row) => row.id)

    expect(collection.size).toBe(2000)
    // Batched writes keep this O(1); the row-at-a-time version produced ~2000.
    expect(events()).toBeLessThanOrEqual(5)
  })

  it('updates existing rows and removes dropped keys without per-row churn', () => {
    const collection = makeCollection()
    const events = countChangeEvents(collection)

    replaceCollectionRows(collection, rows(1000, 1), (row) => row.id)
    const afterInsert = events()

    replaceCollectionRows(collection, rows(600, 2), (row) => row.id)

    expect(collection.size).toBe(600)
    expect(collection.get('row-0')?.value).toBe(2)
    expect(collection.has('row-700')).toBe(false)
    expect(events() - afterInsert).toBeLessThanOrEqual(5)
  })

  it('clears optional fields that disappear from the next snapshot', () => {
    const collection = makeCollection()

    replaceCollectionRows(collection, [{ id: 'row-1', value: 1, optional: 'stale' }], (row) => row.id)
    replaceCollectionRows(collection, [{ id: 'row-1', value: 2 }], (row) => row.id)

    expect(collection.get('row-1')?.value).toBe(2)
    expect(collection.get('row-1')?.optional).toBeUndefined()
  })
})
