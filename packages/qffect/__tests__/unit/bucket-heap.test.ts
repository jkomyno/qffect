import { assert, describe, it } from '@effect/vitest'
import { Order } from 'effect'
import { BucketedMinHeap } from 'src/util/bucket-heap'

interface Entry {
  readonly bucket: number
  readonly at: number
  readonly id: string
}

const byAtThenId: Order.Order<Entry> = Order.combine(
  Order.mapInput(Order.Number, (entry: Entry) => entry.at),
  Order.mapInput(Order.String, (entry: Entry) => entry.id),
)

const make = (entries: readonly Entry[] = []): BucketedMinHeap<Entry> => {
  const heap = new BucketedMinHeap<Entry>((entry) => entry.bucket, byAtThenId)
  for (const entry of entries) {
    heap.push(entry)
  }
  return heap
}

const everything = () => true
const due = (entry: Entry) => entry.at <= 5

const drain = (heap: BucketedMinHeap<Entry>, accept: (root: Entry) => boolean = everything): Entry[] => {
  const popped: Entry[] = []
  for (let entry = heap.popFirst(accept); entry !== undefined; entry = heap.popFirst(accept)) {
    popped.push(entry)
  }
  return popped
}

const drainMin = (heap: BucketedMinHeap<Entry>, accept: (root: Entry) => boolean = everything): Entry[] => {
  const popped: Entry[] = []
  for (let entry = heap.popMin(accept); entry !== undefined; entry = heap.popMin(accept)) {
    popped.push(entry)
  }
  return popped
}

describe('BucketedMinHeap', () => {
  it('starts empty and reports size', () => {
    const heap = make()
    assert.strictEqual(heap.size, 0)
    assert.isTrue(heap.isEmpty())
    assert.isUndefined(heap.peekFirst(everything))
    assert.isUndefined(heap.popFirst(everything))
    assert.isUndefined(heap.peekMin(everything))
    assert.isUndefined(heap.popMin(everything))
  })

  it('pops in (bucket key, order) order across buckets, including negative keys', () => {
    const heap = make([
      { bucket: 0, at: 1, id: 'zero-early' },
      { bucket: 5, at: 0, id: 'five' },
      { bucket: -3, at: 9, id: 'neg' },
      { bucket: 0, at: 1, id: 'zero-tie' },
      { bucket: 0, at: 0, id: 'zero-first' },
    ])
    assert.strictEqual(heap.size, 5)
    assert.deepStrictEqual(
      drain(heap).map((entry) => entry.id),
      ['neg', 'zero-first', 'zero-early', 'zero-tie', 'five'],
    )
    assert.strictEqual(heap.size, 0)
  })

  it('peeks without removing and pops the peeked element', () => {
    const heap = make([
      { bucket: 1, at: 2, id: 'b' },
      { bucket: 1, at: 1, id: 'a' },
    ])
    assert.strictEqual(heap.peekFirst(everything)?.id, 'a')
    assert.strictEqual(heap.size, 2)
    assert.strictEqual(heap.popFirst(everything)?.id, 'a')
    assert.strictEqual(heap.size, 1)
  })

  it('skips a whole bucket when its root fails the downward-closed predicate', () => {
    const heap = make([
      // The lowest bucket holds only entries the predicate rejects…
      { bucket: 0, at: 10, id: 'zero-late' },
      { bucket: 0, at: 12, id: 'zero-later' },
      // …so the walk takes from the next bucket instead.
      { bucket: 1, at: 1, id: 'one-early' },
    ])

    assert.strictEqual(heap.peekFirst(due)?.id, 'one-early')
    assert.strictEqual(heap.popFirst(due)?.id, 'one-early')
    // Nothing acceptable is left, but the rejected entries stay put.
    assert.isUndefined(heap.popFirst(due))
    assert.strictEqual(heap.size, 2)
    assert.deepStrictEqual(
      drain(heap).map((entry) => entry.id),
      ['zero-late', 'zero-later'],
    )
  })

  it('skips emptied buckets and reuses them on a later push', () => {
    const heap = make([
      { bucket: 0, at: 1, id: 'first' },
      { bucket: 2, at: 1, id: 'third' },
    ])
    assert.strictEqual(heap.popFirst(everything)?.id, 'first')
    // Bucket 0 is now empty: the walk falls through to bucket 2.
    assert.strictEqual(heap.peekFirst(everything)?.id, 'third')

    heap.push({ bucket: 0, at: 5, id: 'reused' })
    assert.strictEqual(heap.popFirst(everything)?.id, 'reused')
    assert.deepStrictEqual(
      drain(heap).map((entry) => entry.id),
      ['third'],
    )
  })

  it('handles interleaved pushes and pops across buckets', () => {
    const heap = make([{ bucket: 3, at: 1, id: 'c' }])
    heap.push({ bucket: 1, at: 7, id: 'a' })
    assert.strictEqual(heap.popFirst(everything)?.id, 'a')
    heap.push({ bucket: 2, at: 0, id: 'b' })
    heap.push({ bucket: 2, at: 1, id: 'b2' })
    assert.deepStrictEqual(
      drain(heap).map((entry) => entry.id),
      ['b', 'b2', 'c'],
    )
  })

  it('peekMin/popMin take the cross-bucket order-minimum, ignoring bucket key', () => {
    const heap = make([
      { bucket: 0, at: 5, id: 'zero-late' },
      { bucket: 9, at: 1, id: 'nine-early' },
      { bucket: 3, at: 1, id: 'three-early' },
      { bucket: 0, at: 2, id: 'zero-mid' },
    ])
    // peekFirst is bucket-key order (bucket 0's root); peekMin is the order
    // minimum across every bucket (lowest `at`, ties by id).
    assert.strictEqual(heap.peekFirst(everything)?.id, 'zero-mid')
    assert.strictEqual(heap.peekMin(everything)?.id, 'nine-early')
    assert.strictEqual(heap.size, 4)
    assert.deepStrictEqual(
      drainMin(heap).map((entry) => entry.id),
      ['nine-early', 'three-early', 'zero-mid', 'zero-late'],
    )
    assert.strictEqual(heap.size, 0)
  })

  it('peekMin/popMin skip buckets whose root fails the downward-closed predicate', () => {
    const heap = make([
      // The overall lowest `at` values sit in a bucket the predicate rejects…
      { bucket: 0, at: 10, id: 'zero-late' },
      { bucket: 0, at: 12, id: 'zero-later' },
      // …so the order-minimum among *accepted* roots wins instead.
      { bucket: 5, at: 3, id: 'five-due' },
      { bucket: 2, at: 4, id: 'two-due' },
    ])
    assert.strictEqual(heap.peekMin(due)?.id, 'five-due')
    assert.strictEqual(heap.popMin(due)?.id, 'five-due')
    assert.strictEqual(heap.popMin(due)?.id, 'two-due')
    // Nothing acceptable is left, but the rejected entries stay put.
    assert.isUndefined(heap.popMin(due))
    assert.strictEqual(heap.size, 2)
    assert.deepStrictEqual(
      drain(heap).map((entry) => entry.id),
      ['zero-late', 'zero-later'],
    )
  })
})
