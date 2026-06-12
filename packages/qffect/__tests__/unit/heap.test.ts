import { assert, describe, it } from '@effect/vitest'
import { Order } from 'effect'
import { maxBinaryHeap, minBinaryHeap } from 'src/util/heap'

const drain = <A>(heap: { isEmpty: () => boolean; pop: () => A }): A[] => {
  const popped: A[] = []
  while (!heap.isEmpty()) {
    popped.push(heap.pop())
  }
  return popped
}

describe('BinaryHeap', () => {
  it('starts empty and reports size', () => {
    const heap = minBinaryHeap(Order.Number)
    assert.strictEqual(heap.size, 0)
    assert.isTrue(heap.isEmpty())
  })

  it('peek and pop throw on an empty heap', () => {
    const heap = minBinaryHeap(Order.Number)
    assert.throws(() => heap.peek(), 'Heap is empty')
    assert.throws(() => heap.pop(), 'Heap is empty')
  })

  it('builds from an iterable and pops in ascending order', () => {
    const heap = minBinaryHeap(Order.Number, [30, 1, 50, 20, 40, 60, 100])
    assert.strictEqual(heap.size, 7)
    assert.deepStrictEqual(drain(heap), [1, 20, 30, 40, 50, 60, 100])
  })

  it('keeps the smallest element at the root across pushes', () => {
    const heap = minBinaryHeap(Order.Number)
    for (const value of [5, 3, 8, 1, 4]) {
      heap.push(value)
    }
    assert.strictEqual(heap.peek(), 1)
    assert.strictEqual(heap.size, 5)
    assert.deepStrictEqual(drain(heap), [1, 3, 4, 5, 8])
  })

  it('handles interleaved push and pop', () => {
    const heap = minBinaryHeap(Order.Number, [10, 20])
    heap.push(5)
    assert.strictEqual(heap.pop(), 5)
    heap.push(15)
    assert.strictEqual(heap.pop(), 10)
    assert.deepStrictEqual(drain(heap), [15, 20])
  })

  it('preserves duplicates', () => {
    const heap = minBinaryHeap(Order.Number, [3, 1, 3, 1, 2])
    assert.deepStrictEqual(drain(heap), [1, 1, 2, 3, 3])
  })

  it('pops in the order defined by a composite Order, ties broken deterministically', () => {
    interface Entry {
      readonly at: number
      readonly id: string
    }
    const byAtThenId: Order.Order<Entry> = Order.combine(
      Order.mapInput(Order.Number, (entry: Entry) => entry.at),
      Order.mapInput(Order.String, (entry: Entry) => entry.id),
    )
    const heap = minBinaryHeap(byAtThenId, [
      { at: 2, id: 'b' },
      { at: 1, id: 'z' },
      { at: 2, id: 'a' },
      { at: 1, id: 'a' },
    ])
    assert.deepStrictEqual(
      drain(heap).map((entry) => `${entry.at}:${entry.id}`),
      ['1:a', '1:z', '2:a', '2:b'],
    )
  })

  it('maxBinaryHeap pops in descending order', () => {
    const heap = maxBinaryHeap(Order.Number, [30, 1, 50, 20])
    assert.strictEqual(heap.peek(), 50)
    assert.deepStrictEqual(drain(heap), [50, 30, 20, 1])
  })
})
