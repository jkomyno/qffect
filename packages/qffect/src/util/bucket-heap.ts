import type { Order } from 'effect'
import { BinaryHeap } from './heap'

interface Bucket<A> {
  readonly key: number
  readonly heap: BinaryHeap<A>
}

/**
 * Min {@link BinaryHeap}s grouped into integer-keyed buckets that are walked
 * in ascending key order: the first element of the structure is the root of
 * the lowest-keyed non-empty bucket, and elements within one bucket order by
 * the explicit {@link Order.Order}. `push` is O(log b + log n), plus O(b)
 * when it opens a new bucket; the walks are O(b + log n), with `b` the
 * number of distinct keys ever pushed. Bucket keys must not be `NaN` — a
 * `NaN` key is a caller defect, like popping an empty {@link BinaryHeap}.
 *
 * {@link peekFirst} / {@link popFirst} (bucket-key order) and {@link peekMin} /
 * {@link popMin} (the order-minimum across all buckets) take an `accept`
 * predicate that must be downward-closed with respect to the bucket order — if
 * it rejects a value, it rejects everything the order places after that value —
 * so a bucket whose root is rejected holds nothing acceptable, and the walk
 * skips it whole. A bucket emptied by a pop is kept and skipped: bucket count
 * stays bounded by the distinct keys ever pushed, not by churn.
 */
export class BucketedMinHeap<A> {
  /** Ascending by `key`; the single source of bucket membership. */
  private readonly buckets: Bucket<A>[] = []
  private readonly bucketOf: (value: A) => number
  private readonly order: Order.Order<A>
  private count = 0

  constructor(bucketOf: (value: A) => number, order: Order.Order<A>) {
    this.bucketOf = bucketOf
    this.order = order
  }

  /** Number of elements across all buckets. O(1). */
  get size(): number {
    return this.count
  }

  isEmpty(): boolean {
    return this.count === 0
  }

  /** Inserts a new element into the bucket its key selects. O(log b + log n). */
  push(value: A): void {
    this.bucketAt(this.bucketOf(value)).push(value)
    this.count += 1
  }

  /**
   * The first element in (bucket key, order) order whose bucket root passes
   * `accept`, without removing it; `undefined` when no bucket root passes.
   */
  peekFirst(accept: (root: A) => boolean): A | undefined {
    const bucket = this.firstAcceptedBucket(accept)
    return bucket?.heap.peek()
  }

  /** Removes and returns the element {@link peekFirst} would return. O(b + log n). */
  popFirst(accept: (root: A) => boolean): A | undefined {
    const bucket = this.firstAcceptedBucket(accept)
    if (bucket === undefined) {
      return undefined
    }
    this.count -= 1
    return bucket.heap.pop()
  }

  /**
   * The element minimal by the bucket {@link Order.Order} across *all* buckets
   * whose root passes `accept`, ignoring bucket key — or `undefined` when none
   * does. Each bucket's root is its own order-minimum, so the global minimum is
   * the order-minimum of the accepted roots. O(b). This is the cross-bucket
   * "oldest acceptable first" path (ADR-0027), beside {@link peekFirst}'s
   * bucket-key-ordered path; `accept` carries the same downward-closed
   * requirement, so a rejected root still means the whole bucket is skipped.
   */
  peekMin(accept: (root: A) => boolean): A | undefined {
    return this.minAcceptedBucket(accept)?.heap.peek()
  }

  /** Removes and returns the element {@link peekMin} would return. O(b + log n). */
  popMin(accept: (root: A) => boolean): A | undefined {
    const bucket = this.minAcceptedBucket(accept)
    if (bucket === undefined) {
      return undefined
    }
    this.count -= 1
    return bucket.heap.pop()
  }

  private firstAcceptedBucket(accept: (root: A) => boolean): Bucket<A> | undefined {
    for (const bucket of this.buckets) {
      if (!bucket.heap.isEmpty() && accept(bucket.heap.peek())) {
        return bucket
      }
    }
    return undefined
  }

  private minAcceptedBucket(accept: (root: A) => boolean): Bucket<A> | undefined {
    let best: Bucket<A> | undefined
    for (const bucket of this.buckets) {
      if (bucket.heap.isEmpty() || !accept(bucket.heap.peek())) {
        continue
      }
      if (best === undefined || this.order(bucket.heap.peek(), best.heap.peek()) < 0) {
        best = bucket
      }
    }
    return best
  }

  /** The heap for `key`, created in sorted position on first use. */
  private bucketAt(key: number): BinaryHeap<A> {
    let low = 0
    let high = this.buckets.length
    while (low < high) {
      const mid = (low + high) >> 1
      if (this.buckets[mid].key < key) {
        low = mid + 1
      } else {
        high = mid
      }
    }
    const existing = this.buckets[low]
    if (existing !== undefined && existing.key === key) {
      return existing.heap
    }
    const heap = new BinaryHeap<A>(this.order)
    this.buckets.splice(low, 0, { key, heap })
    return heap
  }
}
