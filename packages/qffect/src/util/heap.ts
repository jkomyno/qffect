import { Order } from 'effect'

/**
 * A binary heap backed by a flat array, ordered by an explicit
 * {@link Order.Order}: the root is the smallest element (use
 * {@link maxBinaryHeap} for the largest). `push` and `pop` are O(log n),
 * `peek` and `size` are O(1), and constructing from existing items is O(n)
 * via Floyd's heap construction.
 *
 * The heap never holds `Effect`s and never throws for domain reasons;
 * `peek`/`pop` on an empty heap is a caller defect, guarded by `size` or
 * {@link isEmpty}.
 */
export class BinaryHeap<A> {
  private readonly nodes: A[]
  /** `true` when the parent must sink below the child to restore the invariant. */
  private readonly shouldSwap: (parent: A, child: A) => boolean

  constructor(order: Order.Order<A>, items?: Iterable<A>) {
    this.shouldSwap = (parent, child) => order(parent, child) === 1
    this.nodes = items ? [...items] : []
    // Floyd's heap construction: sift down from every non-leaf in reverse
    // order. O(n), against O(n log n) for repeated pushes.
    for (let i = (this.nodes.length >> 1) - 1; i >= 0; i--) {
      this.heapifyDown(i)
    }
  }

  /** Number of elements in the heap. O(1). */
  get size(): number {
    return this.nodes.length
  }

  isEmpty(): boolean {
    return this.nodes.length === 0
  }

  /** The root element without removing it. Throws on an empty heap. */
  peek(): A {
    if (this.nodes.length === 0) {
      throw new Error('Heap is empty')
    }
    return this.nodes[0]
  }

  /** Removes and returns the root element. O(log n). Throws on an empty heap. */
  pop(): A {
    const root = this.peek()
    const last = this.nodes.pop()!
    if (this.nodes.length > 0) {
      this.nodes[0] = last
      this.heapifyDown(0)
    }
    return root
  }

  /** Inserts a new element. O(log n). */
  push(value: A): void {
    // Hole technique: move each displaced parent down one slot instead of
    // swapping, then place the new value once — h + 1 array writes for a
    // path of height h instead of 3h.
    let i = this.nodes.length
    this.nodes.push(value)
    while (i > 0) {
      const parent = (i - 1) >> 1
      if (!this.shouldSwap(this.nodes[parent], value)) {
        break
      }
      this.nodes[i] = this.nodes[parent]
      i = parent
    }
    this.nodes[i] = value
  }

  /** Sifts the node at `index` down until the heap property holds. O(log n). */
  private heapifyDown(index: number): void {
    const length = this.nodes.length
    let i = index
    // A node at position i is a leaf when i >= floor(length / 2); its left
    // child 2i + 1 is then always in bounds, only the right needs a check.
    while (i < length >> 1) {
      const left = (i << 1) + 1
      const right = left + 1
      let best = i
      if (this.shouldSwap(this.nodes[best], this.nodes[left])) {
        best = left
      }
      if (right < length && this.shouldSwap(this.nodes[best], this.nodes[right])) {
        best = right
      }
      if (best === i) {
        return
      }
      const swapped = this.nodes[i]
      this.nodes[i] = this.nodes[best]
      this.nodes[best] = swapped
      i = best
    }
  }
}

/** Min binary heap: the smallest element per `order` is at the root. */
export const minBinaryHeap = <A>(order: Order.Order<A>, items?: Iterable<A>): BinaryHeap<A> =>
  new BinaryHeap(order, items)

/** Max binary heap: the largest element per `order` is at the root. */
export const maxBinaryHeap = <A>(order: Order.Order<A>, items?: Iterable<A>): BinaryHeap<A> =>
  new BinaryHeap(Order.flip(order), items)
