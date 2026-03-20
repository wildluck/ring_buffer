# Lock-Free Ring Buffer

A header-only, lock-free single-producer/single-consumer (SPSC) ring buffer in C++23.
Two implementationsare provided - a plain version and cached-optimized variant.

## Design

### Core idea
Both implementations use two monotonically increasing indices - `head_` (owned by the
producer) and `tail_` (owned by the consumer). Neither thread ever writes the other's 
index, so there is no contention to arbitrate with a muter. The buffer slot is selected
with a bitmask (`index & MASK`) instead of modulo, which requires the capacity to be a 
power of two.

```
head_ -> next write slot (producer writes, consumer reads)
tail_ -> next read  slot (consumer writes, producer reads)
```

Because indices never wrap at capacity they can grow forever as `size_t`. Full and
empty are distinguished without a sentinel slot: `h - t == Capacity` means full,
`h == t` means empty.

### Memory ordering
Every push/pop pair follows the same acquire/release pattern:

```
Producer                                Consumer
-----------------------                 -----------------------------------
relaxed load    head_                   relaxed load    tail_
acquire load    tail_                   acquire load    head_
write           buffer_[h & MASK]       read            buffer_[t & MASK]
release store   head_                   release store   tail_
```

The release store on `head_` synchronises with the consumer's acquire load on `head_`:
the consumer is guaranteed to see the payload written before the store. The symmetric
pattern on `tail_` ensures the producer sees freed slots. Without this pairing the CPU
or compiler could reorder the slot write past the index update - a silent data race on
weakly-ordered architectures such as ARM.

### False sharing

`head_` and `tail_` are placed on separate cache lines with `alignas(64)`. Withour this
both atomic would share a line, causing every producer write to invalidate the
consumer's cache and vice versa - invisible contention even though the two threads write
different variables. `buffer_` is also aligned to its own cache line for the same reason.

```
cache line 0 | buffer_[0 .. N]
cache line 1 | head_
cache line 2 | tail_
```

### StaticRingBufferCached

The cached veriant adds two plain `size_t` fields - `cached_tail_` on the producer's
cache line and `cached_head_` on the consumer's. Each thread checks its local copy
first and only falls through to the atomic acquire when the cached view says the buffer
is full or empty.

```
Producer push()
    if h - cached_tail_ == Capasity         <- cheap: same cache line as `head_`
        cached_tail_ = tail_.load(acquire)  <- expensize: cross_core only when needed
```

In a steady-state pipeline where producer and consumer run at similar rates, the cached
view is almost always fresh enough to avoid the cross-core acquire, reducing it from
once per item to onceevery several items. This accounts for the ~4x throughput
difference observed in benchmark.

## Benchmark

2 000 000 messages, SPSC, threads pinned to cores 0 and 1 (`taskset -c 0,1`),
compiled with `-O2`

| Implementation           | Time   | Thoughput   |
|--------------------------|--------|-------------|
| `StatisRingBuffer`       | ~16 ms | ~120 Mmsg/s |
| `StatisRingBufferCached` | ~4  ms | ~500 Mmsg/s |

The cached variant is ~4x faster. The gain comes entirely fromn eliminating the
cross-core acquire load on every iteration - the rest of the code is identical.

## Build
```bash
cmake -S . -B build
cmake --build build
taskset -c 0,1 ./build/ring_buffer_test
```

Require a C++23 compiler and CMake 3.16+. Tested on GCC 15.2.1.

## License
MIT