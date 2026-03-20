#pragma once

#include <atomic>
#include <cstddef>
#include <cstdlib>
#include <optional>

namespace buffer {

inline constexpr size_t CACHE_LINE = 64;

template<typename T, size_t Capacity>
class StaticRingBuffer {
    static_assert((Capacity & (Capacity - 1)) == 0, "Capacity must be a power of two");
    static_assert(Capacity >= 2, "Capacity must be at least 2");

    /* The bitmask. Instead of (index % Capacity) we do (index & MASK).
     * Only works because Capacity is a power of two. */
    static constexpr size_t MASK = Capacity -1;

public:
    StaticRingBuffer() : head_(0), tail_(0) {};

    /* Non-copyable */
    StaticRingBuffer(const StaticRingBuffer&) = delete;
    StaticRingBuffer& operator=(const StaticRingBuffer&) = delete;

    [[nodiscard]] bool push(const T& item) noexcept {
        const size_t h = head_.load(std::memory_order_relaxed);
        const size_t t = tail_.load(std::memory_order_acquire);
        if (h - t == Capacity) return false;

        buffer_[h & MASK] = item;
        head_.store(h + 1, std::memory_order_release);

        return true;
    }

    void push_wait(const T& item) noexcept {
        while (!push(item)) [[likely]] continue;
    }

    [[nodiscard]] std::optional<T> pop() noexcept {
        const size_t h = head_.load(std::memory_order_relaxed);
        const size_t t = tail_.load(std::memory_order_acquire);
        if (h == t) return std::nullopt;

        T item = buffer_[t & MASK];
        tail_.store(t + 1, std::memory_order_release);
        return item;
    }

    [[nodiscard]] T pop_wait() noexcept {
        std::optional<T> item;
        while (!(item = pop())) [[likely]] continue;
        return *item;
    }

    [[nodiscard]] size_t size() const noexcept {
        const size_t h = head_.load(std::memory_order_acquire);
        const size_t t = tail_.load(std::memory_order_acquire);
        return h - t;
    }

    [[nodiscard]] bool empty() const noexcept {
        return head_.load(std::memory_order_acquire) ==
               tail_.load(std::memory_order_acquire);
    }

    [[nodiscard]] bool full() const noexcept { return size() == Capacity; }

    [[nodiscard]] static constexpr size_t capacity() noexcept { return Capacity; }

private:
    alignas(CACHE_LINE) T buffer_[Capacity];
    alignas(CACHE_LINE) std::atomic<size_t> head_;
    alignas(CACHE_LINE) std::atomic<size_t> tail_;
};

template<typename T, size_t Capacity>
class StaticRingBufferCached {
    static_assert((Capacity & (Capacity - 1)) == 0, "Capacity must be a power of two");
    static_assert(Capacity >= 2, "Capacity must be at least 2");

    static constexpr size_t MASK = Capacity - 1;

public:
    StaticRingBufferCached() : head_(0), cached_tail_(0), tail_(0), cached_head_(0) {}
    StaticRingBufferCached(const StaticRingBufferCached&) = delete;
    StaticRingBufferCached& operator=(const StaticRingBufferCached&) = delete;

    [[nodiscard]] bool push(const T& item) noexcept {
        /* Load the current head_, RELAXED as only this function writes to head_ */
        const size_t h = head_.load(std::memory_order_relaxed);

        /* Use our cached_tail_ first */
        if (h - cached_tail_ == Capacity) {
            /* According to cached_tail_ our buffer is full, need to check the real tail_ */
            cached_tail_ = tail_.load(std::memory_order_acquire);
            if (h - cached_tail_ == Capacity) return false; /* Genuinely full */
        }

        /* Write the data into the slot */
        buffer_[h & MASK] = item;
        /* Store new head_ with RELEASE so writing buffer_[slot] cannot be reordered */
        head_.store(h + 1, std::memory_order_release);

        return true;
    }

    /* Blocking push - spins until space is available */
    void push_wait(const T& item) {
        while (!push(item)) [[likely]] continue;
    }

    [[nodiscard]] std::optional<T> pop() noexcept {
        /* Load the current tail_, RELAXED as only this function writes to tail_ */
        const size_t t = tail_.load(std::memory_order_relaxed);

        /* Use our cached_head_ first */
        if (cached_head_ == t) {
            /* According to cached_head_ our buffer is empty, need to check the read head_ */
            cached_head_ = head_.load(std::memory_order_acquire);
            if (cached_head_ == t) return std::nullopt;
        }

        /* Read the data from the slot */
        T item = buffer_[t & MASK];
        /* Store new tail_ with RELEASE so reading from buffer_[slot] cannot be reordered */
        tail_.store(t + 1, std::memory_order_release);

        return item;
    }

    /* Blocking pop - spins until an item is available
     * Use on*/
    [[nodiscard]] T pop_wait() noexcept {
        std::optional<T> item;
        while (!(item = pop())) [[likely]] continue;
        return *item;
    }

    /* Helpers */
    [[nodiscard]] size_t size() const noexcept {
        const size_t h = head_.load(std::memory_order_acquire);
        const size_t t = tail_.load(std::memory_order_acquire);
        return h - t;
    }

    [[nodiscard]] bool empty() const noexcept {
        return head_.load(std::memory_order_acquire) == 
               tail_.load(std::memory_order_acquire);
    }
    
    [[nodiscard]] bool full() const noexcept { return size() == Capacity; }
    [[nodiscard]] static constexpr size_t capacity() noexcept { return Capacity; }

private:
    /* Align buffer_ to its own cache line */
    alignas(CACHE_LINE) T buffer_[Capacity];

    /* Producer`s cache line: head_ + its cached copy of tail_ */
    alignas(CACHE_LINE) std::atomic<size_t> head_;
    size_t cached_tail_; /* Only read/written by the producer - same cache line is OK */

    /* Consumer`s cache line: tail_ + its cached copy of head_ */
    alignas(CACHE_LINE) std::atomic<size_t> tail_;
    size_t cached_head_; /* Only read/written by the consumer - same cache line is OK */
};

} /* namespace buffer */