#include "ring_buffer.hpp"

#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <ratio>
#include <thread>
#include <print>
#include <string>

static void pass(const std::string name) { std::println("[PASS]: {}", name); }

static void section(const std::string name) { std::println("{}", name); }

/* StaticRingBuffer tests */

static void test_srb_empty_full() {
    constexpr size_t cap = 4;
    buffer::StaticRingBuffer<int, cap> rb;
    assert(rb.empty());
    assert(!rb.full());
    assert(rb.size() == 0);
    assert(rb.capacity() == cap);

    assert(rb.push(1) && rb.size() == 1);
    assert(rb.push(2) && rb.size() == 2);
    assert(rb.push(3) && rb.size() == 3);
    assert(rb.push(4) && rb.size() == 4);
    assert(rb.full());
    assert(!rb.push(99));

    pass("empty/full/capacity");
}

static void test_srb_fifo_order() {
    constexpr size_t cap = 4;
    buffer::StaticRingBuffer<int, cap> rb;

    for (int i = 0; i < (int)cap; i++) assert(rb.push(i));
    assert(rb.full());

    for (int i = 0; i < (int)cap; i++) {
        const auto v [[maybe_unused]] = rb.pop();
        assert(v.has_value() && *v == i);
    }
    assert(rb.empty());
    assert(!rb.pop().has_value()); /* empty -> nullopt */

    pass("FIFO order");
}

static void test_srb_wraparound() {
    constexpr size_t cap = 4;
    buffer::StaticRingBuffer<int, cap> rb;
    assert(rb.push(0) && rb.push(1) && rb.push(2) && rb.push(3));
    assert(rb.full());

    assert(*rb.pop() == 0);
    assert(*rb.pop() == 1);

    assert(rb.push(4) && rb.push(5));
    assert(rb.full());

    assert(*rb.pop() == 2);
    assert(*rb.pop() == 3);
    assert(*rb.pop() == 4);
    assert(*rb.pop() == 5);
    assert(rb.empty());
 
    pass("wraparound");
}

static void test_srb_spsc_correctness() {
    static buffer::StaticRingBuffer<int, 1024> rb;
    constexpr int N = 1'000'000;
    long long sum = 0;

    std::thread producer([&] {
        for (int i = 0; i < N; ++i) rb.push_wait(i);
    });
    std::thread consumer([&] {
        int received = 0;
        while (received < N) {
            if (auto v = rb.pop()) { sum+= *v; ++received; }
        }
    });
    producer.join();
    consumer.join();

    const long long expected [[maybe_unused]] = (long long)N * (N - 1) / 2;
    assert(sum == expected);

    pass("SPSC correctness (1M items, checksum)");
}

static void test_srb_throughput() {
    static buffer::StaticRingBuffer<int, 4096> rb;
    constexpr int N = 2'000'000;
    long long sum = 0;

    auto t0 = std::chrono::steady_clock::now();

    std::thread producer([&] {
        for (int i = 0; i < N; ++i) rb.push_wait(i);
    });
    std::thread consumer([&] {
        int received = 0;
        while (received < N) {
            if (auto v = rb.pop()) { sum += *v; ++received; }
        }
    });
    producer.join();
    consumer.join();

    auto t1 = std::chrono::steady_clock::now();
    double ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
    std::println("[INFO] StaticRingBuffer: {} msgs in {:6.1f} ms ({:5.0f} Msgs/s)", N, ms, N / ms / 1000.0);

    const long long expected [[maybe_unused]] = (long long)N * (N - 1) / 2;
    assert(sum == expected);
}

/* StaticRingBufferCached */

static void test_srbc_empty_full() {
    constexpr size_t cap = 4;
    buffer::StaticRingBufferCached<int, cap> rb;
    assert(rb.empty());
    assert(!rb.full());
    assert(rb.size() == 0);
    assert(rb.capacity() == cap);

    assert(rb.push(1) && rb.size() == 1);
    assert(rb.push(2) && rb.size() == 2);
    assert(rb.push(3) && rb.size() == 3);
    assert(rb.push(4) && rb.size() == 4);
    assert(rb.full());
    assert(!rb.push(99));

    pass("empty/full/capacity (cached)");
}

static void test_srbc_wraparound() {
    constexpr size_t cap = 4;
    buffer::StaticRingBufferCached<int, cap> rb;
    assert(rb.push(0) && rb.push(1) && rb.push(2) && rb.push(3));
    assert(rb.full());

    assert(*rb.pop() == 0);
    assert(*rb.pop() == 1);

    assert(rb.push(4) && rb.push(5));
    assert(rb.full());

    assert(*rb.pop() == 2);
    assert(*rb.pop() == 3);
    assert(*rb.pop() == 4);
    assert(*rb.pop() == 5);
    assert(rb.empty());
 
    pass("wraparound (cached)");
}

static void test_srbc_fifo_order() {
    constexpr size_t cap = 4;
    buffer::StaticRingBufferCached<int, cap> rb;

    for (int i = 0; i < (int)cap; i++) assert(rb.push(i));
    assert(rb.full());

    for (int i = 0; i < (int)cap; i++) {
        const auto v [[maybe_unused]] = rb.pop();
        assert(v.has_value() && *v == i);
    }
    assert(rb.empty());
    assert(!rb.pop().has_value()); /* empty -> nullopt */

    pass("FIFO order (cached)");
}

static void test_srbc_spsc_correctness() {
    static buffer::StaticRingBufferCached<int, 1024> rb;
    constexpr int N = 1'000'000;
    long long sum = 0;

    std::thread producer([&] {
        for (int i = 0; i < N; ++i) rb.push_wait(i);
    });
    std::thread consumer([&] {
        int received = 0;
        while (received < N) {
            if (auto v = rb.pop()) { sum+= *v; ++received; }
        }
    });
    producer.join();
    consumer.join();

    const long long expected [[maybe_unused]] = (long long)N * (N - 1) / 2;
    assert(sum == expected);

    pass("SPSC correctness (1M items, checksum) (cached)");
}

static void test_srbc_throughput() {
    static buffer::StaticRingBufferCached<int, 4096> rb;
    constexpr int N = 2'000'000;
    long long sum = 0;

    auto t0 = std::chrono::steady_clock::now();

    std::thread producer([&] {
        for (int i = 0; i < N; ++i) rb.push_wait(i);
    });
    std::thread consumer([&] {
        int received = 0;
        while (received < N) {
            if (auto v = rb.pop()) { sum += *v; ++received; }
        }
    });
    producer.join();
    consumer.join();

    auto t1 = std::chrono::steady_clock::now();
    double ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
    std::println("[INFO] StaticRingBufferCached: {} msgs in {:6.1f} ms ({:5.0f} Msgs/s)", N, ms, N / ms / 1000.0);

    const long long expected [[maybe_unused]] = (long long)N * (N - 1) / 2;
    assert(sum == expected);
}

int main() {
    section("StaticRingBuffer");
    test_srb_empty_full();
    test_srb_fifo_order();
    test_srb_wraparound();
    test_srb_spsc_correctness();

    section("StaticRingBufferCached");
    test_srbc_empty_full();
    test_srbc_fifo_order();
    test_srbc_wraparound();
    test_srbc_spsc_correctness();

    section("Throughput");
    test_srb_throughput();
    test_srbc_throughput();

    return 0;
}