// What does it cost to give back the pages of a mapped file, and who pays? See "Files" in docs/execution.md.
//
//   cc -O2 -pthread bench/unmap.c -o target/unmap
//   for way in 0 1 2 3; do target/unmap $way 16 ~/blood_sql_ref/bench_data/tpch_sf10/lineitem.parquet; done
//
// Threads read a quarter of the file, 300 KB in every 1.2 MB, which is about what q06 of TPC-H reads of `lineitem`.
// Prints the best of 15 runs: until all is read (and given back by the threads, if they do that), and the last munmap.
#define _GNU_SOURCE
#include <fcntl.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#define PIECE 300000UL
#define STRIDE 1207000UL
#define SHARE (32UL << 20)
#define RUNS 15

enum { ONE_MUNMAP, AFTER_EACH_PIECE, PREAD, TOGETHER_AT_THE_END };
static const char *names[] = {"one munmap", "madvise after each piece", "pread", "madvise by all threads at the end"};

static int way, threads, fd, stop;
static size_t len;
static char *map;
static atomic_ulong next_piece, next_share, total;
static pthread_barrier_t barrier;

static double now(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return t.tv_sec * 1e3 + t.tv_nsec / 1e6;
}

static uint64_t sum(const char *p, size_t n) {
    uint64_t s = 0, x;
    for (size_t i = 0; i + 8 <= n; i += 8) {
        memcpy(&x, p + i, 8);
        s += x;
    }
    return s;
}

static void *work(void *unused) {
    (void)unused;
    char *buffer = malloc(PIECE);
    for (;;) {
        pthread_barrier_wait(&barrier);
        if (stop) break;
        uint64_t s = 0;
        size_t at;
        while ((at = atomic_fetch_add(&next_piece, 1) * STRIDE) + PIECE <= len) {
            if (way == PREAD && pread(fd, buffer, PIECE, at) != (ssize_t)PIECE) abort();
            s += sum(way == PREAD ? buffer : map + at, PIECE);
            if (way == AFTER_EACH_PIECE) {
                size_t from = (at + 4095) & ~4095UL, to = (at + PIECE) & ~4095UL;
                madvise(map + from, to - from, MADV_DONTNEED);
            }
        }
        if (way == TOGETHER_AT_THE_END) {
            pthread_barrier_wait(&barrier);
            while ((at = atomic_fetch_add(&next_share, 1) * SHARE) < len)
                madvise(map + at, at + SHARE < len ? SHARE : len - at, MADV_DONTNEED);
        }
        atomic_fetch_add(&total, s);
        pthread_barrier_wait(&barrier);
    }
    free(buffer);
    return 0;
}

int main(int argc, char **argv) {
    struct stat st;
    if (argc != 4 || (way = atoi(argv[1])) < 0 || way > 3 || (threads = atoi(argv[2])) < 1 || threads > 64) {
        fprintf(stderr, "unmap WAY THREADS FILE; WAY is 0 to 3, THREADS 1 to 64\n");
        return 2;
    }
    if ((fd = open(argv[3], O_RDONLY)) < 0 || fstat(fd, &st)) return perror(argv[3]), 1;
    len = st.st_size;
    pthread_barrier_init(&barrier, 0, threads + 1);
    pthread_t t[64];
    for (int i = 0; i < threads; i++) pthread_create(&t[i], 0, work, 0);
    double best = 1e9, reading = 0, closing = 0;
    for (int r = 0; r < RUNS; r++) {
        next_piece = next_share = 0;
        double a = now();
        if (way != PREAD && (map = mmap(0, len, PROT_READ, MAP_PRIVATE, fd, 0)) == MAP_FAILED) return perror("mmap"), 1;
        pthread_barrier_wait(&barrier);
        if (way == TOGETHER_AT_THE_END) pthread_barrier_wait(&barrier);
        pthread_barrier_wait(&barrier);
        double b = now();
        if (way != PREAD) munmap(map, len);
        double c = now();
        if (c - a < best) best = c - a, reading = b - a, closing = c - b;
    }
    struct timespec cpu;
    clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &cpu);
    printf("%-34s %2d threads: %6.1f ms, of which munmap %5.1f; CPU %5.0f ms\n", names[way], threads, reading + closing, closing,
           (cpu.tv_sec * 1e3 + cpu.tv_nsec / 1e6) / RUNS);
    stop = 1;
    pthread_barrier_wait(&barrier);
    for (int i = 0; i < threads; i++) pthread_join(t[i], 0);
    return 0;
}
