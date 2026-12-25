/* A trial. Large buffers come from address space of our own that asks for huge pages, the others from glibc.
   LO: the smallest block (KB), START: what all threads take from one arena before each gets its own (MB), KEEP: freed memory that stays (MB), FROM: the first memory, in small pages (MB), SLOW: how many us a huge page may take, HUGE=0: never. */
#define _GNU_SOURCE
#include <errno.h>
#include <malloc.h>
#include <pthread.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <time.h>
#ifdef WRAP
#define REAL(f) __real_##f
#define OURS(f) __wrap_##f
#else
#define REAL(f) __libc_##f
#define OURS(f) f
#endif
extern void *REAL(malloc)(size_t); extern void REAL(free)(void *); extern void *REAL(calloc)(size_t, size_t); extern void *REAL(realloc)(void *, size_t);
#ifdef WRAP
extern int __real_posix_memalign(void **, size_t, size_t);
#else
extern void *__libc_memalign(size_t, size_t);
#endif
typedef uint32_t u32;
#define GRAN 4096ul
#define SPAN (1ul << 40)
#define AREA (2ul << 20)
#define MORE (8ul << 20)
#define ARENAS 64
#define BINS 128
/* For the first and the last granule of a run: its length, and FREE. For the first of a free run also how much of it was used, and its neighbours in the list. */
#define FREE (1u << 31)
struct run { u32 len, hot, next, prev; };
struct arena { pthread_mutex_t lock; u32 p, end; unsigned long filled[2]; u32 bins[BINS]; } __attribute__((aligned(128)));
static char *base; static struct run *runs; static struct arena arenas[ARENAS]; static unsigned char owner[SPAN / AREA + 1];
static u32 top, last; static unsigned long fresh, kept, lo = 16ul << 10, start = 64ul << 20, keep = 1ul << 30; static u32 small; static int bad; static unsigned long slow = 1000; static int huge = 1, state;
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER; static int threads; static __thread struct arena *me;
static unsigned long number(const char *name, unsigned long unit, unsigned long other) { const char *e = getenv(name); return e && *e ? strtoul(e, 0, 10) * unit : other; }
static void setup(void) {
  lo = number("LO", 1024, lo); start = number("START", 1 << 20, start); keep = number("KEEP", 1 << 20, keep); huge = number("HUGE", 1, 1);
  slow = number("SLOW", 1, slow); small = (AREA + number("FROM", 1 << 20, 8 << 20)) / GRAN;
  char *b = mmap(0, SPAN, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
  void *r = mmap(0, SPAN / GRAN * sizeof(struct run), PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
  if (b == MAP_FAILED || r == MAP_FAILED) { state = 2; return; }
  runs = r; last = SPAN / GRAN - AREA / GRAN; top = AREA / GRAN; char *a = (char *)(((uintptr_t)b + (2 << 20) - 1) & ~((2ul << 20) - 1)); __atomic_store_n(&base, a, __ATOMIC_RELEASE); state = 1; }
static int ours(void *p) { return base && (char *)p >= base && (char *)p < base + SPAN; }
static int bin(u32 n) { if (n < 4) return n; int l = 31 - __builtin_clz(n); return l * 4 + ((n >> (l - 2)) & 3); }
static void put(struct arena *a, u32 at, u32 len, u32 hot) { int b = bin(len); runs[at] = (struct run){len | FREE, hot, a->bins[b], 0}; runs[at + len - 1].len = len | FREE; if (a->bins[b]) runs[a->bins[b]].prev = at; a->bins[b] = at; a->filled[b / 64] |= 1ul << (b % 64); if (hot) __atomic_fetch_add(&kept, hot, __ATOMIC_RELAXED); }
static void take(struct arena *a, u32 at) { u32 len = runs[at].len & ~FREE; int b = bin(len); u32 n = runs[at].next, p = runs[at].prev; if (n) runs[n].prev = p; if (p) runs[p].next = n; else if (!(a->bins[b] = n)) a->filled[b / 64] &= ~(1ul << (b % 64)); if (runs[at].hot) __atomic_fetch_sub(&kept, runs[at].hot, __ATOMIC_RELAXED); }
static void use(u32 at, u32 len) { runs[at].len = len; runs[at + len - 1].len = len; }
/* Touches the last huge page that this block begins, if others will share it: two threads that touch it first would both clear it.
   Where memory is in pieces, the kernel may look for a huge page for milliseconds: then no more are asked for. */
static void begin(u32 at, u32 end) {
  u32 unit = (end - 1) & ~511u; if (unit < at || !(end & 511)) return;
  struct timespec x, y; clock_gettime(CLOCK_MONOTONIC, &x); *(volatile char *)(base + (unsigned long)(end - 1) * GRAN) = 0; clock_gettime(CLOCK_MONOTONIC, &y);
  long us = (y.tv_sec - x.tv_sec) * 1000000 + (y.tv_nsec - x.tv_nsec) / 1000;
  if (us > (long)slow && __atomic_add_fetch(&bad, 1, __ATOMIC_RELAXED) >= 2) { huge = 0; madvise(base + (unsigned long)(unit + 512) * GRAN, (unsigned long)(top - unit) * GRAN, MADV_NOHUGEPAGE); } }
/* The start of a run of n granules, and whether it may hold something other than zeros. */
static u32 find(struct arena *a, u32 n, int *dirty, int more) {
  int b = bin(n); u32 at = a->bins[b]; for (int k = 0; at && k < 16 && (runs[at].len & ~FREE) < n; k++) at = runs[at].next;
  if (at && (runs[at].len & ~FREE) < n) at = 0;
  if (!at) for (b++; b < BINS; b = (b | 63) + 1) { unsigned long w = a->filled[b / 64] >> (b % 64); if (w) { at = a->bins[b + __builtin_ctzl(w)]; break; } }
  if (at) { u32 len = runs[at].len & ~FREE, hot = runs[at].hot; take(a, at); *dirty = hot > 0; if (len > n) put(a, at + n, len - n, hot == len ? len - n : hot < len - n ? hot : len - n); use(at, n); return at; }
  if (!more) return 0;
  if (a->end - a->p < n) {
    u32 one = AREA / GRAN, area = ((n > MORE / GRAN ? n : MORE / GRAN) + one - 1) / one * one; pthread_mutex_lock(&lock); if (top + area > last) { pthread_mutex_unlock(&lock); return 0; }
    u32 from = top; top += area; pthread_mutex_unlock(&lock); memset(owner + from / one, a - arenas + 1, area / one);
    if (a->end == from) a->end += area; else { if (a->end > a->p) { use(a->p, a->end - a->p); put(a, a->p, a->end - a->p, 0); } a->p = from; a->end = from + area; }
    u32 first = from > small ? from : small; if (huge && first < from + area) madvise(base + first * GRAN, (from + area - first) * GRAN, MADV_HUGEPAGE); }
  at = a->p; a->p += n;
  if (huge && a->p > small) begin(at, a->p);
  __atomic_fetch_add(&fresh, n * GRAN, __ATOMIC_RELAXED); *dirty = 0; use(at, n); return at; }
static void *get(size_t bytes, int zero) {
  if (!state) { pthread_mutex_lock(&lock); if (!state) { for (int i = 0; i < ARENAS; i++) pthread_mutex_init(&arenas[i].lock, 0); setup(); } pthread_mutex_unlock(&lock); }
  if (!me) me = &arenas[1 + __sync_fetch_and_add(&threads, 1) % (ARENAS - 1)];
  int dirty = 0; u32 at = 0, n = (bytes + GRAN - 1) / GRAN; struct arena *all = arenas, *a = me;
  if (state == 1 && bytes >= lo && bytes < SPAN / 2) {
    if (fresh >= start) { pthread_mutex_lock(&a->lock); at = find(a, n, &dirty, 0); pthread_mutex_unlock(&a->lock); }
    if (!at) { pthread_mutex_lock(&all->lock); at = find(all, n, &dirty, fresh < start); pthread_mutex_unlock(&all->lock); }
    if (!at) { pthread_mutex_lock(&a->lock); at = find(a, n, &dirty, 1); pthread_mutex_unlock(&a->lock); } }
  if (!at) return zero ? REAL(calloc)(1, bytes) : REAL(malloc)(bytes);
  char *p = base + at * GRAN; if (zero && dirty) memset(p, 0, bytes); return p; }
static struct arena *of(u32 at) { int i = owner[at / (AREA / GRAN)]; return i ? &arenas[i - 1] : 0; }
/* Whether the granule belongs to a free run of this arena. */
static int is_free(struct arena *a, u32 at) { return of(at) == a && !(at >= a->p && at < a->end) && (runs[at].len & FREE); }
static void give(void *p) {
  u32 at = ((char *)p - base) / GRAN; struct arena *a = of(at); pthread_mutex_lock(&a->lock); u32 len = runs[at].len, hot = len, end = at + len;
  if (is_free(a, end)) { hot += runs[end].hot; len += runs[end].len & ~FREE; take(a, end); }
  if (is_free(a, at - 1)) { u32 l = runs[at - 1].len & ~FREE; at -= l; hot += runs[at].hot; len += l; take(a, at); }
  /* Too much is kept: whole huge pages go back, and only when a lot of the run is in use, so that one call serves many blocks. */
  if (hot >= 1024 && (kept + hot) * GRAN > keep) { u32 from = (at + 511) & ~511u, to = (at + len) & ~511u; if (to > from) { madvise(base + from * GRAN, (to - from) * GRAN, MADV_DONTNEED); hot = len - (to - from); } }
  put(a, at, len, hot); pthread_mutex_unlock(&a->lock); }
static size_t room(void *p) { return runs[((char *)p - base) / GRAN].len * GRAN; }
static int grow(void *p, size_t bytes) {
  u32 at = ((char *)p - base) / GRAN, n = (bytes + GRAN - 1) / GRAN; int ok = 0; struct arena *a = of(at); pthread_mutex_lock(&a->lock); u32 len = runs[at].len, end = at + len;
  if (a->p == end && a->end > end) { if (a->end - end >= n - len) { a->p += n - len; __atomic_fetch_add(&fresh, (n - len) * GRAN, __ATOMIC_RELAXED); use(at, n); ok = 1; } }
  else if (is_free(a, end) && (runs[end].len & ~FREE) >= n - len) { u32 l = runs[end].len & ~FREE, hot = runs[end].hot, rest = l - (n - len); take(a, end); if (rest) put(a, at + n, rest, hot < rest ? hot : rest); use(at, n); ok = 1; }
  pthread_mutex_unlock(&a->lock); return ok; }
void *OURS(malloc)(size_t n) { return n >= lo ? get(n, 0) : REAL(malloc)(n); }
void OURS(free)(void *p) { if (p && ours(p)) give(p); else REAL(free)(p); }
void *OURS(calloc)(size_t a, size_t b) { size_t n; return !__builtin_mul_overflow(a, b, &n) && n >= lo ? get(n, 1) : REAL(calloc)(a, b); }
void *OURS(realloc)(void *p, size_t n) {
  if (!p) return OURS(malloc)(n);
  size_t old; if (ours(p)) { old = room(p); if (n <= old && (n * 2 > old || old <= 2 * GRAN)) return p; if (n > old && grow(p, n)) return p; } else { if (n < lo) return REAL(realloc)(p, n); old = malloc_usable_size(p); }
  void *q = OURS(malloc)(n); if (!q) return 0; memcpy(q, p, old < n ? old : n); OURS(free)(p); return q; }
#ifdef WRAP
int __wrap_posix_memalign(void **r, size_t a, size_t n) { if (a <= GRAN && n >= lo) { *r = get(n, 0); if (*r) return 0; } return __real_posix_memalign(r, a, n); }
#else
void *memalign(size_t a, size_t n) { if (a > GRAN || n < lo) return __libc_memalign(a, n); void *p = get(n, 0); return ours(p) ? p : (free(p), __libc_memalign(a, n)); }
void *aligned_alloc(size_t a, size_t n) { return memalign(a, n); }
int posix_memalign(void **r, size_t a, size_t n) { void *p = memalign(a, n); if (!p) return ENOMEM; *r = p; return 0; }
#endif
