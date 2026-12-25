/* threads that allocate, grow, shrink and free at random and look whether the contents stay */
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
static void *shared[64]; static size_t ssize[64]; static pthread_mutex_t m = PTHREAD_MUTEX_INITIALIZER;
static void fill(char *p, size_t n) { for (size_t i = 0; i + 8 <= n; i += 4096) *(uint64_t *)(p + i) = (uint64_t)p ^ i ^ n; if (n >= 8) *(uint64_t *)(p + (n - 8) / 8 * 8) = 77 ^ n; }
static void look(char *p, size_t n, char *was, size_t size, int whole) { for (size_t i = 0; i + 8 <= n; i += 4096) if (i != (size - 8) / 8 * 8 && *(uint64_t *)(p + i) != ((uint64_t)was ^ i ^ size)) { printf("bad at %zu of %zu\n", i, n); abort(); } if (whole && *(uint64_t *)(p + (n - 8) / 8 * 8) != (77 ^ n)) { printf("bad end\n"); abort(); } }
static void *work(void *a) { unsigned s = 17 * (long)a + 1; void *p[40] = {0}; size_t z[40]; for (int k = 0; k < 30000; k++) { int i = rand_r(&s) % 40; size_t n = 8 + ((size_t)rand_r(&s) % 4096 << (rand_r(&s) % 11)); int w = rand_r(&s) % 8;
    if (!p[i]) { if (w < 4) p[i] = malloc(n); else { p[i] = calloc(1, n); for (size_t j = 0; j + 8 <= n; j += 512) if (*(uint64_t *)((char *)p[i] + j)) { printf("not zero\n"); abort(); } } z[i] = n; fill(p[i], n); }
    else if (w < 3) { look(p[i], z[i], p[i], z[i], 1); void *was = p[i]; p[i] = realloc(p[i], n); look(p[i], n < z[i] ? n : z[i], was, z[i], 0); z[i] = n; fill(p[i], n); }
    else if (w < 5) { int j = rand_r(&s) % 64; look(p[i], z[i], p[i], z[i], 1); pthread_mutex_lock(&m); void *q = shared[j]; size_t t = ssize[j]; shared[j] = p[i]; ssize[j] = z[i]; pthread_mutex_unlock(&m); p[i] = q; z[i] = t; }
    else { look(p[i], z[i], p[i], z[i], 1); free(p[i]); p[i] = 0; } } return 0; }
int main(void) { pthread_t t[8]; for (long i = 0; i < 8; i++) pthread_create(&t[i], 0, work, (void *)i); for (int i = 0; i < 8; i++) pthread_join(t[i], 0); printf("ok\n"); }
