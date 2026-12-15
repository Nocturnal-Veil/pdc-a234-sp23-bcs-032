// cpu_blur.c: 5x5 box blur, OpenMP. Usage: ./cpu_blur image.raw
#include <stdio.h>
#include <stdlib.h>
#include <omp.h>
#define W 4096
#define H 4096
#define R 2

int main(int argc, char** argv) {
    size_t n = (size_t)W * H;
    unsigned char* in = malloc(n);
    unsigned char* out = malloc(n);
    FILE* f = fopen(argv[1], "rb");
    if (!f || fread(in, 1, n, f) != n) { printf("cannot read image\n"); return 1; }
    fclose(f);

    double t0 = omp_get_wtime();
    #pragma omp parallel for
    for (int y = 0; y < H; y++)
        for (int x = 0; x < W; x++) {
            int s = 0;
            for (int dy = -R; dy <= R; dy++)
                for (int dx = -R; dx <= R; dx++) {
                    int yy = y + dy, xx = x + dx;
                    yy = yy < 0 ? 0 : (yy > H - 1 ? H - 1 : yy);
                    xx = xx < 0 ? 0 : (xx > W - 1 ? W - 1 : xx);
                    s += in[(size_t)yy * W + xx];
                }
            out[(size_t)y * W + x] = s / 25;
        }
    double t1 = omp_get_wtime();

    unsigned long long cs = 0;
    for (size_t i = 0; i < n; i++) cs += out[i];
    printf("threads = %d\ncompute_seconds = %.3f\nchecksum = %llu\n",
           omp_get_max_threads(), t1 - t0, cs);
    return 0;
}
