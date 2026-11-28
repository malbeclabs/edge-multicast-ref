// Bounded test endpoint. Each descriptor has a distinct UMEM frame for the whole run.
#include <arpa/inet.h>
#include <bpf/libbpf.h>
#include <net/if.h>
#include <errno.h>
#include <linux/if_link.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <xdp/xsk.h>

enum { DEPTH = 128, FRAME = 4096 };
static void check(int rc, const char *what) {
    if (rc) { fprintf(stderr, "%s: %s\n", what, strerror(abs(rc))); exit(1); }
}

int main(int argc, char **argv) {
    if (argc != 4) return 2;
    const int receiving = !strcmp(argv[1], "rx");
    const int count = atoi(argv[2]);
    if (count < 1 || count > DEPTH || (!receiving && strcmp(argv[1], "tx"))) return 2;
    alarm(12);
    unsigned char *mem;
    struct xsk_umem *umem;
    struct xsk_socket *xsk;
    struct xsk_ring_prod fill, tx;
    struct xsk_ring_cons rx, complete;
    struct xsk_umem_config uc = {.fill_size=DEPTH, .comp_size=DEPTH, .frame_size=FRAME};
    struct xsk_socket_config sc = {.rx_size=DEPTH, .tx_size=DEPTH,
        .libxdp_flags=XSK_LIBXDP_FLAGS__INHIBIT_PROG_LOAD, .xdp_flags=XDP_FLAGS_SKB_MODE,
        .bind_flags=XDP_COPY | XDP_USE_NEED_WAKEUP};
    check(posix_memalign((void **)&mem, FRAME, DEPTH * FRAME), "aligned UMEM");
    check(xsk_umem__create(&umem, mem, DEPTH * FRAME, &fill, &complete, &uc), "UMEM");
    check(xsk_socket__create(&xsk, "fec0", 0, umem, &rx, &tx, &sc), "AF_XDP copy bind");
    int fd = xsk_socket__fd(xsk);
    struct bpf_object *object = NULL;
    struct xdp_options opt = {};
    socklen_t optlen = sizeof(opt);
    if (getsockopt(fd, SOL_XDP, XDP_OPTIONS, &opt, &optlen) ||
        (opt.flags & XDP_OPTIONS_ZEROCOPY)) return 1;

    unsigned idx;
    if (receiving) {
        object = bpf_object__open_file(argv[3], NULL);
        if (!object || libbpf_get_error(object)) return 1;
        check(bpf_object__load(object), "BPF load");
        struct bpf_program *program = bpf_object__find_program_by_name(object, "redirect_rows");
        if (!program) return 1;
        int map = bpf_object__find_map_fd_by_name(object, "sockets");
        check(xsk_socket__update_xskmap(xsk, map), "XSKMAP entry");
        check(bpf_xdp_attach(if_nametoindex("fec0"), bpf_program__fd(program),
                             XDP_FLAGS_SKB_MODE | XDP_FLAGS_UPDATE_IF_NOEXIST, NULL), "XDP attach");
        if (xsk_ring_prod__reserve(&fill, DEPTH, &idx) != DEPTH) return 1;
        for (unsigned i = 0; i < DEPTH; ++i)
            *xsk_ring_prod__fill_addr(&fill, idx+i) = i * FRAME;
        xsk_ring_prod__submit(&fill, DEPTH);
        puts("READY");
        fflush(stdout);
        for (int i = 0; i < count; ++i) {
            while (!xsk_ring_cons__peek(&rx, 1, &idx)) {
                struct pollfd p = {fd, POLLIN, 0};
                if (poll(&p, 1, 100) < 0 && errno != EINTR) return 1;
            }
            const struct xdp_desc *d = xsk_ring_cons__rx_desc(&rx, idx);
            if (d->len > FRAME || d->addr + d->len > DEPTH * FRAME) return 1;
            uint16_t len = htons(d->len);
            if (fwrite(&len, 2, 1, stdout) != 1 || fwrite(mem+d->addr, d->len, 1, stdout) != 1) return 1;
            xsk_ring_cons__release(&rx, 1);
        }
    } else {
        if (xsk_ring_prod__reserve(&tx, count, &idx) != (unsigned)count) return 1;
        for (int i = 0; i < count; ++i) {
            uint16_t len;
            if (fread(&len, 2, 1, stdin) != 1) return 1;
            len = ntohs(len);
            if (!len || len > FRAME || fread(mem+i*FRAME, len, 1, stdin) != 1) return 1;
            *xsk_ring_prod__tx_desc(&tx, idx+i) = (struct xdp_desc){.addr=i*FRAME, .len=len};
        }
        xsk_ring_prod__submit(&tx, count);
        for (int done = 0; done < count;) {
            if (xsk_ring_prod__needs_wakeup(&tx) && sendto(fd,NULL,0,MSG_DONTWAIT,NULL,0) < 0 &&
                errno != EAGAIN && errno != ENOBUFS && errno != EBUSY) { perror("TX"); return 1; }
            unsigned n = xsk_ring_cons__peek(&complete, count-done, &idx);
            if (n) { done += n; xsk_ring_cons__release(&complete,n); }
        }
    }
    if (receiving) {
        check(bpf_xdp_detach(if_nametoindex("fec0"), XDP_FLAGS_SKB_MODE, NULL), "XDP detach");
        bpf_object__close(object);
    }
    xsk_socket__delete(xsk);
    xsk_umem__delete(umem);
    free(mem);
    return fflush(stdout) != 0;
}
