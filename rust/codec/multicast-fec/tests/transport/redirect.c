// Generic XDP on the receiver's test veth. All other traffic passes.
#include <linux/bpf.h>
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_endian.h>
#include <linux/if_ether.h>
#include <linux/ip.h>
#include <linux/udp.h>

struct udp_wire_header {
    __be16 source_port;
    __be16 destination_port;
    __be16 length;
    __sum16 checksum;
};
_Static_assert(sizeof(struct udp_wire_header) == sizeof(struct udphdr), "UDP header size");

struct {
    __uint(type, BPF_MAP_TYPE_XSKMAP);
    __uint(max_entries, 1);
    __type(key, __u32);
    __type(value, __u32);
} sockets SEC(".maps");

SEC("xdp")
int redirect_rows(struct xdp_md *ctx)
{
    struct ethhdr *eth = (void *)(long)ctx->data;
    struct iphdr *ip = (void *)(eth + 1);
    struct udp_wire_header *udp = (void *)(ip + 1);
    if ((void *)(udp + 1) > (void *)(long)ctx->data_end ||
        eth->h_proto != bpf_htons(ETH_P_IP) ||
        ip->version != 4 || ip->ihl != 5 || ip->protocol != 17 ||
        ip->saddr != bpf_htonl(0xc0000201) || ip->daddr != bpf_htonl(0xe9fc0001) ||
        (ip->frag_off & bpf_htons(0xbfff)) ||
        udp->source_port != bpf_htons(49152) || udp->destination_port != bpf_htons(49153))
        return XDP_PASS;
    return bpf_redirect_map(&sockets, ctx->rx_queue_index, XDP_PASS);
}
char license_text[] SEC("license") = "GPL";
