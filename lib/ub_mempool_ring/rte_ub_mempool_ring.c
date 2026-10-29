/* SPDX-License-Identifier: BSD-3-Clause */

#include <errno.h>
#include <stdint.h>
#include <string.h>

#include <rte_common.h>
#include <rte_errno.h>
#include <rte_log.h>
#include <rte_malloc.h>
#include <rte_mbuf.h>
#include <rte_mempool.h>
#include <rte_ring.h>

#include <rte_ub_mempool_ring.h>

RTE_LOG_REGISTER_DEFAULT(ub_mempool_ring_logtype, INFO);
#define RTE_LOGTYPE_UB_MEMPOOL_RING ub_mempool_ring_logtype
#define UB_MPR_LOG(level, ...) \
	RTE_LOG_LINE_PREFIX(level, UB_MEMPOOL_RING, "%s(): ", __func__, \
			    __VA_ARGS__)

/* Keep in sync with rte_ub_mempool.h: the ring does not include the
 * mempool's private header, so repeat the small burst bound here. */
#define UB_MPR_MAX_BURST 256U

struct rte_ub_mempool_ring {
	struct rte_ring *ring;
	struct rte_mempool *mp;
	uint32_t depth;
};

struct rte_ub_mempool_ring *
rte_ub_mempool_ring_create(struct rte_mempool *mp,
			   const struct rte_ub_mempool_ring_cfg *cfg)
{
	struct rte_ub_mempool_ring *q;
	struct rte_ring *ring;

	if (mp == NULL || cfg == NULL || cfg->name == NULL ||
	    cfg->name[0] == '\0' || cfg->depth < 2 ||
	    cfg->depth > RTE_RING_SZ_MASK ||
	    !rte_is_power_of_2(cfg->depth)) {
		rte_errno = EINVAL;
		return NULL;
	}
	ring = rte_ring_create(cfg->name, cfg->depth, cfg->socket_id,
			       RING_F_SP_ENQ | RING_F_SC_DEQ);
	if (ring == NULL)
		return NULL;
	q = rte_zmalloc_socket("ub_mempool_ring", sizeof(*q),
			       RTE_CACHE_LINE_SIZE, cfg->socket_id);
	if (q == NULL) {
		rte_ring_free(ring);
		rte_errno = ENOMEM;
		return NULL;
	}
	q->ring = ring;
	q->mp = mp;
	q->depth = cfg->depth;
	return q;
}

void
rte_ub_mempool_ring_destroy(struct rte_ub_mempool_ring *q)
{
	if (q == NULL)
		return;
	rte_ring_free(q->ring);
	rte_free(q);
}

static void
ub_mpr_free_chain(struct rte_mbuf *m)
{
	if (m != NULL)
		rte_pktmbuf_free(m);
}

/* Copy one direct mbuf chain into fresh UB chunks.  On failure the partial
 * destination chain is freed and NULL is returned. */
static struct rte_mbuf *
ub_mpr_copy_chain(struct rte_mempool *mp, struct rte_mbuf *src)
{
	struct rte_mbuf *head = NULL, *tail = NULL;
	uint16_t priv = rte_pktmbuf_priv_size(mp);
	uint16_t room = rte_pktmbuf_data_room_size(mp);

	for (struct rte_mbuf *s = src; s != NULL; s = s->next) {
		struct rte_mbuf *d;
		uint16_t copy_priv;

		if (s->ol_flags & RTE_MBUF_F_INDIRECT)
			goto fail;
		if (rte_mempool_get(mp, (void **)&d) < 0)
			goto fail;
		memset(d, 0, sizeof(*d));
		d->buf_addr = (char *)d + sizeof(*d) + priv;
		d->buf_len = room;
		d->buf_iova = RTE_BAD_IOVA;
		d->pool = mp;
		d->priv_size = priv;
		d->data_off = s->data_off;
		d->data_len = s->data_len;
		if ((uint32_t)s->data_off + s->data_len > room ||
		    s->data_len > s->buf_len) {
			rte_pktmbuf_free(d);
			goto fail;
		}
		d->pkt_len = s->pkt_len;
		d->nb_segs = s->nb_segs;
		d->ol_flags = s->ol_flags &
			~(RTE_MBUF_F_INDIRECT | RTE_MBUF_F_EXTERNAL);
		d->vlan_tci = s->vlan_tci;
		d->vlan_tci_outer = s->vlan_tci_outer;
		d->tx_offload = s->tx_offload;
		d->hash = s->hash;
		d->port = s->port;
		d->packet_type = s->packet_type;
		memcpy(d->dynfield1, s->dynfield1, sizeof(d->dynfield1));
		d->timesync = s->timesync;
		d->shinfo = NULL;
		d->next = NULL;
		rte_mbuf_refcnt_set(d, 1);

		copy_priv = s->priv_size < priv ? s->priv_size : priv;
		if (copy_priv != 0)
			memcpy((char *)d + sizeof(*d),
			       (char *)s + sizeof(*s), copy_priv);
		if (copy_priv < priv)
			memset((char *)d + sizeof(*d) + copy_priv, 0,
			       priv - copy_priv);
		if (s->data_len != 0)
			memcpy(rte_pktmbuf_mtod(d, void *),
			       rte_pktmbuf_mtod(s, void *), s->data_len);

		if (tail != NULL)
			tail->next = d;
		else
			head = d;
		tail = d;
	}
	return head;

fail:
	ub_mpr_free_chain(head);
	return NULL;
}

uint16_t
rte_ub_mempool_ring_send_burst(struct rte_ub_mempool_ring *q,
			       struct rte_mbuf **mbufs, uint16_t n, int copy)
{
	struct rte_mbuf *out[UB_MPR_MAX_BURST];
	struct rte_mbuf *orig[UB_MPR_MAX_BURST];
	uint8_t converted[UB_MPR_MAX_BURST];
	uint16_t m;

	if (q == NULL || mbufs == NULL || n == 0)
		return 0;
	for (uint16_t i = 0; i < n; i++) {
		if (mbufs[i] == NULL) {
			UB_MPR_LOG(WARNING, "NULL mbuf at index %u", i);
			return 0;
		}
	}
	if (n > UB_MPR_MAX_BURST) {
		UB_MPR_LOG(WARNING, "burst %u > max %u, clamped", n,
			   UB_MPR_MAX_BURST);
		n = UB_MPR_MAX_BURST;
	}
	if (!copy) {
		m = (uint16_t)rte_ring_enqueue_burst(q->ring,
				(void *const *)mbufs, n, NULL);
		return m;
	}

	for (uint16_t i = 0; i < n; i++) {
		struct rte_mbuf *dst = NULL;

		orig[i] = mbufs[i];
		converted[i] = 0;
		out[i] = mbufs[i];
		if (orig[i] == NULL)
			continue;
		dst = ub_mpr_copy_chain(q->mp, orig[i]);
		if (dst != NULL) {
			out[i] = dst;
			converted[i] = 1;
		}
	}
	m = (uint16_t)rte_ring_enqueue_burst(q->ring, (void *const *)out, n,
					     NULL);
	for (uint16_t i = 0; i < n; i++) {
		if (i < m) {
			if (converted[i])
				rte_pktmbuf_free(orig[i]);
		} else if (converted[i]) {
			rte_pktmbuf_free(out[i]);
		}
	}
	return m;
}

uint16_t
rte_ub_mempool_ring_recv_burst(struct rte_ub_mempool_ring *q,
			       struct rte_mbuf **mbufs, uint16_t max)
{
	if (q == NULL || mbufs == NULL || max == 0)
		return 0;
	return (uint16_t)rte_ring_dequeue_burst(q->ring, (void **)mbufs, max,
						NULL);
}
