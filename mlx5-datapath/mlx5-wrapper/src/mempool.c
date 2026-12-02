/*
 * mempool.c - a simple, preallocated, virtually contiguous pool of memory
 * Mostly taken from caladan: https://github.com/shenango/caladan/blob/068f30e0d1d63ee745b3f03a5e2b7be560222fc2/base/mempool.c
 * For convenience with DMA operations, items are not allowed to straddle page
 * boundaries.
 */

#include <string.h>
#include <stdlib.h>
#include <stdio.h>
#include <assert.h>
#include <math.h>

#include <base/debug.h>
#include <base/mempool.h>
#include <base/mem.h>
#include <sys/mman.h>

#ifdef DEBUG

static void custom_mlx5_mempool_common_check(struct custom_mlx5_mempool *m, void *item)
{
	uintptr_t pos = (uintptr_t)item;
	uintptr_t start = (uintptr_t)m->buf;

	/* is the item within the bounds of the pool */
	assert(pos >= start && pos < start + m->len);

	/* is the item properly aligned */
	assert((start & (m->pgsize - 1)) % m->item_len == 0);
}

void __custom_mlx5_mempool_alloc_debug_check(struct custom_mlx5_mempool *m, void *item)
{
	custom_mlx5_mempool_common_check(m, item);

	/* poison the item */
	memset(item, 0xAB, m->item_len);
}

void __custom_mlx5_mempool_free_debug_check(struct custom_mlx5_mempool *m, void *item)
{
	custom_mlx5_mempool_common_check(m, item);

	/* poison the item */
	memset(item, 0xCD, m->item_len);
}

#endif /* DEBUG */

char *custom_mlx5_mempool_get_buffer_front(struct custom_mlx5_mempool *m, size_t index) {
	return (char *)m->buf + (index * (1 << m->log_item_len));
}

void *custom_mlx5_mempool_alloc(struct custom_mlx5_mempool *m)
{
	void *item;
	if (unlikely(m->allocated >= m->capacity))
		return NULL;
	item = m->free_items[m->allocated++];
	__custom_mlx5_mempool_alloc_debug_check(m, item);
    if (item == NULL) {
        NETPERF_DEBUG("Allocated null in mempool alloc: allocated: %lu, cap: %lu, mempool: %p", m->allocated, m->capacity, m);
    }
	return item;
}

int custom_mlx5_is_registered(struct custom_mlx5_mempool *mempool, size_t registration_unit) {
    if (mempool->registrations[registration_unit].lkey != -1 && mempool->registrations[registration_unit].mr != NULL) {
        return 1;
    } else {
        return 0;
    }
}

int32_t custom_mlx5_mempool_get_lkey(struct custom_mlx5_mempool *mempool, size_t registration_unit) {
    return mempool->registrations[registration_unit].lkey;
}

size_t custom_mlx5_mempool_find_registration_unit(struct custom_mlx5_mempool *mempool, void *page_address) {
    return (size_t)(((char *)page_address - (char *)mempool->buf) / mempool->registration_len);
}
int custom_mlx5_mempool_find_index(struct custom_mlx5_mempool *m, void *item) {
    // todo: MAKE THIS PANIC ON TRUE?
    /*if ((char *)item < (char *)m->buf && (char *)item >= ((char *)m->buf + m->len)) {
        return -1;
    }*/
    //NETPERF_DEBUG("Log item len: %lu, item: %p, mempool buf: %p, dif: %lu, returned index: %d", m->log_item_len, item, m->buf, (char *)item - (char *)m->buf, (int)(((char *)item - (char *)m->buf) >> m->log_item_len));
    return (int)(((char *)item - (char *)m->buf) >> m->log_item_len);
}

int custom_mlx5_is_allocated(struct custom_mlx5_mempool *mempool) {
    if (mempool->buf != NULL) {
        return 1;
    } else {
        return 0;
    }
}

void custom_mlx5_mempool_free(struct custom_mlx5_mempool *m, void *item) {
	__custom_mlx5_mempool_free_debug_check(m, item);
    if (m->allocated == 0) {
        NETPERF_WARN("Freeing item %p item back into mempool %p with mem allocated 0.\n", item, m);
        return;
    }
    //NETPERF_INFO("Freeing item %p back into mempool %p with allocated %lu", item, m, m->allocated);
    m->free_items[--m->allocated] = item;
    NETPERF_ASSERT(m->allocated <= m->capacity, "Overflow in mempool"); /* ensure no overflow */
}


void custom_mlx5_clear_mempool(struct custom_mlx5_mempool *mempool) {
    mempool->free_items = NULL;
    mempool->allocated = 0;
    mempool->capacity = 0;
    mempool->buf = NULL;
    mempool->len = 0;
    mempool->pgsize = 0;
    mempool->item_len = 0;
    mempool->registrations = NULL;
    mempool->registration_len = 0;
}

static int custom_mlx5_mempool_populate(struct custom_mlx5_mempool *m) {
	size_t items_per_page = m->pgsize / m->item_len;
	size_t nr_pages = m->len / m->pgsize;
    size_t nr_registrations = m->len / m->registration_len;
    m->nr_registrations = nr_registrations;
	int i, j;

	m->free_items = calloc(nr_pages * items_per_page, sizeof(void *));
	if (!m->free_items) {
            NETPERF_DEBUG("Calloc didn't allocate free items list.");
		return -ENOMEM;
    }
    m->ref_counts = calloc(nr_pages * items_per_page, sizeof(uint8_t));
    if (!m->ref_counts) {
        NETPERF_DEBUG("Calloc didn't allocate ref counts list.");
        return -ENOMEM;
    }

	for (i = 0; i < nr_pages; i++) {
		for (j = 0; j < items_per_page; j++) {
			m->free_items[m->capacity++] =
				(char *)m->buf + m->pgsize * i + m->item_len * j;
            m->ref_counts[i * j] = 0;
		}
	}

    NETPERF_DEBUG("Allocated Items per page: %u, item_len: %zu, # pages: %u, LEN: %zu, current capacity: %zu", (unsigned)items_per_page, m->item_len, (unsigned)nr_pages, m->len, m->capacity);

    m->registrations = calloc(nr_registrations, sizeof(struct custom_mlx5_registration_info));
    if (!m->registrations) {
        NETPERF_DEBUG("Calloc didn't allocate registrations.");
        return -ENOMEM;
    }
    /* Initialize all registrations to be unregistrered */
    for (i = 0; i < nr_registrations; i++) {
        m->registrations[i].lkey = -1;
        m->registrations[i].mr = NULL;
        m->registrations[i].starting_address = m->buf + i * m->registration_len;
    }
	return 0;
}

int custom_mlx5_mempool_pin(struct custom_mlx5_mempool *m) {
    if (m->buf != NULL) {
        return mlock(m->buf, m->len);
    } else {
        return -EINVAL;
    }
}

int custom_mlx5_mempool_unpin(struct custom_mlx5_mempool *m) {
    if (m->buf != NULL) {
        return munlock(m->buf, m->len);
    } else {
        return -EINVAL;
    }
}


/**
 * mempool_create - initializes a memory pool
 * @m: the memory pool to initialize
 * @len: the length of the buffer region managed by the pool
 * @pgsize: the size of the pages in the buffer region (must be uniform)
 * @item_len: the length of each item in the pool
 */
int custom_mlx5_mempool_create(struct custom_mlx5_mempool *m, size_t len,
		   size_t pgsize, size_t item_len, size_t registration_unit, uint32_t use_atomic_ops)
{
    size_t allocated_len = len + 2 * PGSIZE_2MB; // 4 additional MB (1 hugepage per side)

	if (item_len == 0 || !is_power_of_two(pgsize) || len % pgsize != 0) {
        NETPERF_WARN("Invalid params to create mempool.");
		return -EINVAL;
	}

    void *allocated_buf = custom_mlx5_mem_map_anom(NULL, allocated_len, pgsize, 0);
    if (allocated_buf ==  NULL) {
        NETPERF_WARN("mem_map_anom failed: resulting buffer is null: len %lu, pgsize %lu", len, pgsize);
        return -EINVAL;
    }

    if (allocated_buf == MAP_FAILED) {
        NETPERF_WARN("mem_map_anom failed: resulting buffer is 0xffffffffffffffff; len %lu, pgsize %lu num_pages %lu", len, pgsize, len / pgsize);
        return -EINVAL;
    }

    
	m->allocated = 0;
    m->allocated_buf = allocated_buf;
    m->allocated_len = allocated_len;
	m->buf = allocated_buf + ((-(int64_t)allocated_buf) & (PGSIZE_2MB - 1));
	m->len = len;
	m->pgsize = pgsize;
    m->num_pages = (len / pgsize);
	m->item_len = item_len;
    m->log_item_len = (size_t)(log2((float)item_len));
    m->use_atomic_ops = use_atomic_ops;
    m->registration_len = registration_unit;

    /*
    // pin the backing memory
    if (custom_mlx5_mempool_pin(m) != 0) {
        NETPERF_WARN("Failed to pin mlx5 mempool.");
        return -EINVAL;
    }
    */
       return custom_mlx5_mempool_populate(m);
}

/**
 * mempool_destroy - tears down a memory pool
 * @m: the memory pool to tear down.
 * Note: if the memory pool was registered, remember to unregister the region
 * with the NIC.
 */
void custom_mlx5_mempool_destroy(struct custom_mlx5_mempool *m)
{
	free(m->free_items);
    free(m->registrations);
    munmap(m->allocated_buf, m->allocated_len);
    return;
}
