/* SPDX-License-Identifier: BSD-3-Clause
 * Test-only, file-backed subset of ubs-mem. Compile against the SDK's
 * public headers. Run peers in the same private temporary directory.
 */
#include <stdbool.h>
#include <ubs_mem.h>
#include <dirent.h>
#include <fcntl.h>
#include <string.h>
#include <sys/mman.h>
#include <unistd.h>

int ubsmem_init_attributes(ubsmem_options_t *opts)
{
	memset(opts, 0, sizeof(*opts));
	return UBSM_OK;
}

int ubsmem_initialize(const ubsmem_options_t *opts)
{
	return opts ? UBSM_OK : UBSM_ERR_PARAM_INVALID;
}

int ubsmem_finalize(void)
{
	return UBSM_OK;
}

int ubsmem_create_region(const char *name, size_t size,
		const ubsmem_region_attributes_t *attrs)
{
	return name && !size && attrs->host_num ? UBSM_OK : UBSM_ERR_PARAM_INVALID;
}

int ubsmem_destroy_region(const char *name)
{
	return name ? UBSM_OK : UBSM_ERR_PARAM_INVALID;
}

static bool valid(const char *name)
{
	return !strncmp(name, "testub_e", 8) && !strchr(name, '/') &&
		strlen(name) <= MAX_SHM_NAME_LENGTH;
}

int ubsmem_shmem_allocate_with_provider(const ubs_mem_provider_t *provider,
		const char *name, size_t size, mode_t mode, uint64_t flags)
{
	if (!valid(name) || !provider || !size || (size % (4u << 20)) ||
			flags != (UBSM_FLAG_ONLY_IMPORT_NONCACHE |
				UBSM_FLAG_WR_DELAY_COMP | UBSM_FLAG_MMAP_HUGETLB_PMD))
		return UBSM_ERR_PARAM_INVALID;
	int fd = open(name, O_RDWR | O_CREAT | O_EXCL, mode);
	if (fd < 0)
		return UBSM_ERR_MEMORY;
	int rc = ftruncate(fd, size);
	close(fd);
	return rc ? UBSM_ERR_MEMORY : UBSM_OK;
}

int ubsmem_shmem_deallocate(const char *name)
{
	return valid(name) && unlink(name) == 0 ? UBSM_OK : UBSM_ERR_NOT_FOUND;
}

int ubsmem_shmem_list_lookup(const char *prefix, ubsmem_shmem_desc_t *list,
		uint32_t *count)
{
	DIR *dir = opendir(".");
	struct dirent *entry;
	uint32_t n = 0;

	if (!dir)
		return UBSM_ERR_MEMORY;
	while (n < *count && (entry = readdir(dir))) {
		struct stat st;
		if (!valid(entry->d_name) ||
				strncmp(entry->d_name, prefix, strlen(prefix)) ||
				stat(entry->d_name, &st) || !st.st_size)
			continue;
		memcpy(list[n].name, entry->d_name, strlen(entry->d_name) + 1);
		list[n++].size = st.st_size;
	}
	closedir(dir);
	*count = n;
	return UBSM_OK;
}

int ubsmem_shmem_map(void *addr, size_t len, int prot, int flags,
		const char *name, off_t off, void **ptr)
{
	int fd = valid(name) ? open(name, O_RDWR | O_NOFOLLOW) : -1;
	if (fd < 0)
		return UBSM_ERR_NOT_FOUND;
	*ptr = mmap(addr, len, prot, flags, fd, off);
	close(fd);
	return *ptr == MAP_FAILED ? UBSM_ERR_MEMORY : UBSM_OK;
}

int ubsmem_shmem_unmap(void *ptr, size_t len)
{
	return munmap(ptr, len) ? UBSM_ERR_MEMORY : UBSM_OK;
}
