/* SPDX-License-Identifier: BSD-3-Clause */
#ifndef UB_DEMO_LOG_H
#define UB_DEMO_LOG_H

#include <stdio.h>

#ifndef UB_DEMO_PERIODIC_LOGS
#define UB_DEMO_PERIODIC_LOGS 0
#endif

/* Constant condition: retain format checking, compile out normal periodic IO. */
#define UB_DEMO_LOG(...) do { \
	if (UB_DEMO_PERIODIC_LOGS) \
		printf(__VA_ARGS__); \
} while (0)

#endif
