/*
 * Written by hand for pg_amqp: upstream generates this file with CMake
 * (cmake/config.h.in). Linux only. TLS is not built, so ENABLE_SSL_ENGINE_API
 * is left undefined.
 */
#ifndef CONFIG_H
#define CONFIG_H

#define HAVE_SELECT
#define HAVE_POLL
#define AMQ_PLATFORM "Linux"

#endif /* CONFIG_H */
