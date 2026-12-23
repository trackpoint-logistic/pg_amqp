/*
 * Written by hand for pg_amqp: upstream generates this file with CMake
 * (generate_export_header). The library is compiled into pg_amqp.so and none of
 * its symbols are exported from it, so the macros are empty.
 */
#ifndef RABBITMQ_C_EXPORT_H
#define RABBITMQ_C_EXPORT_H

#define AMQP_EXPORT
#define AMQP_NO_EXPORT
#define AMQP_DEPRECATED __attribute__((__deprecated__))
#define AMQP_DEPRECATED_EXPORT AMQP_EXPORT AMQP_DEPRECATED
#define AMQP_DEPRECATED_NO_EXPORT AMQP_NO_EXPORT AMQP_DEPRECATED

#endif /* RABBITMQ_C_EXPORT_H */
