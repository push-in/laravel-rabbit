# Changelog

All notable changes to `pushinbr/laravel-rabbit` will be documented in this file.

## [0.2.0] - 2026-12-30

### Added

- Quorum queue support: `RABBITMQ_QUEUE_TYPE=quorum` (driver), `RABBITMQ_QUEUE_DELAY_TYPE`, and `queue.type` on the low-level API (`classic`, `quorum`, `stream`), validated before the queue is declared.
- Dead letter queue: `RABBITMQ_QUEUE_DEAD_LETTER` declares one dead letter queue and points work queues at it.
- `rabbitmq:dead-letters` command to count dead-lettered messages and move them back with `--retry`: allowlisted targets only, signature checked against the target, mandatory publish with confirms, scheduling headers stripped, retry counter with a limit, and bad messages skipped without blocking the rest.
- `RABBITMQ_QUEUE_DEAD_LETTER_DECLARE_ARGUMENTS=false` for queues whose dead letter exchange comes from a policy.
- `delivery-time` delay strategy using RabbitMQ 4.4+ native quorum queue delivery delay (`x-opt-delivery-time`).
- RabbitMQ 4 integration test suite (`--testsuite Integration`) and a CI job that runs it with deprecated features denied.
- PHP 8.5 in the CI matrix.
- Documentation for quorum queues, dead lettering, and running workers on PAM.

### Changed

- **Behavior change:** when a publish waits for its confirm, a `basic.nack` from the broker now throws `PublishRejectedException`. Before, `dispatch()` and every other confirmed publish treated a nack as success and the message was lost.
- Exceptions thrown by `onAck()`, `onNack()` and `onReturned()` listeners are reported and no longer break the publish.
- The package now installs its own ack, nack and return handlers on each channel it publishes on. Handlers set directly on the native php-amqplib channel are replaced; register them through `onAck()`, `onNack()` and `onReturned()` instead.
- `rabbitmq:consume-test --keep-queue` declares a durable queue and requires `--queue`.
- `rabbitmq:doctor` reports a failed round trip as `[fail]` instead of crashing.
- Config files published before 0.2.0 still get the new `laravel_queue` keys (queue type, dead letter) from the package defaults.

- `rabbitmq:doctor` and `rabbitmq:consume-test` use an exclusive, broker-named queue by default. `consume-test --durable` creates a regular durable queue.
- Minimum `php-amqplib/php-amqplib` is now `^3.7.2` (3.7.0 and 3.7.1 emit PHP 8.4+ deprecations).
- The `x-delayed-message` strategy is documented as legacy: Team RabbitMQ no longer maintains the plugin.

### Fixed

- `rabbitmq:doctor` and `rabbitmq:consume-test` failed on RabbitMQ 4 brokers that deny transient non-exclusive queues (`Feature transient_nonexcl_queues is deprecated`).

## [0.1.3] - 2026-05-25

### Fixed

- Made publisher confirm mode selection idempotent per AMQP channel to avoid `Server ack'ed unknown delivery_tag` failures when publishing multiple Laravel queue jobs on the same RabbitMQ connection.

## [0.1.2] - 2026-05-18

### Changed

- Added Packagist metadata, including homepage, keywords, author, and support links.
- Added a Composer branch alias for the next `dev-main` development cycle.

## [0.1.1] - 2026-05-18

### Fixed

- Added compatibility for older Orchestra Testbench releases in the package test suite.
- Updated the GitHub Actions checkout action to the current Node 24 compatible major version.

## [0.1.0] - 2026-05-18

### Added

- Initial Laravel Rabbit release.
- RabbitMQ queue driver for Laravel's native queue worker flow.
- AMQP publishing and consuming helpers using `php-amqplib`.
- Topology declarations for exchanges, queues, bindings, and arguments.
- Delayed job support using TTL dead-letter queues and optional delayed exchanges.
- RabbitMQ Management HTTP API client and Artisan operations commands.
- TLS, publisher confirms, QoS, host failover, reconnect, payload signing, and security guards.
- PHPUnit test suite for unit, feature, service provider, and queue integration behavior.

[0.1.0]: https://github.com/push-in/laravel-rabbit/releases/tag/v0.1.0
[0.1.1]: https://github.com/push-in/laravel-rabbit/releases/tag/v0.1.1
[0.1.2]: https://github.com/push-in/laravel-rabbit/releases/tag/v0.1.2
[0.1.3]: https://github.com/push-in/laravel-rabbit/releases/tag/v0.1.3
