<?php

namespace Pushin\LaravelRabbit\Tests\Feature;

use PhpAmqpLib\Message\AMQPMessage;
use Pushin\LaravelRabbit\Contracts\AmqpConnectionFactory;
use Pushin\LaravelRabbit\Contracts\RabbitManagementClient;
use Pushin\LaravelRabbit\RabbitManager;
use Pushin\LaravelRabbit\Tests\Fakes\FakeAmqpConnection;
use Pushin\LaravelRabbit\Tests\Fakes\FakeAmqpFactory;
use Pushin\LaravelRabbit\Tests\Fakes\FakeManagementClient;
use Pushin\LaravelRabbit\Tests\TestCase;

class ArtisanCommandsTest extends TestCase
{
    public function test_check_command_verifies_connection_and_optional_queue(): void
    {
        $fake = $this->bindFakeRabbit();

        $this->artisan('rabbitmq:check', ['--queue' => 'orders'])
            ->expectsOutput('RabbitMQ connection [default] is reachable.')
            ->expectsOutput('Queue [orders] exists.')
            ->assertSuccessful();

        $this->assertSame('orders', $fake->connection->channel->queueDeclarations[0]['queue']);
        $this->assertTrue($fake->connection->channel->queueDeclarations[0]['passive']);
    }

    public function test_setup_command_declares_topology_and_laravel_queue(): void
    {
        $fake = $this->bindFakeRabbit();

        $this->artisan('rabbitmq:setup', ['--queue' => 'orders'])
            ->expectsOutput('RabbitMQ topology for connection [default] is ready.')
            ->expectsOutput('Laravel queue [orders] is ready.')
            ->assertSuccessful();

        $queues = array_column($fake->connection->channel->queueDeclarations, 'queue');

        $this->assertContains('orders', $queues);
    }

    public function test_stats_command_reports_available_queue_metrics(): void
    {
        $this->bindFakeRabbit();

        $this->artisan('rabbitmq:stats', ['queue' => 'orders'])
            ->expectsOutputToContain('pending')
            ->expectsOutputToContain('total')
            ->assertSuccessful();
    }

    public function test_stats_command_reports_management_api_metrics_when_enabled(): void
    {
        $this->bindFakeRabbit();
        $this->app->instance(RabbitManagementClient::class, new FakeManagementClient(queueStats: [
            "/\0orders" => [
                'messages' => 9,
                'messages_ready' => 6,
                'messages_unacknowledged' => 3,
            ],
        ], queueLists: [
            '/' => [
                ['name' => 'laravel.delay.orders.30', 'messages' => 4],
            ],
        ]));

        $this->artisan('rabbitmq:stats', ['queue' => 'orders'])
            ->expectsOutputToContain('management_api | enabled')
            ->expectsOutputToContain('reserved')
            ->assertSuccessful();
    }

    public function test_management_command_shows_queue_metrics(): void
    {
        $this->app->instance(RabbitManagementClient::class, new FakeManagementClient(queueStats: [
            "/\0orders" => [
                'name' => 'orders',
                'vhost' => '/',
                'messages' => 9,
                'messages_ready' => 6,
                'messages_unacknowledged' => 3,
                'consumers' => 2,
                'state' => 'running',
            ],
        ]));

        $this->artisan('rabbitmq:management', ['--queue' => 'orders'])
            ->expectsOutputToContain('messages_ready')
            ->expectsOutputToContain('messages_unacknowledged')
            ->assertSuccessful();
    }

    public function test_purge_command_clears_a_queue_when_forced(): void
    {
        $fake = $this->bindFakeRabbit();
        $fake->connection->channel->queuedMessages[] = new AMQPMessage('payload');

        $this->artisan('rabbitmq:purge', ['queue' => 'orders', '--force' => true])
            ->expectsOutput('Purged 1 message(s) from queue [orders].')
            ->assertSuccessful();

        $this->assertSame('orders', $fake->connection->channel->purges[0]['queue']);
    }

    public function test_install_command_outputs_required_environment_variables(): void
    {
        $this->artisan('rabbitmq:install')
            ->expectsOutput('Laravel Rabbit configuration published.')
            ->expectsOutput('QUEUE_CONNECTION=rabbitmq')
            ->expectsOutput('RABBITMQ_HOST=127.0.0.1')
            ->assertSuccessful();
    }

    public function test_consume_test_command_publishes_and_consumes_a_round_trip_message(): void
    {
        $fake = $this->bindFakeRabbit();
        $fake->connection->channel->loopbackPublishes = true;

        $this->artisan('rabbitmq:consume-test', ['--queue' => 'healthcheck'])
            ->expectsOutput('RabbitMQ consume test passed on queue [healthcheck].')
            ->expectsOutputToContain('Round-trip message')
            ->assertSuccessful();

        $this->assertSame('healthcheck', $fake->connection->channel->queueDeclarations[0]['queue']);
        $this->assertSame('healthcheck', $fake->connection->channel->published[0]['routingKey']);
    }

    public function test_doctor_command_runs_configuration_connection_driver_and_round_trip_checks(): void
    {
        $fake = $this->bindFakeRabbit();
        $fake->connection->channel->loopbackPublishes = true;

        config()->set('queue.default', 'rabbitmq');

        $this->artisan('rabbitmq:doctor', ['--queue' => 'doctor'])
            ->expectsOutput('Running RabbitMQ diagnostics for connection [default].')
            ->expectsOutput('[ok] Connection configuration found.')
            ->expectsOutput('[ok] Security policy passed.')
            ->expectsOutput('[ok] QUEUE_CONNECTION is rabbitmq.')
            ->expectsOutput('[ok] Laravel queue driver [rabbitmq] is registered.')
            ->expectsOutput('[ok] RabbitMQ connection opened.')
            ->expectsOutput('[ok] Publish/consume round-trip passed.')
            ->expectsOutput('RabbitMQ diagnostics passed.')
            ->assertSuccessful();
    }

    public function test_doctor_round_trip_uses_a_broker_named_exclusive_queue_by_default(): void
    {
        $fake = $this->bindFakeRabbit();
        $fake->connection->channel->loopbackPublishes = true;

        $this->artisan('rabbitmq:doctor')
            ->expectsOutput('[ok] Publish/consume round-trip passed.')
            ->assertSuccessful();

        $declaration = $fake->connection->channel->queueDeclarations[array_key_last($fake->connection->channel->queueDeclarations)];
        $this->assertSame('', $declaration['queue']);
        $this->assertTrue($declaration['exclusive']);
        $this->assertFalse($declaration['durable']);
        $this->assertTrue($declaration['autoDelete']);
        $this->assertSame('amq.gen-fake', $fake->connection->channel->published[array_key_last($fake->connection->channel->published)]['routingKey']);
    }

    public function test_consume_test_keeps_persistent_queues_non_exclusive(): void
    {
        $fake = $this->bindFakeRabbit();
        $fake->connection->channel->loopbackPublishes = true;

        $this->artisan('rabbitmq:consume-test')
            ->expectsOutput('RabbitMQ consume test passed on queue [broker-named exclusive queue].')
            ->assertSuccessful();
        $this->artisan('rabbitmq:consume-test', ['--queue' => 'healthcheck', '--durable' => true])->assertSuccessful();

        [$default, $durable] = $fake->connection->channel->queueDeclarations;
        $this->assertTrue($default['exclusive']);
        $this->assertFalse($durable['exclusive']);
        $this->assertTrue($durable['durable']);
    }

    public function test_consume_test_keep_queue_needs_a_name_and_is_durable(): void
    {
        $fake = $this->bindFakeRabbit();
        $fake->connection->channel->loopbackPublishes = true;

        $this->artisan('rabbitmq:consume-test', ['--keep-queue' => true])
            ->expectsOutput('--keep-queue needs --queue=<name>, otherwise the broker-named queue would be left behind.')
            ->assertFailed();

        $this->artisan('rabbitmq:consume-test', ['--keep-queue' => true, '--queue' => 'kept'])->assertSuccessful();

        $declaration = $fake->connection->channel->queueDeclarations[0];
        $this->assertSame('kept', $declaration['queue']);
        $this->assertTrue($declaration['durable']);
        $this->assertFalse($declaration['exclusive']);
        $this->assertFalse($declaration['autoDelete']);
    }

    public function test_doctor_reports_round_trip_errors_as_failures(): void
    {
        $fake = $this->bindFakeRabbit();
        $this->app->instance(\Pushin\LaravelRabbit\Support\RoundTripTester::class, new class extends \Pushin\LaravelRabbit\Support\RoundTripTester {
            public function run(\Pushin\LaravelRabbit\RabbitConnection $connection, string $queue, array $options = []): \Pushin\LaravelRabbit\Support\RoundTripResult
            {
                throw new \RuntimeException('RESOURCE_LOCKED');
            }
        });

        $this->artisan('rabbitmq:doctor', ['--queue' => 'busy'])
            ->expectsOutput('[fail] Publish/consume round-trip failed.')
            ->expectsOutput('RESOURCE_LOCKED')
            ->assertFailed();
    }

    public function test_dead_letters_command_requires_a_dead_letter_queue(): void
    {
        $this->bindFakeRabbit();

        $this->artisan('rabbitmq:dead-letters')
            ->expectsOutput('No dead letter queue is configured. Set RABBITMQ_QUEUE_DEAD_LETTER.')
            ->assertFailed();
    }

    public function test_dead_letters_command_shows_and_retries_messages(): void
    {
        $fake = $this->bindFakeRabbit();
        $this->app['config']->set('queue.connections.rabbitmq.dead_letter.queue', 'jobs.dead');
        $this->app['config']->set('queue.connections.rabbitmq.dead_letter.retry_queues', 'orders');
        $channel = $fake->connection->channel;
        $channel->getQueues['jobs.dead'] = [new \Pushin\LaravelRabbit\Tests\Fakes\FakeDeliveredMessage('{"uuid":"a"}', [
            'message_id' => 'a',
            'application_headers' => new \PhpAmqpLib\Wire\AMQPTable(['x-first-death-queue' => 'orders']),
        ]), new \Pushin\LaravelRabbit\Tests\Fakes\FakeDeliveredMessage('{"uuid":"b"}', [
            'message_id' => 'b',
            'application_headers' => new \PhpAmqpLib\Wire\AMQPTable(['x-first-death-queue' => 'billing']),
        ])];

        $this->artisan('rabbitmq:dead-letters')
            ->expectsOutput('Dead letter queue [jobs.dead] has 2 message(s).')
            ->assertSuccessful();

        $this->artisan('rabbitmq:dead-letters', ['--retry' => true, '--limit' => 0])
            ->expectsOutput('The --limit option must be at least 1.')
            ->assertFailed();

        $this->artisan('rabbitmq:dead-letters', ['--retry' => true])
            ->expectsOutput('Moved 1 message(s) out of dead letter queue [jobs.dead].')
            ->expectsOutput('Left 1 message(s) in the dead letter queue:')
            ->expectsOutput('  target not allowed: 1')
            ->assertSuccessful();

        $this->assertSame('orders', $channel->published[array_key_last($channel->published)]['routingKey']);
    }

    private function bindFakeRabbit(): FakeAmqpFactory
    {
        $fake = new FakeAmqpFactory(new FakeAmqpConnection());

        $this->app->instance(AmqpConnectionFactory::class, $fake);
        $this->app->forgetInstance(RabbitManager::class);

        return $fake;
    }
}
