<?php

namespace Pushin\LaravelRabbit\Tests\Unit;

use Illuminate\Container\Container;
use PhpAmqpLib\Wire\AMQPTable;
use Pushin\LaravelRabbit\Exceptions\ConfigurationException;
use Pushin\LaravelRabbit\Queue\RabbitQueue;
use Pushin\LaravelRabbit\RabbitManager;
use Pushin\LaravelRabbit\Tests\Fakes\FakeAmqpChannel;
use Pushin\LaravelRabbit\Tests\Fakes\FakeAmqpConnection;
use Pushin\LaravelRabbit\Tests\Fakes\FakeAmqpFactory;
use Pushin\LaravelRabbit\Tests\Fakes\FakeDeliveredMessage;
use PHPUnit\Framework\TestCase;

class RabbitQueueTopologyTest extends TestCase
{
    public function test_queue_arguments_are_unchanged_without_type_or_dead_letter(): void
    {
        $channel = new FakeAmqpChannel();

        $this->queue($channel)->pushRaw('{"uuid":"a"}', 'emails');

        $this->assertSame([], $channel->queueDeclarations[0]['arguments']);
        $this->assertCount(1, $channel->queueDeclarations);
    }

    public function test_it_declares_quorum_queues(): void
    {
        $channel = new FakeAmqpChannel();

        $this->queue($channel, ['queue_type' => 'quorum'])->pushRaw('{"uuid":"a"}', 'emails');

        $this->assertSame(['x-queue-type' => 'quorum'], $channel->queueDeclarations[0]['arguments']);
        $this->assertTrue($channel->queueDeclarations[0]['durable']);
    }

    public function test_explicit_queue_arguments_win_over_generated_ones(): void
    {
        $channel = new FakeAmqpChannel();

        $this->queue($channel, [
            'queue_type' => 'quorum',
            'queue_arguments' => ['x-queue-type' => 'classic', 'x-delivery-limit' => 5],
        ])->pushRaw('{"uuid":"a"}', 'emails');

        $this->assertSame(['x-queue-type' => 'classic', 'x-delivery-limit' => 5], $channel->queueDeclarations[0]['arguments']);
    }

    /**
     * @return iterable<string, array{array<string, mixed>}>
     */
    public static function invalidQueueTypes(): iterable
    {
        yield 'stream' => [['queue_type' => 'stream']];
        yield 'unknown' => [['queue_type' => 'lazy']];
        yield 'quorum transient' => [['queue_type' => 'quorum', 'durable' => false]];
        yield 'quorum exclusive' => [['queue_type' => 'quorum', 'exclusive' => true]];
        yield 'quorum auto delete' => [['queue_type' => 'quorum', 'auto_delete' => true]];
        yield 'quorum auto delete delay' => [['delay' => ['queue_type' => 'quorum', 'auto_delete' => true]]];
    }

    /**
     * @param array<string, mixed> $config
     */
    #[\PHPUnit\Framework\Attributes\DataProvider('invalidQueueTypes')]
    public function test_it_rejects_invalid_queue_types(array $config): void
    {
        $channel = new FakeAmqpChannel();

        $this->expectException(ConfigurationException::class);

        $this->queue($channel, $config)->later(10, 'Handler@handle', [], 'emails');
    }

    public function test_delay_queues_can_use_their_own_type(): void
    {
        $channel = new FakeAmqpChannel();

        $this->queue($channel, ['delay' => ['queue_type' => 'quorum']])->laterRaw(30, '{"uuid":"a"}', 'emails');

        $delay = $channel->queueDeclarations[1];
        $this->assertSame('laravel.delay.emails.30', $delay['queue']);
        $this->assertSame('quorum', $delay['arguments']['x-queue-type']);
        $this->assertSame(30000, $delay['arguments']['x-message-ttl']);
        $this->assertSame('emails', $delay['arguments']['x-dead-letter-routing-key']);
    }

    public function test_delivery_time_strategy_publishes_to_the_work_queue_with_a_delivery_time_header(): void
    {
        $channel = new FakeAmqpChannel();
        $before = (int) floor(microtime(true) * 1000);

        $this->queue($channel, ['exchange' => 'jobs', 'queue_type' => 'quorum', 'delay' => ['strategy' => 'delivery-time']])
            ->laterRaw(30, '{"uuid":"a"}', 'emails', ['attempts' => 3]);

        $this->assertCount(1, $channel->queueDeclarations);
        $this->assertSame('emails', $channel->queueDeclarations[0]['queue']);
        $this->assertSame(['jobs', 'emails'], [$channel->published[0]['exchange'], $channel->published[0]['routingKey']]);

        $headers = $channel->published[0]['message']->get('application_headers')->getNativeData();
        $this->assertGreaterThanOrEqual($before + 30000, $headers['x-opt-delivery-time']);
        $this->assertLessThan($before + 32000, $headers['x-opt-delivery-time']);
        $this->assertSame(3, $headers['laravel-attempts']);
    }

    public function test_delivery_time_strategy_requires_quorum_queues(): void
    {
        $channel = new FakeAmqpChannel();

        try {
            $this->queue($channel, ['delay' => ['strategy' => 'delivery-time']])->laterRaw(30, '{"uuid":"a"}', 'emails');
            $this->fail('Expected a configuration exception.');
        } catch (ConfigurationException) {
        }

        $this->assertSame([], $channel->published);
    }

    public function test_it_declares_the_dead_letter_queue_and_points_work_queues_at_it(): void
    {
        $channel = new FakeAmqpChannel();

        $queue = $this->queue($channel, ['dead_letter' => ['queue' => 'jobs.dead', 'queue_type' => 'quorum']]);
        $queue->pushRaw('{"uuid":"a"}', 'emails');
        $queue->pushRaw('{"uuid":"b"}', 'emails');

        $this->assertCount(2, $channel->queueDeclarations);
        $this->assertSame('jobs.dead', $channel->queueDeclarations[0]['queue']);
        $this->assertTrue($channel->queueDeclarations[0]['durable']);
        $this->assertSame(['x-queue-type' => 'quorum'], $channel->queueDeclarations[0]['arguments']);
        $this->assertSame([
            'x-dead-letter-exchange' => '',
            'x-dead-letter-routing-key' => 'jobs.dead',
        ], $channel->queueDeclarations[1]['arguments']);
    }

    public function test_the_dead_letter_queue_is_not_dead_lettered_into_itself(): void
    {
        $channel = new FakeAmqpChannel();

        $this->queue($channel, ['dead_letter' => ['queue' => 'jobs.dead']])->pushRaw('{"uuid":"a"}', 'jobs.dead');

        $this->assertCount(1, $channel->queueDeclarations);
        $this->assertSame([], $channel->queueDeclarations[0]['arguments']);
    }

    public function test_retry_moves_dead_letters_back_to_their_origin_without_touching_signatures(): void
    {
        $channel = new FakeAmqpChannel();
        $first = $this->deadLetter('{"uuid":"a"}', [
            'laravel-queue' => 'emails',
            'laravel-attempts' => 2,
            'laravel-signature' => 'original-signature',
            'x-first-death-queue' => 'emails',
            'x-first-death-reason' => 'rejected',
            'x-last-death-queue' => 'emails',
            'x-death' => [['queue' => 'emails', 'reason' => 'rejected', 'count' => 1]],
        ]);
        $second = $this->deadLetter('{"uuid":"b"}', [
            'laravel-queue' => 'reports',
            'x-death' => [['queue' => 'reports', 'reason' => 'delivery_limit', 'count' => 1]],
        ]);
        $channel->getQueues['jobs.dead'] = [$first, $second];

        $moved = $this->queue($channel, ['exchange' => 'jobs', 'dead_letter' => ['queue' => 'jobs.dead']])->retryDeadLetters(10);

        $this->assertSame(2, $moved);
        $this->assertTrue($first->acked);
        $this->assertTrue($second->acked);
        $this->assertSame(['jobs', 'emails'], [$channel->published[0]['exchange'], $channel->published[0]['routingKey']]);
        $this->assertSame('reports', $channel->published[1]['routingKey']);

        $message = $channel->published[0]['message'];
        $this->assertSame('{"uuid":"a"}', $message->getBody());
        $this->assertSame('a', $message->get('message_id'));
        $this->assertSame([
            'laravel-queue' => 'emails',
            'laravel-attempts' => 2,
            'laravel-signature' => 'original-signature',
        ], $message->get('application_headers')->getNativeData());
    }

    public function test_retry_respects_the_limit_and_the_target_override(): void
    {
        $channel = new FakeAmqpChannel();
        $channel->getQueues['jobs.dead'] = [
            $this->deadLetter('{"uuid":"a"}', ['x-first-death-queue' => 'emails']),
            $this->deadLetter('{"uuid":"b"}', ['x-first-death-queue' => 'emails']),
        ];

        $moved = $this->queue($channel, ['dead_letter' => ['queue' => 'jobs.dead']])->retryDeadLetters(1, 'replay');

        $this->assertSame(1, $moved);
        $this->assertCount(1, $channel->published);
        $this->assertSame('replay', $channel->published[0]['routingKey']);
        $this->assertCount(1, $channel->getQueues['jobs.dead']);
    }

    public function test_retry_falls_back_to_the_laravel_queue_for_delay_queue_deaths(): void
    {
        $channel = new FakeAmqpChannel();
        $channel->getQueues['jobs.dead'] = [
            $this->deadLetter('{"uuid":"a"}', ['x-first-death-queue' => 'laravel.delay.emails.30', 'laravel-queue' => 'emails']),
        ];

        $this->queue($channel, ['dead_letter' => ['queue' => 'jobs.dead']])->retryDeadLetters();

        $this->assertSame('emails', $channel->published[0]['routingKey']);
    }

    public function test_retry_refuses_to_loop_messages_into_the_dead_letter_queue(): void
    {
        $channel = new FakeAmqpChannel();
        $message = $this->deadLetter('{"uuid":"a"}', ['x-first-death-queue' => 'jobs.dead']);
        $channel->getQueues['jobs.dead'] = [$message];
        $queue = $this->queue($channel, ['dead_letter' => ['queue' => 'jobs.dead']]);

        try {
            $queue->retryDeadLetters();
            $this->fail('Expected a configuration exception.');
        } catch (ConfigurationException) {
        }

        $this->assertTrue($message->nacked);
        $this->assertTrue($message->requeued);
        $this->assertSame([], $channel->published);

        $this->expectException(ConfigurationException::class);
        $queue->retryDeadLetters(10, 'jobs.dead');
    }

    public function test_retry_requires_a_dead_letter_queue(): void
    {
        $this->expectException(ConfigurationException::class);

        $this->queue(new FakeAmqpChannel())->retryDeadLetters();
    }

    /**
     * @param array<string, mixed> $headers
     */
    private function deadLetter(string $body, array $headers): FakeDeliveredMessage
    {
        return new FakeDeliveredMessage($body, [
            'content_type' => 'application/json',
            'delivery_mode' => 2,
            'message_id' => json_decode($body, true)['uuid'],
            'application_headers' => new AMQPTable($headers),
        ]);
    }

    /**
     * @param array<string, mixed> $config
     */
    private function queue(FakeAmqpChannel $channel, array $config = []): RabbitQueue
    {
        $manager = new RabbitManager([
            'connection' => 'default',
            'connections' => [
                'default' => [
                    'host' => 'localhost',
                    'qos' => ['enabled' => false],
                    'publisher_confirms' => ['enabled' => false],
                ],
            ],
        ], new FakeAmqpFactory(new FakeAmqpConnection($channel)));

        $queue = new RabbitQueue($manager, array_replace_recursive([
            'rabbit_connection' => 'default',
            'queue' => 'default',
            'exchange' => '',
            'declare' => true,
            'durable' => true,
            'exclusive' => false,
            'auto_delete' => false,
            'security' => ['sign_payloads' => false, 'verify_payload_signatures' => false],
            'delay' => ['strategy' => 'ttl', 'queue_prefix' => 'laravel.delay.'],
        ], $config));

        $queue->setContainer(new Container());
        $queue->setConnectionName('rabbitmq');

        return $queue;
    }
}
