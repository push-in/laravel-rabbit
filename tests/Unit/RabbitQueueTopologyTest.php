<?php

namespace Pushin\LaravelRabbit\Tests\Unit;

use Illuminate\Container\Container;
use PhpAmqpLib\Message\AMQPMessage;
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

    public function test_retry_moves_dead_letters_back_to_their_origin_and_strips_scheduling_headers(): void
    {
        $channel = new FakeAmqpChannel();
        $first = $this->deadLetter('{"uuid":"a"}', [
            'laravel-queue' => 'emails',
            'laravel-attempts' => 2,
            'x-first-death-queue' => 'emails',
            'x-first-death-reason' => 'rejected',
            'x-last-death-queue' => 'emails',
            'x-death' => [['queue' => 'emails', 'reason' => 'rejected', 'count' => 1]],
            'x-opt-delivery-time' => 4102444800000,
            'x-delay' => 999999,
            'x-delivery-count' => 99,
        ]);
        $second = $this->deadLetter('{"uuid":"b"}', [
            'laravel-queue' => 'reports',
            'laravel-attempts' => -999,
            'x-death' => [['queue' => 'reports', 'reason' => 'delivery_limit', 'count' => 1]],
        ]);
        $channel->getQueues['jobs.dead'] = [$first, $second];

        $result = $this->queue($channel, ['exchange' => 'jobs', 'dead_letter' => ['queue' => 'jobs.dead', 'retry_queues' => 'emails, reports']])->retryDeadLetters(10);

        $this->assertSame(['moved' => 2, 'skipped' => 0, 'reasons' => []], $result);
        $this->assertTrue($first->acked);
        $this->assertTrue($second->acked);
        $this->assertSame(['jobs', 'emails'], [$channel->published[0]['exchange'], $channel->published[0]['routingKey']]);
        $this->assertTrue($channel->published[0]['mandatory']);
        $this->assertSame('reports', $channel->published[1]['routingKey']);

        $message = $channel->published[0]['message'];
        $this->assertSame('{"uuid":"a"}', $message->getBody());
        $this->assertSame('a', $message->get('message_id'));
        $this->assertSame([
            'laravel-queue' => 'emails',
            'laravel-attempts' => 2,
            'laravel-dead-letter-retries' => 1,
        ], $message->get('application_headers')->getNativeData());
        $this->assertSame(0, $channel->published[1]['message']->get('application_headers')->getNativeData()['laravel-attempts']);
    }

    public function test_retry_only_targets_allowed_queues_and_keeps_going_past_bad_messages(): void
    {
        $channel = new FakeAmqpChannel();
        $forged = $this->deadLetter('{"uuid":"evil"}', ['x-first-death-queue' => 'payments.internal']);
        $self = $this->deadLetter('{"uuid":"loop"}', ['x-first-death-queue' => 'jobs.dead']);
        $good = $this->deadLetter('{"uuid":"ok"}', ['x-first-death-queue' => 'default']);
        $channel->getQueues['jobs.dead'] = [$forged, $self, $good];

        $result = $this->queue($channel, ['dead_letter' => ['queue' => 'jobs.dead']])->retryDeadLetters();

        $this->assertSame(['moved' => 1, 'skipped' => 2, 'reasons' => ['target not allowed' => 2]], $result);
        // permanently skipped messages are parked at the back of the dead letter queue, unchanged
        $this->assertSame(['jobs.dead', 'jobs.dead', 'default'], array_column($channel->published, 'routingKey'));
        $this->assertSame('{"uuid":"evil"}', $channel->published[0]['message']->getBody());
        $this->assertSame(['x-first-death-queue' => 'payments.internal'], $channel->published[0]['message']->get('application_headers')->getNativeData());
        $this->assertNotContains('payments.internal', array_column($channel->queueDeclarations, 'queue'));
        $this->assertTrue($forged->acked && ! $forged->nacked);
        $this->assertTrue($self->acked);
        $this->assertTrue($good->acked);
    }

    public function test_retry_keeps_messages_the_broker_cannot_route(): void
    {
        $channel = new FakeAmqpChannel();
        $channel->unroutable = ['default'];
        $message = $this->deadLetter('{"uuid":"a"}', ['x-first-death-queue' => 'default']);
        $channel->getQueues['jobs.dead'] = [$message];

        $result = $this->queue($channel, ['declare' => false, 'dead_letter' => ['queue' => 'jobs.dead']])->retryDeadLetters();

        $this->assertSame(['moved' => 0, 'skipped' => 1, 'reasons' => ['unroutable target' => 1]], $result);
        $this->assertFalse($message->acked);
        $this->assertTrue($message->nacked && $message->requeued);
    }

    public function test_retry_requeues_the_current_message_when_publishing_fails(): void
    {
        $channel = new class extends FakeAmqpChannel {
            public function basicPublish(AMQPMessage $message, string $exchange = '', string $routingKey = '', bool $mandatory = false, bool $immediate = false, ?int $ticket = null): void
            {
                throw new \RuntimeException('connection lost');
            }
        };
        $message = $this->deadLetter('{"uuid":"a"}', ['x-first-death-queue' => 'default']);
        $channel->getQueues['jobs.dead'] = [$message];

        try {
            $this->queue($channel, ['dead_letter' => ['queue' => 'jobs.dead']])->retryDeadLetters();
            $this->fail('Expected the publish failure to bubble up.');
        } catch (\RuntimeException) {
        }

        $this->assertFalse($message->acked);
        $this->assertTrue($message->nacked && $message->requeued);
    }

    public function test_retry_checks_signatures_against_the_target_and_never_resigns(): void
    {
        $key = 'test-signing-key';
        $sign = static fn (string $queue, string $body): string => hash_hmac('sha256', $queue . "\n" . $body, $key);
        $channel = new FakeAmqpChannel();
        $valid = $this->deadLetter('{"uuid":"a"}', ['x-first-death-queue' => 'emails', 'laravel-signature' => $sign('emails', '{"uuid":"a"}'), 'laravel-signature-algorithm' => 'hmac-sha256']);
        $otherQueue = $this->deadLetter('{"uuid":"b"}', ['x-first-death-queue' => 'emails', 'laravel-signature' => $sign('reports', '{"uuid":"b"}'), 'laravel-signature-algorithm' => 'hmac-sha256']);
        $channel->getQueues['jobs.dead'] = [$valid, $otherQueue];

        $result = $this->queue($channel, [
            'security' => ['sign_payloads' => true, 'verify_payload_signatures' => true, 'signing_key' => $key],
            'dead_letter' => ['queue' => 'jobs.dead', 'retry_queues' => ['emails']],
        ])->retryDeadLetters();

        $this->assertSame(['moved' => 1, 'skipped' => 1, 'reasons' => ['invalid signature' => 1]], $result);
        $headers = $channel->published[0]['message']->get('application_headers')->getNativeData();
        $this->assertSame($sign('emails', '{"uuid":"a"}'), $headers['laravel-signature']);
    }

    public function test_retry_stops_moving_a_message_after_the_retry_limit(): void
    {
        $channel = new FakeAmqpChannel();
        $message = $this->deadLetter('{"uuid":"a"}', ['x-first-death-queue' => 'default', 'laravel-dead-letter-retries' => 3]);
        $channel->getQueues['jobs.dead'] = [$message];

        $result = $this->queue($channel, ['dead_letter' => ['queue' => 'jobs.dead', 'max_retries' => 3]])->retryDeadLetters();

        $this->assertSame(['moved' => 0, 'skipped' => 1, 'reasons' => ['retry limit reached' => 1]], $result);
        $this->assertSame(['jobs.dead'], array_column($channel->published, 'routingKey'));
        $this->assertSame(3, $channel->published[0]['message']->get('application_headers')->getNativeData()['laravel-dead-letter-retries']);
    }

    public function test_retry_respects_the_limit_and_the_operator_target(): void
    {
        $channel = new FakeAmqpChannel();
        $channel->getQueues['jobs.dead'] = [
            $this->deadLetter('{"uuid":"a"}', ['x-first-death-queue' => 'elsewhere']),
            $this->deadLetter('{"uuid":"b"}', ['x-first-death-queue' => 'elsewhere']),
        ];

        $result = $this->queue($channel, ['dead_letter' => ['queue' => 'jobs.dead']])->retryDeadLetters(1, 'replay');

        $this->assertSame(1, $result['moved']);
        $this->assertSame(['replay'], array_column($channel->published, 'routingKey'));
        $this->assertCount(1, $channel->getQueues['jobs.dead']);
    }

    public function test_retry_falls_back_to_the_laravel_queue_for_delay_queue_deaths(): void
    {
        $channel = new FakeAmqpChannel();
        $channel->getQueues['jobs.dead'] = [
            $this->deadLetter('{"uuid":"a"}', ['x-first-death-queue' => 'laravel.delay.emails.30', 'laravel-queue' => 'emails']),
        ];

        $this->queue($channel, ['dead_letter' => ['queue' => 'jobs.dead', 'retry_queues' => 'emails']])->retryDeadLetters();

        $this->assertSame('emails', $channel->published[0]['routingKey']);
    }

    public function test_retry_refuses_the_dead_letter_queue_as_operator_target(): void
    {
        $this->expectException(ConfigurationException::class);

        $this->queue(new FakeAmqpChannel(), ['dead_letter' => ['queue' => 'jobs.dead']])->retryDeadLetters(10, 'jobs.dead');
    }

    public function test_dead_letter_arguments_can_come_from_a_policy(): void
    {
        $channel = new FakeAmqpChannel();

        $this->queue($channel, ['dead_letter' => ['queue' => 'jobs.dead', 'declare_arguments' => false]])->pushRaw('{"uuid":"a"}', 'emails');

        $this->assertSame([], $channel->queueDeclarations[1]['arguments']);
    }

    public function test_overriding_the_queue_type_through_arguments_is_still_validated(): void
    {
        $this->expectException(ConfigurationException::class);

        $this->queue(new FakeAmqpChannel(), ['queue_arguments' => ['x-queue-type' => 'stream']])->pushRaw('{"uuid":"a"}', 'emails');
    }

    public function test_delivery_time_uses_the_effective_queue_type(): void
    {
        $this->expectException(ConfigurationException::class);

        $this->queue(new FakeAmqpChannel(), [
            'queue_type' => 'quorum',
            'queue_arguments' => ['x-queue-type' => 'classic'],
            'delay' => ['strategy' => 'delivery-time'],
        ])->laterRaw(5, '{"uuid":"a"}', 'emails');
    }

    public function test_negative_attempt_headers_do_not_grant_unlimited_tries(): void
    {
        $queue = $this->queue(new FakeAmqpChannel());
        $job = new \Pushin\LaravelRabbit\Queue\Jobs\RabbitJob(new Container(), $queue, $this->deadLetter('{"uuid":"a"}', ['laravel-attempts' => -999]), 'rabbitmq', 'default');
        $next = new \Pushin\LaravelRabbit\Queue\Jobs\RabbitJob(new Container(), $queue, $this->deadLetter('{"uuid":"b"}', ['laravel-attempts' => 4]), 'rabbitmq', 'default');

        $this->assertSame(1, $job->attempts());
        $this->assertSame(5, $next->attempts());
    }

    public function test_retry_keeps_messages_the_broker_nacks(): void
    {
        $channel = new FakeAmqpChannel();
        $channel->rejected = ['default'];
        $message = $this->deadLetter('{"uuid":"a"}', ['x-first-death-queue' => 'default']);
        $channel->getQueues['jobs.dead'] = [$message];

        $result = $this->queue($channel, ['dead_letter' => ['queue' => 'jobs.dead']])->retryDeadLetters();

        $this->assertSame(['moved' => 0, 'skipped' => 1, 'reasons' => ['rejected by broker' => 1]], $result);
        $this->assertFalse($message->acked);
        $this->assertTrue($message->nacked && $message->requeued);
    }

    public function test_skipped_messages_do_not_use_up_the_limit(): void
    {
        $channel = new FakeAmqpChannel();
        $bad = array_map(fn (int $i): FakeDeliveredMessage => $this->deadLetter('{"uuid":"bad' . $i . '"}', ['x-first-death-queue' => 'elsewhere']), range(1, 5));
        $good = $this->deadLetter('{"uuid":"good"}', ['x-first-death-queue' => 'default']);
        $channel->getQueues['jobs.dead'] = [...$bad, $good];

        $result = $this->queue($channel, ['dead_letter' => ['queue' => 'jobs.dead']])->retryDeadLetters(1);

        $this->assertSame(['moved' => 1, 'skipped' => 5, 'reasons' => ['target not allowed' => 5]], $result);
        $this->assertTrue($good->acked);
    }

    public function test_pushes_fail_loudly_when_the_broker_nacks(): void
    {
        $channel = new FakeAmqpChannel();
        $channel->rejected = ['emails'];
        $nacks = 0;
        $queue = $this->queue($channel, confirms: true);
        $queue->getRabbitConnection()->onNack(function () use (&$nacks): void {
            $nacks++;
        });

        try {
            $queue->pushRaw('{"uuid":"a"}', 'emails');
            $this->fail('Expected a rejected publish.');
        } catch (\Pushin\LaravelRabbit\Exceptions\PublishRejectedException $exception) {
            $this->assertStringContainsString('basic.nack', $exception->getMessage());
        }

        $this->assertSame(1, $nacks);
        $queue->pushRaw('{"uuid":"b"}', 'reports');
        $this->assertCount(2, $channel->published);
    }

    public function test_delivery_time_refuses_brokers_older_than_4_4(): void
    {
        $channel = new FakeAmqpChannel();
        $connection = new FakeAmqpConnection($channel);
        $connection->native = new class {
            public function getServerProperties(): array
            {
                return ['version' => ['S', '4.3.1']];
            }
        };
        $manager = new RabbitManager(['connection' => 'default', 'connections' => ['default' => ['host' => 'localhost', 'qos' => ['enabled' => false], 'publisher_confirms' => ['enabled' => false]]]], new FakeAmqpFactory($connection));
        $queue = new RabbitQueue($manager, ['rabbit_connection' => 'default', 'queue' => 'default', 'queue_type' => 'quorum', 'delay' => ['strategy' => 'delivery-time']]);
        $queue->setContainer(new Container());

        try {
            $queue->laterRaw(5, '{"uuid":"a"}', 'emails');
            $this->fail('Expected a configuration exception.');
        } catch (ConfigurationException $exception) {
            $this->assertStringContainsString('4.3.1', $exception->getMessage());
        }

        $this->assertSame([], $channel->published);
    }

    public function test_retry_scan_is_capped_so_skipped_messages_do_not_pile_up_in_memory(): void
    {
        $channel = new FakeAmqpChannel();
        $channel->getQueues['jobs.dead'] = array_map(fn (int $i): FakeDeliveredMessage => $this->deadLetter('{"uuid":"x' . $i . '"}', ['x-first-death-queue' => 'elsewhere']), range(1, 10));

        $result = $this->queue($channel, ['dead_letter' => ['queue' => 'jobs.dead']])->retryDeadLetters(100, null, 3);

        $this->assertSame(['moved' => 0, 'skipped' => 3, 'reasons' => ['target not allowed' => 3]], $result);
        $this->assertCount(7, $channel->getQueues['jobs.dead']);
    }

    public function test_a_parked_message_that_cannot_be_republished_is_requeued_in_place(): void
    {
        $channel = new FakeAmqpChannel();
        $channel->rejected = ['jobs.dead'];
        $message = $this->deadLetter('{"uuid":"a"}', ['x-first-death-queue' => 'elsewhere']);
        $channel->getQueues['jobs.dead'] = [$message];

        $result = $this->queue($channel, ['dead_letter' => ['queue' => 'jobs.dead']])->retryDeadLetters();

        $this->assertSame(['moved' => 0, 'skipped' => 1, 'reasons' => ['target not allowed' => 1]], $result);
        $this->assertFalse($message->acked);
        $this->assertTrue($message->nacked && $message->requeued);
    }

    public function test_an_unexpected_error_while_parking_requeues_the_message(): void
    {
        $channel = new class extends FakeAmqpChannel {
            public function basicPublish(AMQPMessage $message, string $exchange = '', string $routingKey = '', bool $mandatory = false, bool $immediate = false, ?int $ticket = null): void
            {
                throw new \RuntimeException('connection lost');
            }
        };
        $message = $this->deadLetter('{"uuid":"a"}', ['x-first-death-queue' => 'elsewhere']);
        $channel->getQueues['jobs.dead'] = [$message];

        try {
            $this->queue($channel, ['dead_letter' => ['queue' => 'jobs.dead']])->retryDeadLetters();
            $this->fail('Expected the publish failure to bubble up.');
        } catch (\RuntimeException) {
        }

        $this->assertFalse($message->acked);
        $this->assertTrue($message->nacked && $message->requeued);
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
    private function queue(FakeAmqpChannel $channel, array $config = [], bool $confirms = false): RabbitQueue
    {
        $manager = new RabbitManager([
            'connection' => 'default',
            'connections' => [
                'default' => [
                    'host' => 'localhost',
                    'qos' => ['enabled' => false],
                    'publisher_confirms' => ['enabled' => $confirms, 'wait' => true, 'timeout' => 5.0],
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
