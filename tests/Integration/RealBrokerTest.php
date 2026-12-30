<?php

namespace Pushin\LaravelRabbit\Tests\Integration;

use Illuminate\Support\Facades\Queue;
use Pushin\LaravelRabbit\Queue\RabbitQueue;
use Pushin\LaravelRabbit\Tests\TestCase;

/**
 * Runs against a real RabbitMQ broker. Skipped unless LARAVEL_RABBIT_IT_PORT is set; CI starts
 * RabbitMQ 4 with deprecated transient non-exclusive queues and global QoS denied.
 */
class RealBrokerTest extends TestCase
{
    protected function setUp(): void
    {
        if ((string) getenv('LARAVEL_RABBIT_IT_PORT') === '') {
            $this->markTestSkipped('Set LARAVEL_RABBIT_IT_PORT (and optionally LARAVEL_RABBIT_IT_HOST) to run against a real RabbitMQ broker.');
        }

        parent::setUp();
    }

    private function host(): string
    {
        return (string) (getenv('LARAVEL_RABBIT_IT_HOST') ?: '127.0.0.1');
    }

    private function port(): int
    {
        return (int) getenv('LARAVEL_RABBIT_IT_PORT');
    }

    protected function defineEnvironment($app): void
    {
        $app['config']->set('app.key', 'base64:' . base64_encode(random_bytes(32)));
        $app['config']->set('laravel-rabbit.connections.default.host', $this->host());
        $app['config']->set('laravel-rabbit.connections.default.port', $this->port());
    }

    private function q(array $over = []): RabbitQueue
    {
        $cfg = array_replace_recursive(config('queue.connections.rabbitmq'), $over);
        $name = 'rmq' . md5(json_encode($over) . microtime());
        config(["queue.connections.$name" => $cfg]);
        $q = Queue::connection($name);
        $this->assertInstanceOf(RabbitQueue::class, $q);
        return $q;
    }

    public function test_doctor_and_consume_test_pass_on_rabbitmq_4_with_transient_queues_denied(): void
    {
        $this->artisan('rabbitmq:doctor')->expectsOutput('[ok] Publish/consume round-trip passed.')->assertSuccessful();
        $this->artisan('rabbitmq:consume-test')->assertSuccessful();
        $this->artisan('rabbitmq:consume-test', ['--queue' => 'it.health', '--durable' => true, '--keep-queue' => true])->assertSuccessful();
    }

    public function test_quorum_queue_with_dead_letter_and_retry_keeps_signatures_valid(): void
    {
        $suffix = bin2hex(random_bytes(3));
        $q = $this->q([
            'queue' => "it.jobs.$suffix", 'queue_type' => 'quorum',
            'dead_letter' => ['queue' => "it.dead.$suffix", 'queue_type' => 'quorum'],
            'security' => ['sign_payloads' => true, 'verify_payload_signatures' => true, 'signing_key' => 'it-signing-key'],
        ]);

        $q->pushRaw(json_encode(['uuid' => 'u1', 'job' => 'X', 'data' => []]));
        $job = $q->pop();
        $this->assertNotNull($job);
        $job->getRabbitMessage()->nack(false);   // broker dead-letters it
        usleep(500000);

        $this->assertSame(1, $q->deadLetterSize());
        $this->assertSame(1, $q->retryDeadLetters()['moved']);
        usleep(300000);
        $this->assertSame(0, $q->deadLetterSize());

        $again = $q->pop();
        $this->assertNotNull($again, 'retried message must pass signature verification again');
        $this->assertSame('u1', $again->getJobId());
        $again->delete();

        // a tampered message (bad signature) goes to the DLQ and retry leaves it there
        $q->getRabbitConnection()->publish('{"uuid":"evil"}', "it.jobs.$suffix", '', ['headers' => ['laravel-signature' => 'x', 'laravel-queue' => "it.jobs.$suffix"]]);
        usleep(300000);
        $this->assertNull($q->pop());
        usleep(500000);
        $this->assertSame(1, $q->deadLetterSize());
        $this->assertSame(['moved' => 0, 'skipped' => 1, 'reasons' => ['invalid signature' => 1]], $q->retryDeadLetters());
        usleep(300000);
        $this->assertSame(1, $q->deadLetterSize());
    }

    public function test_retry_never_loses_or_misroutes_messages(): void
    {
        $suffix = bin2hex(random_bytes(3));
        $dead = "it.dead2.$suffix";
        $q = $this->q(['queue' => "it.main.$suffix", 'declare' => false, 'dead_letter' => ['queue' => $dead, 'declare_arguments' => false]]);
        $conn = $q->getRabbitConnection();
        $conn->declareQueue($dead, ['durable' => true]);

        // origin queue does not exist (declare=false): broker returns it, nothing is acked
        $conn->publish('{"uuid":"gone"}', $dead, '', ['headers' => ['x-first-death-queue' => "it.main.$suffix"]]);
        // forged origin pointing at a queue we do not own, then a reserved name
        $conn->publish('{"uuid":"forged"}', $dead, '', ['headers' => ['x-first-death-queue' => "victim.$suffix"]]);
        $conn->publish('{"uuid":"reserved"}', $dead, '', ['headers' => ['x-first-death-queue' => 'amq.evil']]);
        usleep(300000);

        $result = $q->retryDeadLetters();
        $this->assertSame(['moved' => 0, 'skipped' => 3, 'reasons' => ['unroutable target' => 1, 'target not allowed' => 2]], $result);
        usleep(500000);
        $this->assertSame(3, $q->deadLetterSize());

        // once the queue exists the same messages drain normally, still skipping the forged ones
        $conn->declareQueue("it.main.$suffix", ['durable' => true]);
        $result = $q->retryDeadLetters();
        $this->assertSame(1, $result['moved']);
        usleep(500000);
        $this->assertSame(2, $q->deadLetterSize());
        $this->assertSame(1, $q->size());
    }

    public function test_ttl_delay_on_quorum_main_queue(): void
    {
        $suffix = bin2hex(random_bytes(3));
        $q = $this->q(['queue' => "it.delay.$suffix", 'queue_type' => 'quorum', 'delay' => ['queue_type' => 'quorum']]);
        $q->laterRaw(1, json_encode(['uuid' => 'd1', 'job' => 'X', 'data' => []]));
        $this->assertNull($q->pop());
        usleep(2500000);
        $job = $q->pop();
        $this->assertNotNull($job);
        $job->delete();
    }

    public function test_quorum_declare_matches_existing_queue_on_redeclare(): void
    {
        $suffix = bin2hex(random_bytes(3));
        $over = ['queue' => "it.re.$suffix", 'queue_type' => 'quorum'];
        $this->q($over)->pushRaw('{"uuid":"a"}');
        $this->assertSame(1, $this->q($over)->size());
    }

    public function test_delivery_time_delay_on_rabbitmq_4_4_quorum_queues(): void
    {
        $suffix = bin2hex(random_bytes(3));
        $q = $this->q(['queue' => "it.dt.$suffix", 'queue_type' => 'quorum', 'delay' => ['strategy' => 'delivery-time']]);
        $q->laterRaw(2, json_encode(['uuid' => 'dt1', 'job' => 'X', 'data' => []]));
        usleep(800000);
        $this->assertNull($q->pop(), 'message must stay hidden until its delivery time');
        usleep(2000000);
        $job = $q->pop();
        $this->assertNotNull($job);
        $this->assertSame('dt1', $job->getJobId());
        $job->delete();
    }

    public function test_broker_nacks_are_never_treated_as_success(): void
    {
        $suffix = bin2hex(random_bytes(3));
        $main = "it.full.$suffix";
        $dead = "it.full.dead.$suffix";
        $q = $this->q(['queue' => $main, 'queue_arguments' => ['x-max-length' => 1, 'x-overflow' => 'reject-publish'], 'dead_letter' => ['queue' => $dead]]);

        $q->pushRaw('{"uuid":"first"}');

        // dispatch() into a full reject-publish queue must fail loudly instead of losing the job
        try {
            $q->pushRaw('{"uuid":"second"}');
            $this->fail('Expected the broker to reject the publish.');
        } catch (\Pushin\LaravelRabbit\Exceptions\PublishRejectedException $exception) {
            $this->assertStringContainsString('basic.nack', $exception->getMessage());
        }

        // a dead-lettered message retried into the full queue stays in the dead letter queue
        $q->getRabbitConnection()->publish('{"uuid":"payment"}', $dead, '', ['headers' => ['x-first-death-queue' => $main]]);
        usleep(300000);
        $this->assertSame(['moved' => 0, 'skipped' => 1, 'reasons' => ['rejected by broker' => 1]], $q->retryDeadLetters());
        usleep(500000);
        $this->assertSame(1, $q->deadLetterSize());
        $this->assertSame(1, $q->size());
    }

    public function test_setup_and_the_queue_driver_agree_on_dead_letter_arguments(): void
    {
        $suffix = bin2hex(random_bytes(3));
        config([
            'laravel-rabbit.connections.default.queue.name' => "it.setup.$suffix",
            'queue.connections.rabbitmq.queue' => "it.setup.$suffix",
            'queue.connections.rabbitmq.dead_letter.queue' => "it.setup.dead.$suffix",
            'queue.connections.rabbitmq.queue_type' => 'quorum',
        ]);
        $this->app->register(\Pushin\LaravelRabbit\LaravelRabbitServiceProvider::class, true);
        $this->app->forgetInstance(\Pushin\LaravelRabbit\RabbitManager::class);

        $this->artisan('rabbitmq:setup', ['--queue' => "it.setup.$suffix"])->assertSuccessful();
        Queue::connection('rabbitmq')->pushRaw('{"uuid":"a"}');
        $this->assertSame(1, Queue::connection('rabbitmq')->size());
    }

    public function test_a_late_nack_from_an_unconfirmed_publish_never_fails_the_next_one(): void
    {
        $suffix = bin2hex(random_bytes(3));
        $q = $this->q(['queue' => "it.ok.$suffix"]);
        $conn = $q->getRabbitConnection();
        $conn->declareQueue("it.zero.$suffix", ['durable' => true, 'arguments' => ['x-max-length' => 0, 'x-overflow' => 'reject-publish']]);
        $q->pushRaw('{"uuid":"warm"}');      // channel already in confirm mode

        $conn->publish('{"uuid":"lost"}', "it.zero.$suffix", '', [], ['prepare_channel' => false, 'wait' => false]);
        $q->pushRaw('{"uuid":"real"}');      // must not throw because of the earlier nack
        usleep(300000);

        $this->assertSame(2, $q->size());
    }

    public function test_a_throwing_listener_does_not_duplicate_retried_messages(): void
    {
        $suffix = bin2hex(random_bytes(3));
        $dead = "it.ldead.$suffix";
        $q = $this->q(['queue' => "it.lmain.$suffix", 'dead_letter' => ['queue' => $dead]]);
        $q->pushRaw('{"uuid":"warm"}');
        $q->pop()?->delete();
        $q->getRabbitConnection()->onAck(static function (): void {
            throw new \RuntimeException('listener bug');
        });
        $q->getRabbitConnection()->publish('{"uuid":"payment"}', $dead, '', ['headers' => ['x-first-death-queue' => "it.lmain.$suffix"]], ['prepare_channel' => false]);
        usleep(300000);

        $this->assertSame(1, $q->retryDeadLetters()['moved']);
        usleep(500000);
        $this->assertSame(0, $q->deadLetterSize());
        $this->assertSame(1, $q->size());
    }

    public function test_a_front_of_unmovable_messages_never_hides_the_good_ones(): void
    {
        $suffix = bin2hex(random_bytes(3));
        $dead = "it.front.dead.$suffix";
        $q = $this->q(['queue' => "it.front.$suffix", 'dead_letter' => ['queue' => $dead]]);
        $q->pushRaw('{"uuid":"warm"}');
        $q->pop()?->delete();
        $conn = $q->getRabbitConnection();

        for ($i = 0; $i < 25; $i++) {
            $conn->publish('{"uuid":"bad' . $i . '"}', $dead, '', ['headers' => ['laravel-queue' => 'not.allowed']], ['prepare_channel' => false]);
        }
        $conn->publish('{"uuid":"good"}', $dead, '', ['headers' => ['x-first-death-queue' => "it.front.$suffix"]], ['prepare_channel' => false]);
        usleep(300000);

        $moved = 0;
        for ($run = 0; $run < 2 && $moved === 0; $run++) {
            $moved += $q->retryDeadLetters(1, null, 20)['moved'];
        }

        $this->assertSame(1, $moved, 'the good message must come out within two runs');
        usleep(500000);
        $this->assertSame(25, $q->deadLetterSize());
        $this->assertSame(1, $q->size());
    }
}
