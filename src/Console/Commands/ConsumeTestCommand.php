<?php

namespace Pushin\LaravelRabbit\Console\Commands;

use Illuminate\Console\Command;
use Pushin\LaravelRabbit\RabbitManager;
use Pushin\LaravelRabbit\Support\RoundTripTester;
use Throwable;

class ConsumeTestCommand extends Command
{
    protected $signature = 'rabbitmq:consume-test
        {connection? : Laravel Rabbit connection name}
        {--queue= : Queue used for the round-trip test (default: a broker-named exclusive queue)}
        {--timeout=5 : Seconds to wait for the test message}
        {--no-declare : Do not declare the test queue before publishing}
        {--durable : Declare the test queue as durable}
        {--keep-queue : Keep the test queue (declared durable; needs --queue)}';

    protected $description = 'Publish and consume a test message through RabbitMQ.';

    public function handle(RabbitManager $manager, RoundTripTester $tester): int
    {
        $connectionName = $this->argument('connection') ?: $manager->defaultConnectionName();
        $queue = (string) $this->option('queue');

        if ($this->option('keep-queue') && $queue === '') {
            $this->error('--keep-queue needs --queue=<name>, otherwise the broker-named queue would be left behind.');

            return self::FAILURE;
        }

        try {
            $result = $tester->run($manager->connection($connectionName), $queue, [
                'timeout' => (float) $this->option('timeout'),
                'declare' => ! (bool) $this->option('no-declare'),
                // RabbitMQ 4 refuses transient non-exclusive queues, so a kept queue is durable
                'durable' => (bool) $this->option('durable') || (bool) $this->option('keep-queue'),
                'exclusive' => ! (bool) $this->option('durable') && ! (bool) $this->option('keep-queue'),
                'auto_delete' => ! (bool) $this->option('keep-queue'),
            ]);

            if (! $result->successful) {
                $this->error($result->message);

                return self::FAILURE;
            }

            $this->info(sprintf('RabbitMQ consume test passed on queue [%s].', $queue !== '' ? $queue : 'broker-named exclusive queue'));
            $this->line($result->message);

            return self::SUCCESS;
        } catch (Throwable $exception) {
            $this->error(sprintf('RabbitMQ consume test failed for connection [%s].', $connectionName));
            $this->line($exception->getMessage());

            return self::FAILURE;
        }
    }
}
