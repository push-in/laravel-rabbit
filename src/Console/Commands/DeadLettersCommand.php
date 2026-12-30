<?php

namespace Pushin\LaravelRabbit\Console\Commands;

use Illuminate\Console\Command;
use Illuminate\Queue\QueueManager;
use Pushin\LaravelRabbit\Queue\RabbitQueue;
use Throwable;

class DeadLettersCommand extends Command
{
    protected $signature = 'rabbitmq:dead-letters
        {--queue-connection=rabbitmq : Laravel queue connection name}
        {--retry : Move dead-lettered messages back to the queue they came from}
        {--limit=100 : Maximum number of messages to move with --retry}
        {--scan=1000 : Maximum number of messages to look at in one --retry run}
        {--queue= : Move messages to this queue instead of their original queue}';

    protected $description = 'Show or retry messages in the Laravel queue dead letter queue.';

    public function handle(QueueManager $queues): int
    {
        try {
            $queue = $queues->connection((string) $this->option('queue-connection'));

            if (! $queue instanceof RabbitQueue) {
                $this->error('The selected queue connection is not a rabbitmq connection.');

                return self::FAILURE;
            }

            $deadLetterQueue = $queue->deadLetterQueue();

            if ($deadLetterQueue === null) {
                $this->error('No dead letter queue is configured. Set RABBITMQ_QUEUE_DEAD_LETTER.');

                return self::FAILURE;
            }

            if (! $this->option('retry')) {
                $this->info(sprintf('Dead letter queue [%s] has %d message(s).', $deadLetterQueue, $queue->deadLetterSize()));

                return self::SUCCESS;
            }

            $limit = (int) $this->option('limit');

            if ($limit < 1) {
                $this->error('The --limit option must be at least 1.');

                return self::FAILURE;
            }

            $scan = (int) $this->option('scan');

            if ($scan < 1) {
                $this->error('The --scan option must be at least 1.');

                return self::FAILURE;
            }

            $target = $this->option('queue');
            $result = $queue->retryDeadLetters($limit, is_string($target) && $target !== '' ? $target : null, $scan);

            $this->info(sprintf('Moved %d message(s) out of dead letter queue [%s].', $result['moved'], $deadLetterQueue));

            if ($result['skipped'] > 0) {
                $this->warn(sprintf('Left %d message(s) in the dead letter queue:', $result['skipped']));

                foreach ($result['reasons'] as $reason => $count) {
                    $this->line(sprintf('  %s: %d', $reason, $count));
                }
            }

            return self::SUCCESS;
        } catch (Throwable $exception) {
            $this->error('Unable to process the RabbitMQ dead letter queue.');

            if ($exception instanceof \Pushin\LaravelRabbit\Exceptions\ConfigurationException || $this->output->isVerbose()) {
                $this->line($exception->getMessage());
            } else {
                $this->line('Run again with -v for the broker error.');
            }

            return self::FAILURE;
        }
    }
}
