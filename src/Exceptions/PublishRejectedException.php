<?php

namespace Pushin\LaravelRabbit\Exceptions;

class PublishRejectedException extends LaravelRabbitException
{
    public static function nacked(string $exchange, string $routingKey): self
    {
        return new self(sprintf('RabbitMQ rejected the message (basic.nack) for exchange [%s] and routing key [%s].', $exchange, $routingKey));
    }

    public static function returned(string $exchange, string $routingKey): self
    {
        return new self(sprintf('RabbitMQ could not route the mandatory message (basic.return) for exchange [%s] and routing key [%s].', $exchange, $routingKey));
    }
}
