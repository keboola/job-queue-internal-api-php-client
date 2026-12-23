<?php

declare(strict_types=1);

namespace Keboola\JobQueueInternalClient\JobFactory;

use Closure;
use Keboola\JobQueueInternalClient\Exception\ClientException;
use Keboola\StorageApi\ClientException as StorageClientException;
use Psr\Http\Client\ClientExceptionInterface;
use RuntimeException;
use SensitiveParameter;
use Throwable;

/**
 * For Storage calls made with the credential of a job: an HTTP error holds its request, and the request the
 * credential, so such an error is replaced by one with the same message and code and nothing chained. Only the base
 * class is kept: a job client error or its subclass becomes a `ClientException`, a Storage error or its subclass a
 * Storage `ClientException`, anything else, such as a transport error, a `RuntimeException`.
 *
 * @internal
 */
final class RequestFreeErrors
{
    /**
     * @template T
     * @param Closure(): T $call
     * @return T
     */
    public static function run(#[SensitiveParameter] Closure $call): mixed
    {
        try {
            return $call();
        } catch (Throwable $e) {
            for ($cause = $e; $cause !== null; $cause = $cause->getPrevious()) {
                if ($cause instanceof ClientExceptionInterface) {
                    throw self::withoutCause($e);
                }
            }

            throw $e;
        }
    }

    private static function withoutCause(#[SensitiveParameter] Throwable $e): Throwable
    {
        return match (true) {
            $e instanceof ClientException => new ClientException($e->getMessage(), (int) $e->getCode()),
            $e instanceof StorageClientException => new StorageClientException(
                $e->getMessage(),
                (int) $e->getCode(),
                null,
                is_string($e->getStringCode()) ? $e->getStringCode() : null,
                $e->getContextParams(),
            ),
            default => new RuntimeException($e->getMessage(), (int) $e->getCode()),
        };
    }
}
