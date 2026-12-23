<?php

declare(strict_types=1);

namespace Keboola\JobQueueInternalClient\JobAuthority;

use RuntimeException;
use Throwable;

/**
 * Connection could not be reached, answered with a 5xx, or the client is misconfigured; every retry of the call
 * failed. A job creation that hits it fails with a retryable error instead of losing its authority.
 */
class JobAuthorityUnavailableException extends RuntimeException
{
    public function __construct(string $message, ?Throwable $previous = null)
    {
        parent::__construct($message, 0, $previous);
    }
}
