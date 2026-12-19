<?php

declare(strict_types=1);

namespace Keboola\JobQueueInternalClient\JobAuthority;

use Keboola\JobQueueInternalClient\Exception\ClientException;
use Throwable;

/**
 * Connection answered a job authority call with a final 4xx: the call is not retried. The code is the HTTP status.
 */
class JobAuthorityRefusedException extends ClientException
{
    public function __construct(
        string $message,
        int $httpStatus,
        public readonly ?string $errorCode = null,
        ?Throwable $previous = null,
    ) {
        parent::__construct($message, $httpStatus, $previous);
    }
}
