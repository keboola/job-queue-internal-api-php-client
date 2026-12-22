<?php

declare(strict_types=1);

namespace Keboola\JobQueueInternalClient\JobAuthority;

use DateTimeImmutable;
use SensitiveParameter;

/**
 * Storage token minted for a job authority. The token is a secret and is not part of any dump of this object.
 * `privileged` is true for the privileged token of a protected default branch job.
 */
final class JobAuthorityToken
{
    public function __construct(
        #[SensitiveParameter] private readonly string $token,
        public readonly string $tokenId,
        public readonly DateTimeImmutable $expires,
        public readonly bool $privileged,
    ) {
    }

    public function getToken(): string
    {
        return $this->token;
    }

    /**
     * @return array<string, mixed>
     */
    public function __debugInfo(): array
    {
        return ['tokenId' => $this->tokenId, 'expires' => $this->expires, 'privileged' => $this->privileged];
    }
}
