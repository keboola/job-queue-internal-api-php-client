<?php

declare(strict_types=1);

namespace Keboola\JobQueueInternalClient\JobAuthority;

use DateTimeImmutable;
use SensitiveParameter;

/**
 * Answer of the job authority start: the token of a minted job, or the reason the start was refused. The token is a
 * secret and is not part of any string representation of this object.
 */
final class JobAuthorityStartResult
{
    private function __construct(
        public readonly bool $allowed,
        #[SensitiveParameter] private readonly ?string $token,
        public readonly ?int $tokenId,
        public readonly ?DateTimeImmutable $expires,
        public readonly ?string $reason,
        public readonly ?string $revokeReason,
    ) {
    }

    public static function allowed(
        #[SensitiveParameter] string $token,
        int $tokenId,
        DateTimeImmutable $expires,
    ): self {
        return new self(true, $token, $tokenId, $expires, null, null);
    }

    public static function refused(string $reason, ?string $revokeReason): self
    {
        return new self(false, null, null, null, $reason, $revokeReason);
    }

    public function getToken(): string
    {
        if ($this->token === null) {
            throw new JobAuthorityRefusedException('The job authority start was refused, there is no token.', 403);
        }

        return $this->token;
    }
}
