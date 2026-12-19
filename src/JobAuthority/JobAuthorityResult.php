<?php

declare(strict_types=1);

namespace Keboola\JobQueueInternalClient\JobAuthority;

/**
 * Answer of the job authority write. A job without an authority (a plain Storage token) keeps its stored token.
 */
final class JobAuthorityResult
{
    public const TOKEN_SOURCE_STORED = 'stored';
    public const TOKEN_SOURCE_MINTED = 'minted';

    private function __construct(
        public readonly bool $hasAuthority,
        public readonly ?int $id,
        public readonly ?string $tokenSource,
    ) {
    }

    public static function none(): self
    {
        return new self(false, null, null);
    }

    public static function written(int $id, string $tokenSource): self
    {
        return new self(true, $id, $tokenSource);
    }

    public function isMinted(): bool
    {
        return $this->tokenSource === self::TOKEN_SOURCE_MINTED;
    }
}
