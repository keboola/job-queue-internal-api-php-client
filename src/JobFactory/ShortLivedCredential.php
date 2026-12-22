<?php

declare(strict_types=1);

namespace Keboola\JobQueueInternalClient\JobFactory;

use SensitiveParameter;

/**
 * A credential which proves a caller for minutes and must never be stored in a job: a Connection assertion or the
 * token of a Kubernetes ServiceAccount, which is what a pod holds.
 *
 * @internal
 */
final class ShortLivedCredential
{
    private const ASSERTION_PREFIX = 'kbc_txn_';
    private const SERVICE_ACCOUNT_SUBJECT_PREFIX = 'system:serviceaccount:';

    public static function is(#[SensitiveParameter] string $token): bool
    {
        if (str_starts_with($token, self::ASSERTION_PREFIX)) {
            return true;
        }

        $parts = explode('.', $token);
        if (count($parts) !== 3) {
            return false;
        }
        // the signature is not checked: the claim only decides to refuse
        $claims = json_decode((string) base64_decode(strtr($parts[1], '-_', '+/'), true), true);
        $subject = is_array($claims) ? ($claims['sub'] ?? null) : null;

        return is_string($subject) && str_starts_with($subject, self::SERVICE_ACCOUNT_SUBJECT_PREFIX);
    }
}
