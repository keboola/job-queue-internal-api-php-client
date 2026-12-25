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

    /**
     * A value which holds such a credential counts as one: a list, or a token with something appended. The value is
     * split at dots and commas, and any three neighbouring parts may be the token of a pod.
     */
    public static function is(#[SensitiveParameter] string $token): bool
    {
        $parts = array_map('trim', preg_split('/[.,]/', $token) ?: []);
        foreach ($parts as $index => $part) {
            if (str_starts_with($part, self::ASSERTION_PREFIX)) {
                return true;
            }
            // a payload has a header before it and a signature after it
            if ($index > 0 && $index < count($parts) - 1 && self::isServiceAccountPayload($part)) {
                return true;
            }
        }

        return false;
    }

    /**
     * The signature is not checked: the claim only decides to refuse.
     */
    private static function isServiceAccountPayload(#[SensitiveParameter] string $part): bool
    {
        $claims = json_decode((string) base64_decode(strtr($part, '-_', '+/'), true), true);
        $subject = is_array($claims) ? ($claims['sub'] ?? null) : null;

        return is_string($subject) && str_starts_with($subject, self::SERVICE_ACCOUNT_SUBJECT_PREFIX);
    }
}
