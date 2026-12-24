<?php

declare(strict_types=1);

namespace Keboola\JobQueueInternalClient\JobFactory;

use Keboola\StorageApiBranch\Factory\StorageClientPlainFactory;

/**
 * Storage access of a job whose token source is `minted`, which stores no token of its own.
 */
interface JobStorageClientFactoryProvider
{
    /**
     * A factory whose base client options carry the credential of the job; only the branch is added per client. It is
     * asked before every use, so it can hand out a credential which lives minutes.
     */
    public function getStorageClientFactory(PlainJobInterface $job): StorageClientPlainFactory;
}
