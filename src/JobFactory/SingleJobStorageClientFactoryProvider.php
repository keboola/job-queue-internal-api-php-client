<?php

declare(strict_types=1);

namespace Keboola\JobQueueInternalClient\JobFactory;

use Keboola\StorageApiBranch\Factory\StorageClientPlainFactory;

/**
 * The factory a new job was created with.
 *
 * @internal
 */
final readonly class SingleJobStorageClientFactoryProvider implements JobStorageClientFactoryProvider
{
    public function __construct(private StorageClientPlainFactory $storageClientFactory)
    {
    }

    public function getStorageClientFactory(PlainJobInterface $job): StorageClientPlainFactory
    {
        return $this->storageClientFactory;
    }
}
