<?php

declare(strict_types=1);

namespace Keboola\JobQueueInternalClient\Tests\JobFactory;

use Keboola\JobQueueInternalClient\JobFactory\FullJobDefinition;
use Keboola\JobQueueInternalClient\JobFactory\JobInterface;
use PHPUnit\Framework\TestCase;

class FullJobDefinitionCreatorTokenTest extends TestCase
{
    private static function jobData(): array
    {
        return [
            'id' => '123',
            'runId' => '123',
            'projectId' => '1',
            'tokenId' => '2',
            '#tokenString' => 'token',
            'componentId' => 'keboola.test',
            'status' => JobInterface::STATUS_CREATED,
            'desiredStatus' => JobInterface::DESIRED_STATUS_PROCESSING,
            'mode' => 'run',
            'isFinished' => false,
            'result' => [],
            'usageData' => [],
        ];
    }

    public function testCreatorTokenIdIsKeptAsString(): void
    {
        $processed = (new FullJobDefinition())->processData(self::jobData() + ['creatorTokenId' => 555]);

        self::assertSame('555', $processed['creatorTokenId']);
    }

    public function testCreatorTokenIdIsOptional(): void
    {
        $processed = (new FullJobDefinition())->processData(self::jobData());

        self::assertArrayNotHasKey('creatorTokenId', $processed);
    }
}
