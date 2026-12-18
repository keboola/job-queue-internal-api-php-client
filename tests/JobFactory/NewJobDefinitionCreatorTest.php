<?php

declare(strict_types=1);

namespace Keboola\JobQueueInternalClient\Tests\JobFactory;

use Keboola\JobQueueInternalClient\JobFactory\NewJobDefinition;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Config\Definition\Exception\InvalidConfigurationException;

class NewJobDefinitionCreatorTest extends TestCase
{
    private static function jobWithCreator(array $creator): array
    {
        return [
            '#tokenString' => 'token',
            'configId' => '123',
            'componentId' => 'keboola.test',
            'result' => [],
            'creator' => $creator,
        ];
    }

    public function testCreatorWithPerson(): void
    {
        $creator = [
            'kind' => 'pat',
            'id' => 'pat-1',
            'patName' => 'ci-deploy',
            'person' => ['id' => 124, 'name' => 'John Doe', 'email' => 'john.doe@keboola.com'],
        ];

        $processed = (new NewJobDefinition())->processData(self::jobWithCreator($creator));

        self::assertSame($creator, $processed['creator']);
    }

    public function testStorageTokenCreatorWithoutPerson(): void
    {
        $processed = (new NewJobDefinition())->processData(
            self::jobWithCreator(['kind' => 'token', 'id' => '4321', 'patName' => null, 'person' => null]),
        );

        self::assertSame(['kind' => 'token', 'id' => '4321', 'patName' => null], $processed['creator']);
    }

    public function testPersonStillRequiresItsFields(): void
    {
        $this->expectException(InvalidConfigurationException::class);

        (new NewJobDefinition())->processData(
            self::jobWithCreator(['kind' => 'session', 'id' => 'sess-1', 'person' => ['id' => 124]]),
        );
    }
}
