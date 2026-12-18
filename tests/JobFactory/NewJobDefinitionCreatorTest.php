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

    public function testPersonCreator(): void
    {
        $creator = ['type' => 'pat', 'id' => 'pat-1', 'name' => 'john.doe@keboola.com', 'adminId' => 124];

        $processed = (new NewJobDefinition())->processData(self::jobWithCreator($creator));

        self::assertSame($creator, $processed['creator']);
    }

    public function testTokenCreatorWithoutAdminKeepsAllFourKeys(): void
    {
        $withNull = (new NewJobDefinition())->processData(
            self::jobWithCreator(['type' => 'token', 'id' => '4321', 'name' => 'My token', 'adminId' => null]),
        );
        $withoutKey = (new NewJobDefinition())->processData(
            self::jobWithCreator(['type' => 'token', 'id' => '4321', 'name' => 'My token']),
        );

        $expected = ['type' => 'token', 'id' => '4321', 'name' => 'My token', 'adminId' => null];
        self::assertSame($expected, $withNull['creator']);
        self::assertSame($expected, $withoutKey['creator']);
    }

    public function testUnknownTypeIsRejected(): void
    {
        $this->expectException(InvalidConfigurationException::class);

        (new NewJobDefinition())->processData(
            self::jobWithCreator(['type' => 'kind', 'id' => 'x', 'name' => 'x', 'adminId' => null]),
        );
    }
}
