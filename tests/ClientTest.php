<?php

declare(strict_types=1);

namespace Keboola\JobQueueInternalClient\Tests;

use DateTimeImmutable;
use GuzzleHttp\Handler\MockHandler;
use GuzzleHttp\HandlerStack;
use GuzzleHttp\Middleware;
use GuzzleHttp\Psr7\Request;
use GuzzleHttp\Psr7\Response;
use JsonSerializable;
use Keboola\JobQueueInternalClient\Client;
use Keboola\JobQueueInternalClient\Exception\ClientException;
use Keboola\JobQueueInternalClient\Exception\ResultVersionConflictException;
use Keboola\JobQueueInternalClient\Exception\StateTerminalException;
use Keboola\JobQueueInternalClient\ExistingJobFactory;
use Keboola\JobQueueInternalClient\JobFactory\Job;
use Keboola\JobQueueInternalClient\JobFactory\JobInterface;
use Keboola\JobQueueInternalClient\JobFactory\JobObjectEncryptor;
use Keboola\JobQueueInternalClient\JobListOptions;
use Keboola\JobQueueInternalClient\JobPatchData;
use Keboola\JobQueueInternalClient\Result\GenericJobResult;
use Keboola\JobQueueInternalClient\Result\JobMetrics;
use Keboola\JobQueueInternalClient\Result\JobResult;
use Keboola\ObjectEncryptor\EncryptorOptions;
use Keboola\ObjectEncryptor\ObjectEncryptor;
use Keboola\PermissionChecker\BranchType;
use Keboola\StorageApiBranch\Factory\ClientOptions;
use Keboola\StorageApiBranch\Factory\StorageClientPlainFactory;
use Monolog\Handler\TestHandler;
use Monolog\Logger;
use PHPUnit\Framework\MockObject\MockObject;
use Psr\Http\Message\RequestInterface;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;
use stdClass;

class ClientTest extends BaseTest
{
    /**
     * @param array{
     *     handler?: HandlerStack,
     *     logger?: LoggerInterface,
     *     backoffMaxTries?: int<0, max>,
     *     userAgent?: string,
     * } $options
     * @return Client<JobInterface>
     */
    private function createClient(
        ?string $internalAuthToken = null,
        ?string $storageApiToken = null,
        ?string $applicationToken = null,
        array $options = [],
        ?LoggerInterface $logger = null,
    ): Client {
        $storageClientFactory = new StorageClientPlainFactory(new ClientOptions(
            'http://example.com/',
        ));

        $objectEncryptor = new ObjectEncryptor(new EncryptorOptions(
            'stackId',
            'kmsKeyId',
            'kmsRegion',
            null,
            null,
        ));

        $jobFactory = new ExistingJobFactory(
            $storageClientFactory,
            new JobObjectEncryptor($objectEncryptor),
        );

        // Pass the mock handler as a Closure (first-class callable) so the base ApiClient nests it
        // as its base handler and its auth middleware runs *inside* the test's history middleware.
        $handler = $options['handler'] ?? null;

        return new Client(
            $jobFactory,
            'http://example.com/',
            internalQueueToken: $internalAuthToken,
            storageApiToken: $storageApiToken,
            applicationToken: $applicationToken,
            logger: $logger ?? $options['logger'] ?? null,
            backoffMaxTries: $options['backoffMaxTries'] ?? 10,
            userAgent: $options['userAgent'] ?? 'Internal PHP Client',
            requestHandler: $handler !== null ? $handler(...) : null,
        );
    }

    /**
     * @param array{
     *     handler?: HandlerStack,
     *     logger?: LoggerInterface,
     *     backoffMaxTries?: int<0, max>,
     *     userAgent?: string,
     * } $options
     * @return Client<JobInterface>
     */
    private function createClientWithInternalToken(
        array $options = [],
        ?LoggerInterface $logger = null,
    ): Client {
        return $this->createClient(
            internalAuthToken: 'testToken',
            options: $options,
            logger: $logger,
        );
    }

    public static function provideInvalidTokensConfiguration(): iterable
    {
        yield 'storage + internal token' => [
            'storageApiToken' => 'storageToken',
            'internalAuthToken' => 'internalToken',
            'applicationToken' => null,
            'expectedError' => 'More than one authentication token provided',
        ];

        yield 'storage + application token' => [
            'storageApiToken' => 'storageToken',
            'internalAuthToken' => null,
            'applicationToken' => 'applicationToken',
            'expectedError' => 'More than one authentication token provided',
        ];

        yield 'internal + application token' => [
            'storageApiToken' => null,
            'internalAuthToken' => 'internalToken',
            'applicationToken' => 'applicationToken',
            'expectedError' => 'More than one authentication token provided',
        ];

        yield 'empty storage token' => [
            'storageApiToken' => '',
            'internalAuthToken' => null,
            'applicationToken' => null,
            'expectedError' => 'Value "" is invalid: This value should not be blank.',
        ];

        yield 'empty internal token' => [
            'storageApiToken' => null,
            'internalAuthToken' => '',
            'applicationToken' => null,
            'expectedError' => 'Value "" is invalid: This value should not be blank.',
        ];

        yield 'empty application token' => [
            'storageApiToken' => null,
            'internalAuthToken' => null,
            'applicationToken' => '',
            'expectedError' => 'Value "" is invalid: This value should not be blank.',
        ];
    }

    /** @dataProvider provideInvalidTokensConfiguration */
    public function testCreateClientInvalidTokens(
        ?string $storageApiToken,
        ?string $internalAuthToken,
        ?string $applicationToken,
        string $expectedError,
    ): void {
        $this->expectException(ClientException::class);
        $this->expectExceptionMessage($expectedError);
        new Client(
            $this->createMock(ExistingJobFactory::class),
            'http://example.com/',
            internalQueueToken: $storageApiToken,
            storageApiToken: $internalAuthToken,
            applicationToken: $applicationToken,
        );
    }

    public function testCreateClientInvalidUrl(): void
    {
        $this->expectException(ClientException::class);
        $this->expectExceptionMessage(
            'Invalid parameters when creating client: Value "invalid url" is invalid: This value is not a valid URL.',
        );
        new Client(
            $this->createMock(ExistingJobFactory::class),
            'invalid url',
            internalQueueToken: 'testToken',
        );
    }

    public function testCreateClientMultipleErrors(): void
    {
        $this->expectException(ClientException::class);
        $this->expectExceptionMessage(
            'Invalid parameters when creating client: Value "invalid url" is invalid: This value is not a valid URL.'
            . "\n" . 'Value "" is invalid: This value should not be blank.' . "\n",
        );
        new Client(
            $this->createMock(ExistingJobFactory::class),
            'invalid url',
            internalQueueToken: '',
        );
    }

    public function provideRequestResponseTestData(): iterable
    {
        yield 'storage token auth' => [
            'storageApiToken' => 'testToken',
            'internalAuthToken' => null,
            'applicationToken' => null,
            'expectedAuthHeader' => 'X-StorageApi-Token',
        ];

        yield 'internal token auth' => [
            'storageApiToken' => null,
            'internalAuthToken' => 'testToken',
            'applicationToken' => null,
            'expectedAuthHeader' => 'X-JobQueue-InternalApi-Token',
        ];

        yield 'application token auth' => [
            'storageApiToken' => null,
            'internalAuthToken' => null,
            'applicationToken' => 'testToken',
            'expectedAuthHeader' => 'X-KBC-ManageApiToken',
        ];
    }

    /** @dataProvider provideRequestResponseTestData */
    public function testClientRequestResponse(
        ?string $storageApiToken,
        ?string $internalAuthToken,
        ?string $applicationToken,
        string $expectedAuthHeader,
    ): void {
        $mock = new MockHandler([
            new Response(
                200,
                ['Content-Type' => 'application/json'],
                '{
                    "id": "123",
                    "runId": "123",
                    "projectId": "456",
                    "projectName": "Test project",
                    "tokenId": "789",
                    "#tokenString": "KBC::ProjectSecure::aSdF",
                    "tokenDescription": "my token",
                    "status": "created",
                    "desiredStatus": "processing",
                    "mode": "run",
                    "componentId": "keboola.test",
                    "configId": "123456",
                    "configData": {
                        "parameters": {
                            "foo": "bar"
                        }
                    },
                    "result": {},
                    "usageData": {},
                    "isFinished": false,
                    "branchId": "1234",
                    "branchType": "dev",
                    "variableValuesId": "1357",
                    "variableValuesData": {
                        "values": [{
                            "name": "boo",
                            "value": "bar"
                        }]
                    }
                }',
            ),
        ]);
        // Add the history middleware to the handler stack.
        $requestHistory = [];
        $history = Middleware::history($requestHistory);
        $stack = HandlerStack::create($mock);
        $stack->push($history);

        $client = $this->createClient(
            internalAuthToken: $internalAuthToken,
            storageApiToken: $storageApiToken,
            applicationToken: $applicationToken,
            options: ['handler' => $stack],
        );
        $job = $client->getJob('123');

        self::assertSame('123', $job->getId());
        self::assertSame('123456', $job->getConfigId());
        self::assertSame('keboola.test', $job->getComponentId());
        self::assertSame('456', $job->getProjectId());
        self::assertSame('Test project', $job->getProjectName());
        self::assertSame('run', $job->getMode());
        self::assertSame('created', $job->getStatus());
        self::assertSame('1234', $job->getBranchId());
        self::assertSame('1357', $job->getVariableValuesId());
        self::assertSame(['values' => [['name' => 'boo', 'value' => 'bar']]], $job->getVariableValuesData());
        self::assertSame([], $job->getResult());
        self::assertSame([], $job->getUsageData());
        self::assertNull($job->getTag());
        self::assertEmpty($job->getConfigRowIds());
        self::assertFalse($job->isFinished());
        self::assertStringStartsWith('KBC::ProjectSecure::', $job->getTokenString());
        self::assertSame(['parameters' => ['foo' => 'bar']], $job->getConfigData());

        self::assertIsArray($requestHistory);
        self::assertCount(1, $requestHistory);
        self::assertIsArray($requestHistory[0]);
        /** @var Request $request */
        $request = $requestHistory[0]['request'];
        self::assertSame('http://example.com/jobs/123', $request->getUri()->__toString());
        self::assertSame('GET', $request->getMethod());
        self::assertSame('testToken', $request->getHeaderLine($expectedAuthHeader));
        self::assertSame('Internal PHP Client', $request->getHeaderLine('User-Agent'));
        self::assertSame('application/json', $request->getHeaderLine('Content-type'));
    }

    public function testNoTokenUsesServiceAccountTokenWithDefaultPath(): void
    {
        // Mirroring the other Keboola API clients: with no explicit token the client
        // authenticates as the connection ServiceAccount, reading the projected token from
        // the default path. That file is absent here, so the base authenticator fails and its
        // message reveals the default path - proving the ServiceAccount authenticator is wired
        // for the no-token case. backoffMaxTries:0 avoids retrying the credential failure.
        $mock = new MockHandler([
            new Response(200, ['Content-Type' => 'application/json'], '{}'),
        ]);
        $stack = HandlerStack::create($mock);
        $client = $this->createClient(options: ['handler' => $stack, 'backoffMaxTries' => 0]);

        $this->expectException(ClientException::class);
        $this->expectExceptionMessage(
            'Service account token file '
            . '"/var/run/secrets/connection.keboola.com/serviceaccount/token" is not readable',
        );
        $client->getJob('123');
    }

    public function testInvalidResponse(): void
    {
        $mock = new MockHandler([
            new Response(
                200,
                ['Content-Type' => 'application/json'],
                'invalid json',
            ),
        ]);
        // Add the history middleware to the handler stack.
        $requestHistory = [];
        $history = Middleware::history($requestHistory);
        $stack = HandlerStack::create($mock);
        $stack->push($history);
        $client = $this->createClientWithInternalToken(
            options: ['handler' => $stack],
        );
        $this->expectException(ClientException::class);
        $this->expectExceptionMessage('Response is not valid JSON: Syntax error');
        $client->getJob('123');
    }

    public function testClientErrorMessageUsesTransportFormat(): void
    {
        $mock = new MockHandler([
            new Response(
                404,
                ['Content-Type' => 'application/json'],
                (string) json_encode(['error' => 'Job "123" not found']),
            ),
        ]);
        $stack = HandlerStack::create($mock);
        $client = $this->createClientWithInternalToken(options: ['handler' => $stack, 'backoffMaxTries' => 0]);

        try {
            $client->getJob('123');
            self::fail('Expected ClientException was not thrown.');
        } catch (ClientException $e) {
            // The transport (Guzzle) message is preserved, not the decoded `error` field, so
            // callers relying on the historical format (e.g. "404 Not Found") keep working.
            self::assertStringContainsString('404 Not Found', $e->getMessage());
            self::assertSame(404, $e->getCode());
            self::assertSame(['error' => 'Job "123" not found'], $e->getResponseData());
        }
    }

    public function testClientErrorWithEmptyBodyThrowsParseErrorWithZeroCode(): void
    {
        // The internal API can return a 4xx with an empty body (e.g. a job gone during
        // termination). The historical client surfaced this as an "Unable to parse..." exception
        // with code 0; callers and the service-container console exit code (Symfony maps <=0 to 1)
        // depend on it, so it must not become a code-404 exception (which Symfony clamps to 255).
        $mock = new MockHandler([
            new Response(404, ['Content-Type' => 'application/json'], ''),
        ]);
        $stack = HandlerStack::create($mock);
        $client = $this->createClientWithInternalToken(options: ['handler' => $stack, 'backoffMaxTries' => 0]);

        try {
            $client->getJob('123');
            self::fail('Expected ClientException was not thrown.');
        } catch (ClientException $e) {
            self::assertStringContainsString('Unable to parse response body into JSON', $e->getMessage());
            self::assertSame(0, $e->getCode());
        }
    }

    public function testLogger(): void
    {
        $mock = new MockHandler([
            new Response(
                200,
                ['Content-Type' => 'application/json'],
                '{
                    "id": "123",
                    "runId": "123",
                    "projectId": "456",
                    "projectName": "Test project",
                    "tokenId": "789",
                    "#tokenString": "KBC::ProjectSecure::aSdF",
                    "tokenDescription": "my token",
                    "status": "created",
                    "desiredStatus": "processing",
                    "mode": "run",
                    "componentId": "keboola.test",
                    "configId": "123456",
                    "configData": {
                        "parameters": {
                            "foo": "bar"
                        }
                    },
                    "result": {},
                    "usageData": {},
                    "isFinished": false,
                    "branchId": null,
                    "branchType": "default"
                }',
            ),
        ]);
        // Add the history middleware to the handler stack.
        $requestHistory = [];
        $history = Middleware::history($requestHistory);
        $stack = HandlerStack::create($mock);
        $stack->push($history);

        $logsHandler = new TestHandler();
        $logger = new Logger('test', [$logsHandler]);

        $client = $this->createClientWithInternalToken(
            options: [
                'handler' => $stack,
                'logger' => $logger,
                'userAgent' => 'test agent',
            ],
        );
        $client->getJob('123');
        self::assertIsArray($requestHistory[0]);
        /** @var Request $request */
        $request = $requestHistory[0]['request'];
        self::assertEquals('test agent', $request->getHeader('User-Agent')[0]);
        self::assertTrue($logsHandler->hasDebugThatContains('GET http://example.com/jobs/123 : 200'));
    }

    public function testRetrySuccess(): void
    {
        $mock = new MockHandler([
            new Response(
                500,
                ['Content-Type' => 'application/json'],
                '{"message" => "Out of order"}',
            ),
            new Response(
                500,
                ['Content-Type' => 'application/json'],
                'Out of order',
            ),
            new Response(
                200,
                ['Content-Type' => 'application/json'],
                '{
                    "id": "123",
                    "runId": "123",
                    "projectId": "456",
                    "projectName": "Test project",
                    "tokenId": "789",
                    "#tokenString": "KBC::ProjectSecure::aSdF",
                    "tokenDescription": "my token",
                    "status": "created",
                    "desiredStatus": "processing",
                    "mode": "run",
                    "componentId": "keboola.test",
                    "configId": "123456",
                    "configData": {
                        "parameters": {
                            "foo": "bar"
                        }
                    },
                    "result": {},
                    "usageData": {},
                    "isFinished": false,
                    "branchId": null,
                    "branchType": "default"
                }',
            ),
        ]);
        // Add the history middleware to the handler stack.
        $requestHistory = [];
        $history = Middleware::history($requestHistory);
        $stack = HandlerStack::create($mock);
        $stack->push($history);

        $logsHandler = new TestHandler();
        $logger = new Logger('test', [$logsHandler]);

        $client = $this->createClientWithInternalToken(
            options: ['handler' => $stack],
            logger: $logger,
        );
        $job = $client->getJob('123');
        self::assertEquals('123', $job->getId());
        self::assertIsArray($requestHistory);
        self::assertCount(3, $requestHistory);
        self::assertIsArray($requestHistory[0]);
        self::assertIsArray($requestHistory[1]);
        self::assertIsArray($requestHistory[2]);
        /** @var Request $request */
        $request = $requestHistory[0]['request'];
        self::assertEquals('http://example.com/jobs/123', $request->getUri()->__toString());
        /** @var Request $request */
        $request = $requestHistory[1]['request'];
        self::assertEquals('http://example.com/jobs/123', $request->getUri()->__toString());
        /** @var Request $request */
        $request = $requestHistory[2]['request'];
        self::assertEquals('http://example.com/jobs/123', $request->getUri()->__toString());

        self::assertTrue($logsHandler->hasWarningThatContains('500 Internal Server Error'));
        self::assertTrue($logsHandler->hasWarningThatContains('retrying (1 of 10)'));
        self::assertTrue($logsHandler->hasWarningThatContains('retrying (2 of 10)'));
    }

    public function testRetryFailure(): void
    {
        $responses = [];
        for ($i = 0; $i < 30; $i++) {
            $responses[] = new Response(
                500,
                ['Content-Type' => 'application/json'],
                '{"message" => "Out of order"}',
            );
        }
        $mock = new MockHandler($responses);
        // Add the history middleware to the handler stack.
        $requestHistory = [];
        $history = Middleware::history($requestHistory);
        $stack = HandlerStack::create($mock);
        $stack->push($history);

        $logsHandler = new TestHandler();
        $logger = new Logger('test', [$logsHandler]);

        $client = $this->createClientWithInternalToken(
            options: [
                'handler' => $stack,
                'backoffMaxTries' => 1,
            ],
            logger: $logger,
        );
        try {
            $client->getJob('123');
            self::fail('Must throw exception');
        } catch (ClientException $e) {
            self::assertStringContainsString('500 Internal Server Error', $e->getMessage());
        }
        self::assertIsArray($requestHistory);
        self::assertCount(2, $requestHistory);

        self::assertTrue($logsHandler->hasWarningThatContains('500 Internal Server Error'));
        self::assertTrue($logsHandler->hasWarningThatContains('retrying (1 of 1)'));
    }

    public function testRetryFailureReducedBackoff(): void
    {
        $responses = [];
        for ($i = 0; $i < 30; $i++) {
            $responses[] = new Response(
                500,
                ['Content-Type' => 'application/json'],
                '{"message" => "Out of order"}',
            );
        }
        $mock = new MockHandler($responses);
        // Add the history middleware to the handler stack.
        $requestHistory = [];
        $history = Middleware::history($requestHistory);
        $stack = HandlerStack::create($mock);
        $stack->push($history);
        $client = $this->createClientWithInternalToken(
            options: [
                'handler' => $stack,
                'backoffMaxTries' => 3,
            ],
        );
        try {
            $client->getJob('123');
            self::fail('Must throw exception');
        } catch (ClientException $e) {
            self::assertStringContainsString('500 Internal Server Error', $e->getMessage());
        }
        self::assertIsArray($requestHistory);
        self::assertCount(4, $requestHistory);
    }

    public function testSetJobResult(): void
    {
        $mock = new MockHandler([
            new Response(
                200,
                ['Content-Type' => 'application/json'],
                '{
                    "id": "123",
                    "runId": "123",
                    "projectId": "123",
                    "tokenId": "123",
                    "#tokenString": "KBC::XXX",
                    "componentId": "my-component",
                    "status": "processing",
                    "desiredStatus": "processing",
                    "branchType": "default"
                }',
            ),
        ]);
        // Add the history middleware to the handler stack.
        $container = [];
        $history = Middleware::history($container);
        $stack = HandlerStack::create($mock);
        $stack->push($history);
        $client = $this->createClientWithInternalToken(
            options: ['handler' => $stack],
        );
        $result = $client->postJobResult(
            '123',
            JobInterface::STATUS_SUCCESS,
            (new JobResult())->setImages(['digests' => ['keboola.test' => ['id' => '123']]]),
            (new JobMetrics())
                ->setInputTablesBytesSum(112233445566)
                ->setOutputTablesBytesSum(112233445577)
                ->setBackendSize('small')
                ->setBackendContext('wlm'),
        );
        self::assertInstanceOf(Job::class, $result);
        self::assertIsArray($container);
        self::assertCount(1, $container);
        self::assertIsArray($container[0]);
        /** @var Request $request */
        $request = $container[0]['request'];
        self::assertSame('http://example.com/jobs/123', $request->getUri()->__toString());
        self::assertSame('PUT', $request->getMethod());
        self::assertSame(
            [
                'status' => 'success',
                'result' => [
                    'message' => null,
                    'configVersion' => null,
                    'images' => [
                        'digests' => [
                            'keboola.test' => [
                                'id' => '123',
                            ],
                        ],
                    ],
                    'input' => [
                        'tables' => [],
                    ],
                    'output' => [
                        'tables' => [],
                    ],
                ],
                'metrics' => [
                    'storage' => [
                        'inputTablesBytesSum' => 112233445566,
                        'outputTablesBytesSum' => 112233445577,
                    ],
                    'backend' => [
                        'size' => 'small',
                        'containerSize' => null,
                        'context' => 'wlm',
                    ],
                ],
            ],
            json_decode($request->getBody()->getContents(), true),
        );
        self::assertSame('testToken', $request->getHeader('X-JobQueue-InternalApi-Token')[0]);
        self::assertSame('Internal PHP Client', $request->getHeader('User-Agent')[0]);
        self::assertSame('application/json', $request->getHeader('Content-type')[0]);
    }

    public function testSetJobResultInvalid(): void
    {
        $mock = new MockHandler([
            new Response(
                200,
                ['Content-Type' => 'application/json'],
                '{}',
            ),
        ]);
        // Add the history middleware to the handler stack.
        $container = [];
        $history = Middleware::history($container);
        $stack = HandlerStack::create($mock);
        $stack->push($history);
        $client = $this->createClientWithInternalToken(
            options: ['handler' => $stack],
        );
        $this->expectException(ClientException::class);
        $this->expectExceptionMessage('Invalid job ID: "".');
        $client->postJobResult(
            '',
            JobInterface::STATUS_SUCCESS,
            (new JobResult())->setImages(['digests' => ['keboola.test' => ['id' => '123']]]),
        );
    }

    public function testCreateInvalidJob(): void
    {
        $mock = new MockHandler([
            new Response(
                200,
                ['Content-Type' => 'application/json'],
                '{}',
            ),
        ]);
        // Add the history middleware to the handler stack.
        $container = [];
        $history = Middleware::history($container);
        $stack = HandlerStack::create($mock);
        $stack->push($history);
        $client = $this->createClientWithInternalToken(
            options: ['handler' => $stack],
        );
        $job = $this->getMockBuilder(Job::class)
            ->disableOriginalConstructor()
            ->onlyMethods(['jsonSerialize'])
            ->getMock();
        $job->method('jsonSerialize')->willReturn(['foo' => fopen('php://memory', 'rw')]);
        $this->expectException(ClientException::class);
        $this->expectExceptionMessage('Invalid job data: Type is not supported');
        $client->createJob($job);
    }

    public function testClientInvalidJobResponse(): void
    {
        $mock = new MockHandler([
            new Response(
                200,
                ['Content-Type' => 'application/json'],
                '[{
                    "projectId": "456",
                    "projectName": "Test project",
                    "tokenId": "789",
                    "#tokenString": "KBC::ProjectSecure::aSdF",
                    "tokenDescription": "my token",
                    "status": "created"
                }]',
            ),
        ]);
        // Add the history middleware to the handler stack.
        $requestHistory = [];
        $history = Middleware::history($requestHistory);
        $stack = HandlerStack::create($mock);
        $stack->push($history);

        $logsHandler = new TestHandler();
        $logger = new Logger('test', [$logsHandler]);

        $client = $this->createClientWithInternalToken(
            options: ['handler' => $stack],
            logger: $logger,
        );
        $jobs = $client->getJobsWithIds(['123']);
        self::assertCount(0, $jobs);
        self::assertTrue($logsHandler->hasErrorThatContains(
            'Failed to parse Job data: The child',
        ));
    }

    public function testClientGetJobWithEmptyIdThrowsException(): void
    {
        $client = $this->createClientWithInternalToken();

        $this->expectException(ClientException::class);
        $this->expectExceptionMessage('Invalid job ID: "".');
        $client->getJob('');
    }

    public function testClientGetJobsWithProjectIdDefaults(): void
    {
        $mock = new MockHandler([
            new Response(
                200,
                ['Content-Type' => 'application/json'],
                '[{
                    "id": "123",
                    "runId": "123",
                    "projectId": "456",
                    "projectName": "Test project",
                    "tokenId": "789",
                    "#tokenString": "KBC::ProjectSecure::aSdF",
                    "tokenDescription": "my token",
                    "status": "created",
                    "desiredStatus": "processing",
                    "mode": "run",
                    "componentId": "keboola.test",
                    "configId": "123456",
                    "configData": {
                        "parameters": {
                            "foo": "bar"
                        }
                    },
                    "result": {},
                    "usageData": {},
                    "isFinished": false,
                    "branchId": null,
                    "branchType": "default"
                }]',
            ),
        ]);

        $requestHistory = [];
        $history = Middleware::history($requestHistory);
        $stack = HandlerStack::create($mock);
        $stack->push($history);

        $logsHandler = new TestHandler();
        $logger = new Logger('test', [$logsHandler]);

        $client = $this->createClientWithInternalToken(
            options: ['handler' => $stack],
            logger: $logger,
        );
        $jobs = $client->listJobs((new JobListOptions())->setProjects(['456']), true);

        self::assertCount(1, $jobs);
        /** @var Job $job */
        $job = $jobs[0];
        self::assertEquals('123', $job->getId());
        self::assertEquals('456', $job->getProjectId());
        self::assertEquals('', $job->getBranchId());

        $request = $mock->getLastRequest();
        self::assertNotNull($request);
        /** @var RequestInterface $request */
        self::assertEquals('projectId%5B%5D=456&limit=100', $request->getUri()->getQuery());
    }

    /** @dataProvider provideListJobsOptionsTestData */
    public function testListJobsOptions(JobListOptions $jobListOptions, string $expectedRequestUri): void
    {
        $mock = new MockHandler([
            new Response(200, ['Content-Type' => 'application/json'], (string) json_encode([
                [
                    'id' => '123',
                    'runId' => '123',
                    'projectId' => '456',
                    'projectName' => 'Test project',
                    'tokenId' => '789',
                    '#tokenString' => 'KBC::ProjectSecure::aSdF',
                    'tokenDescription' => 'my token',
                    'status' => 'created',
                    'desiredStatus' => 'processing',
                    'mode' => 'run',
                    'componentId' => 'keboola.test',
                    'configId' => '123456',
                    'configData' => [
                        'parameters' => [
                            'foo' => 'bar',
                        ],
                    ],
                    'result' => new stdClass(),
                    'usageData' => new stdClass(),
                    'isFinished' => false,
                    'branchId' => null,
                ],
            ])),
        ]);

        $requestHistory = [];
        $history = Middleware::history($requestHistory);
        $stack = HandlerStack::create($mock);
        $stack->push($history);

        $client = $this->createClientWithInternalToken(
            options: ['handler' => $stack],
        );
        $client->listJobs($jobListOptions, true);

        self::assertIsArray($requestHistory);
        self::assertCount(1, $requestHistory);
        self::assertIsArray($requestHistory[0]);
        /** @var Request $request */
        $request = $requestHistory[0]['request'];
        self::assertSame($expectedRequestUri, $request->getUri()->__toString());
    }

    public function provideListJobsOptionsTestData(): iterable
    {
        yield 'empty options' => [
            'options' => new JobListOptions(),
            'url' => 'http://example.com/jobs?limit=100',
        ];

        yield 'sort by id, asc' => [
            'options' => (new JobListOptions())
                ->setSortBy('id')
                ->setSortOrder('asc'),
            'url' => 'http://example.com/jobs?limit=100&sortBy=id&sortOrder=asc',
        ];

        yield 'filter date range' => [
            'options' => (new JobListOptions())
                ->setCreatedTimeFrom(new DateTimeImmutable('2022-03-01T12:17:05+10:00'))
                ->setCreatedTimeTo(new DateTimeImmutable('2022-07-14T05:11:45-08:20')),
            // phpcs:ignore
            'url' => 'http://example.com/jobs?limit=100&createdTimeFrom=2022-03-01T12%3A17%3A05%2B10%3A00&createdTimeTo=2022-07-14T05%3A11%3A45-08%3A20',
        ];

        yield 'filter by parentRunIdEquals' => [
            'options' => (new JobListOptions())
                ->setParentRunIdEquals('123.456'),
            'url' => 'http://example.com/jobs?limit=100&parentRunIdEquals=123.456',
        ];
    }

    public function testClientGetJobsEscaping(): void
    {
        $mock = new MockHandler([
            new Response(
                200,
                ['Content-Type' => 'application/json'],
                '[{
                    "id": "123",
                    "runId": "1234",
                    "projectId": "šěřč!@#%^$&",
                    "projectName": "Test project",
                    "tokenId": "789",
                    "#tokenString": "KBC::ProjectSecure::aSdF",
                    "tokenDescription": "my token",
                    "status": "created",
                    "desiredStatus": "processing",
                    "mode": "run",
                    "componentId": "th!$ |& n°t valid",
                    "configId": "123456",
                    "configData": {
                        "parameters": {
                            "foo": "bar"
                        }
                    },
                    "result": {},
                    "usageData": {},
                    "isFinished": false,
                    "branchId": null,
                    "branchType": "default"
                }]',
            ),
        ]);

        $requestHistory = [];
        $history = Middleware::history($requestHistory);
        $stack = HandlerStack::create($mock);
        $stack->push($history);

        $logsHandler = new TestHandler();
        $logger = new Logger('test', [$logsHandler]);

        $client = $this->createClientWithInternalToken(
            options: ['handler' => $stack],
            logger: $logger,
        );
        $jobs = $client->listJobs(
            (new JobListOptions())->setProjects(['šěřč!@#%^$&'])->setComponents(['th!$ |& n°t valid']),
            true,
        );

        self::assertCount(1, $jobs);
        /** @var Job $job */
        $job = $jobs[0];
        self::assertEquals('123', $job->getId());
        self::assertEquals('šěřč!@#%^$&', $job->getProjectId());

        $request = $mock->getLastRequest();
        self::assertNotNull($request);
        /** @var RequestInterface $request */
        self::assertEquals(
            'componentId%5B%5D=th%21%24+%7C%26+n%C2%B0t+valid&' .
            'projectId%5B%5D=%C5%A1%C4%9B%C5%99%C4%8D%21%40%23%25%5E%24%26&limit=100',
            $request->getUri()->getQuery(),
        );
    }

    public function testClientGetJobsWithIds(): void
    {
        $count = 1001;
        $jobData = [
            'id' => '123',
            'runId' => '123',
            'projectId' => '456',
            'projectName' => 'Test project',
            'tokenId' => '789',
            '#tokenString' => 'KBC=>=>ProjectSecure=>=>aSdF',
            'tokenDescription' => 'my token',
            'status' => 'created',
            'desiredStatus' => 'processing',
            'mode' => 'run',
            'componentId' => 'keboola.test',
            'configId' => '123456',
            'configData' => [
                'parameters' => [
                    'foo' => 'bar',
                ],
            ],
            'result' => [],
            'usageData' => [],
            'isFinished' => false,
            'branchId' => '1234',
            'branchType' => BranchType::DEV->value,
        ];
        $queue = array_fill(0, 10, function () use ($jobData): Response {
            return new Response(
                200,
                ['Content-Type' => 'application/json'],
                (string) json_encode(array_fill(
                    0,
                    100,
                    $jobData,
                )),
            );
        });
        $queue[] = new Response(
            200,
            ['Content-Type' => 'application/json'],
            (string) json_encode([$jobData]),
        );
        $mock = new MockHandler($queue);

        $requestHistory = [];
        $history = Middleware::history($requestHistory);
        $stack = HandlerStack::create($mock);
        $stack->push($history);

        $logsHandler = new TestHandler();
        $logger = new Logger('test', [$logsHandler]);

        $client = $this->createClientWithInternalToken(
            options: ['handler' => $stack],
            logger: $logger,
        );

        $startId = 1000000;
        $endId = $startId + $count - 1;
        $jobs = $client->getJobsWithIds(range($startId, $endId, 1));

        self::assertCount($count, $jobs);
        /** @var Job $job */
        $job = $jobs[0];
        self::assertEquals('123', $job->getId());
        self::assertEquals('456', $job->getProjectId());

        self::assertEquals(0, $mock->count());
        $params = [];
        self::assertIsArray($requestHistory);
        foreach ($requestHistory as $request) {
            self::assertIsArray($request);
            /** @var Request $request */
            $request = $request['request'];
            $requestUri = $request->getUri()->getQuery();
            if (preg_match('#offset=([0-9]+)#', $requestUri, $matches)) {
                $offset = $matches[1];
            } else {
                $offset = '';
            }
            preg_match('#limit=([0-9]+)#', $requestUri, $matches);
            $params[] = ['offset' => $offset, 'limit' => $matches[1] ?? ''];
        }
        self::assertEquals(
            [
                ['offset' => '', 'limit' => '100'],
                ['offset' => '', 'limit' => '100'],
                ['offset' => '', 'limit' => '100'],
                ['offset' => '', 'limit' => '100'],
                ['offset' => '', 'limit' => '100'],
                ['offset' => '', 'limit' => '100'],
                ['offset' => '', 'limit' => '100'],
                ['offset' => '', 'limit' => '100'],
                ['offset' => '', 'limit' => '100'],
                ['offset' => '', 'limit' => '100'],
                ['offset' => '', 'limit' => '100'],
            ],
            $params,
        );
        $request = $mock->getLastRequest();
        self::assertNotNull($request);
        /** @var RequestInterface $request */
        self::assertStringStartsWith('id%5B%5D=1001000', $request->getUri()->getQuery());
        self::assertLessThan(2000, strlen($request->getUri()->getQuery()));
    }


    public function testClientGetJobsPaging(): void
    {
        $jobData = [
            'id' => '123',
            'runId' => '123',
            'projectId' => '456',
            'projectName' => 'Test project',
            'tokenId' => '789',
            '#tokenString' => 'KBC=>=>ProjectSecure=>=>aSdF',
            'tokenDescription' => 'my token',
            'status' => 'created',
            'desiredStatus' => 'processing',
            'mode' => 'run',
            'componentId' => 'keboola.test',
            'configId' => '123456',
            'configData' => [
                'parameters' => [
                    'foo' => 'bar',
                ],
            ],
            'result' => [],
            'usageData' => [],
            'isFinished' => false,
            'branchId' => null,
            'branchType' => BranchType::DEFAULT->value,
        ];
        $queue = array_fill(0, 10, function () use ($jobData): Response {
            return new Response(
                200,
                ['Content-Type' => 'application/json'],
                (string) json_encode(array_fill(
                    0,
                    100,
                    $jobData,
                )),
            );
        });
        $queue[] = new Response(
            200,
            ['Content-Type' => 'application/json'],
            (string) json_encode([$jobData]),
        );
        $mock = new MockHandler($queue);

        $requestHistory = [];
        $history = Middleware::history($requestHistory);
        $stack = HandlerStack::create($mock);
        $stack->push($history);

        $logsHandler = new TestHandler();
        $logger = new Logger('test', [$logsHandler]);

        $client = $this->createClientWithInternalToken(
            options: ['handler' => $stack],
            logger: $logger,
        );
        $jobs = $client->listJobs((new JobListOptions()), true);
        self::assertCount(1001, $jobs);

        $request = $mock->getLastRequest();
        self::assertNotNull($request);
        /** @var RequestInterface $request */
        self::assertEquals('offset=1000&limit=100', $request->getUri()->getQuery());
        self::assertEquals(0, $mock->count());
    }

    public function testPatchJobStatus(): void
    {
        $mock = new MockHandler([
            new Response(
                200,
                ['Content-Type' => 'application/json'],
                '{
                    "id": "123",
                    "runId": "123",
                    "projectId": "123",
                    "tokenId": "123",
                    "#tokenString": "KBC::XXX",
                    "componentId": "my-component",
                    "status": "processing",
                    "desiredStatus": "processing",
                    "branchType": "default"
                }',
            ),
        ]);
        // Add the history middleware to the handler stack.
        $container = [];
        $history = Middleware::history($container);
        $stack = HandlerStack::create($mock);
        $stack->push($history);
        $client = $this->createClientWithInternalToken(
            options: ['handler' => $stack],
        );
        $result = $client->patchJob(
            '123',
            (new JobPatchData())->setStatus(JobInterface::STATUS_PROCESSING),
        );
        self::assertInstanceOf(Job::class, $result);
        self::assertIsArray($container);
        self::assertCount(1, $container);
        self::assertIsArray($container[0]);
        /** @var Request $request */
        $request = $container[0]['request'];
        self::assertEquals('http://example.com/jobs/123', $request->getUri()->__toString());
        self::assertEquals('PUT', $request->getMethod());
        self::assertEquals(
            '{"status":"processing"}',
            $request->getBody()->getContents(),
        );
        self::assertEquals('testToken', $request->getHeader('X-JobQueue-InternalApi-Token')[0]);
        self::assertEquals('Internal PHP Client', $request->getHeader('User-Agent')[0]);
        self::assertEquals('application/json', $request->getHeader('Content-type')[0]);
    }

    public function testPatchJobDesiredStatus(): void
    {
        $mock = new MockHandler([
            new Response(
                200,
                ['Content-Type' => 'application/json'],
                '{
                    "id": "123",
                    "runId": "123",
                    "projectId": "123",
                    "tokenId": "123",
                    "#tokenString": "KBC::XXX",
                    "componentId": "my-component",
                    "status": "processing",
                    "desiredStatus": "processing",
                    "branchType": "default"
                }',
            ),
        ]);
        // Add the history middleware to the handler stack.
        $container = [];
        $history = Middleware::history($container);
        $stack = HandlerStack::create($mock);
        $stack->push($history);
        $client = $this->createClientWithInternalToken(
            options: ['handler' => $stack],
        );
        $result = $client->patchJob(
            '123',
            (new JobPatchData())->setDesiredStatus(JobInterface::DESIRED_STATUS_TERMINATING),
        );
        self::assertInstanceOf(Job::class, $result);
        self::assertIsArray($container);
        self::assertCount(1, $container);
        self::assertIsArray($container[0]);
        /** @var Request $request */
        $request = $container[0]['request'];
        self::assertEquals('http://example.com/jobs/123', $request->getUri()->__toString());
        self::assertEquals('PUT', $request->getMethod());
        self::assertEquals(
            '{"desiredStatus":"terminating"}',
            $request->getBody()->getContents(),
        );
        self::assertEquals('testToken', $request->getHeader('X-JobQueue-InternalApi-Token')[0]);
        self::assertEquals('Internal PHP Client', $request->getHeader('User-Agent')[0]);
        self::assertEquals('application/json', $request->getHeader('Content-type')[0]);
    }

    public function testPatchJobInvalidJobId(): void
    {
        $client = $this->createClientWithInternalToken();

        $this->expectException(ClientException::class);
        $this->expectExceptionMessage('Invalid job ID: "".');
        $client->patchJob('', new JobPatchData());
    }

    public function testClientGetJobsDurationSumWithEmptyIdThrowsException(): void
    {
        $client = $this->createClientWithInternalToken();

        $this->expectException(ClientException::class);
        $this->expectExceptionMessage('Invalid project ID: "".');
        $client->getJobsDurationSum('');
    }

    public function testClientGetJobsDurationSum(): void
    {
        $mock = new MockHandler([
            new Response(
                200,
                ['Content-Type' => 'application/json'],
                '{
                    "stats": {
                        "durationSum": 456
                    }
                }',
            ),
        ]);
        // Add the history middleware to the handler stack.
        $requestHistory = [];
        $history = Middleware::history($requestHistory);
        $stack = HandlerStack::create($mock);
        $stack->push($history);
        $client = $this->createClientWithInternalToken(
            options: ['handler' => $stack],
        );
        $durationSum = $client->getJobsDurationSum('123');
        self::assertSame(456, $durationSum);

        self::assertIsArray($requestHistory);
        self::assertCount(1, $requestHistory);
        self::assertIsArray($requestHistory[0]);
        /** @var Request $request */
        $request = $requestHistory[0]['request'];
        self::assertEquals('http://example.com/stats/projects/123', $request->getUri()->__toString());
        self::assertEquals('GET', $request->getMethod());
        self::assertEquals('testToken', $request->getHeader('X-JobQueue-InternalApi-Token')[0]);
        self::assertEquals('Internal PHP Client', $request->getHeader('User-Agent')[0]);
        self::assertEquals('application/json', $request->getHeader('Content-type')[0]);
    }

    public function testPatchJobResult(): void
    {
        $mock = new MockHandler([
            new Response(
                200,
                ['Content-Type' => 'application/json'],
                '{
                    "id": "123",
                    "runId": "123",
                    "projectId": "123",
                    "tokenId": "123",
                    "#tokenString": "KBC::XXX",
                    "componentId": "my-component",
                    "status": "processing",
                    "desiredStatus": "processing",
                    "branchType": "default"
                }',
            ),
        ]);

        $container = [];
        $history = Middleware::history($container);
        $stack = HandlerStack::create($mock);
        $stack->push($history);
        $client = $this->createClientWithInternalToken(
            options: ['handler' => $stack],
        );

        $patchData = [
            'message' => 'xyz',
            'configVersion' => '2',
        ];
        $result = $client->patchJobResult(
            '123',
            $patchData,
        );

        self::assertInstanceOf(Job::class, $result);
        self::assertIsArray($container);
        self::assertCount(1, $container);
        self::assertIsArray($container[0]);
        /** @var Request $request */
        $request = $container[0]['request'];
        self::assertEquals('http://example.com/jobs/123/result', $request->getUri()->__toString());
        self::assertEquals('PATCH', $request->getMethod());
        self::assertEquals(
            json_encode($patchData),
            $request->getBody()->getContents(),
        );
        self::assertEquals('testToken', $request->getHeader('X-JobQueue-InternalApi-Token')[0]);
        self::assertEquals('Internal PHP Client', $request->getHeader('User-Agent')[0]);
        self::assertEquals('application/json', $request->getHeader('Content-type')[0]);
    }

    public function testPatchJobResultInvalidJobId(): void
    {
        $client = $this->createClientWithInternalToken();

        $this->expectException(ClientException::class);
        $this->expectExceptionMessage('Invalid job ID: "".');

        $client->patchJobResult('', []);
    }

    public function testGetJobsToStartWithStatus(): void
    {
        $mock = new MockHandler([
            new Response(
                200,
                ['Content-Type' => 'application/json'],
                (string) json_encode([
                    [
                        'id' => '123',
                        'runId' => '123',
                        'projectId' => '456',
                        'projectName' => 'Test project',
                        'tokenId' => '789',
                        '#tokenString' => 'KBC::ProjectSecure::aSdF',
                        'tokenDescription' => 'my token',
                        'status' => 'created',
                        'desiredStatus' => 'processing',
                        'mode' => 'run',
                        'componentId' => 'keboola.test',
                        'configId' => '123456',
                        'configData' => [
                            'parameters' => [
                                'foo' => 'bar',
                            ],
                        ],
                        'result' => [],
                        'usageData' => [],
                        'isFinished' => false,
                        'branchId' => null,
                        'branchType' => 'default',
                    ],
                ]),
            ),
        ]);

        $requestHistory = [];
        $history = Middleware::history($requestHistory);
        $stack = HandlerStack::create($mock);
        $stack->push($history);

        $client = $this->createClientWithInternalToken(
            options: ['handler' => $stack],
        );
        $jobs = $client->getJobsToStartWithStatus(['created']);

        self::assertCount(1, $jobs);
        /** @var Job $job */
        $job = $jobs[0];
        self::assertSame('123', $job->getId());
        self::assertSame('created', $job->getStatus());

        self::assertIsArray($requestHistory);
        self::assertCount(1, $requestHistory);
        self::assertIsArray($requestHistory[0]);
        /** @var Request $request */
        $request = $requestHistory[0]['request'];
        self::assertSame(
            'http://example.com/jobs?status%5B%5D=created&limit=100&delayedStartTime='
            . urlencode((new DateTimeImmutable())->format(DATE_ATOM)),
            $request->getUri()->__toString(),
        );
    }

    /**
     * @param array<mixed> $result
     */
    private static function jobResponseJson(
        string $id,
        array $result,
        int $resultVersion,
        ?int $rowVersion = null,
    ): string {
        $data = [
            'id' => $id,
            'runId' => $id,
            'projectId' => '123',
            'tokenId' => '123',
            '#tokenString' => 'KBC::XXX',
            'componentId' => 'my-component',
            'status' => 'processing',
            'desiredStatus' => 'processing',
            'branchType' => 'default',
            'result' => $result,
            'resultVersion' => $resultVersion,
        ];
        if ($rowVersion !== null) {
            $data['rowVersion'] = $rowVersion;
        }
        return (string) json_encode($data);
    }

    public function testPatchJobResultAtomicallyHappyPath(): void
    {
        $mock = new MockHandler([
            new Response(200, ['Content-Type' => 'application/json'], self::jobResponseJson(
                '123',
                ['existing' => 'value'],
                3,
            )),
            new Response(200, ['Content-Type' => 'application/json'], self::jobResponseJson(
                '123',
                ['existing' => 'value', 'added' => 'new'],
                4,
            )),
        ]);

        $container = [];
        $stack = HandlerStack::create($mock);
        $stack->push(Middleware::history($container));
        $client = $this->createClientWithInternalToken(options: ['handler' => $stack]);

        $receivedByMutator = null;
        $mutatorOutput = new GenericJobResult(['existing' => 'value', 'added' => 'new']);
        $result = $client->patchJobResultAtomically(
            '123',
            function (array $current) use (&$receivedByMutator, $mutatorOutput) {
                $receivedByMutator = $current;
                return $mutatorOutput;
            },
        );

        self::assertInstanceOf(Job::class, $result);
        self::assertSame(['existing' => 'value'], $receivedByMutator);

        self::assertIsArray($container);
        self::assertCount(2, $container);
        self::assertIsArray($container[0]);
        self::assertIsArray($container[1]);

        /** @var Request $getRequest */
        $getRequest = $container[0]['request'];
        self::assertSame('GET', $getRequest->getMethod());
        self::assertSame('http://example.com/jobs/123', $getRequest->getUri()->__toString());

        /** @var Request $patchRequest */
        $patchRequest = $container[1]['request'];
        self::assertSame('PATCH', $patchRequest->getMethod());
        self::assertSame('http://example.com/jobs/123/result', $patchRequest->getUri()->__toString());
        self::assertSame('3', $patchRequest->getHeader('Result-Version')[0]);
        self::assertSame(
            json_encode($mutatorOutput->jsonSerialize()),
            $patchRequest->getBody()->getContents(),
        );
    }

    public function testPatchJobResultAtomicallySendsOnlyMutatedKeysAndReliesOnServerMerge(): void
    {
        // The versioned write merges (it does not replace), so the mutator may return only the
        // keys it wants to change; the client sends exactly that body and the server merges it
        // into the current result, keeping the keys the mutator omitted.
        $mock = new MockHandler([
            new Response(200, ['Content-Type' => 'application/json'], self::jobResponseJson(
                '123',
                ['existing' => 'value'],
                3,
            )),
            new Response(200, ['Content-Type' => 'application/json'], self::jobResponseJson(
                '123',
                ['existing' => 'value', 'added' => 'new'],
                4,
            )),
        ]);

        $container = [];
        $stack = HandlerStack::create($mock);
        $stack->push(Middleware::history($container));
        $client = $this->createClientWithInternalToken(options: ['handler' => $stack]);

        // mutator returns ONLY the changed key, not the round-tripped full document
        $result = $client->patchJobResultAtomically(
            '123',
            fn (array $current) => new GenericJobResult(['added' => 'new']),
        );

        self::assertInstanceOf(Job::class, $result);
        self::assertIsArray($container);
        self::assertCount(2, $container);
        self::assertIsArray($container[1]);

        /** @var Request $patchRequest */
        $patchRequest = $container[1]['request'];
        self::assertSame('PATCH', $patchRequest->getMethod());
        self::assertSame('3', $patchRequest->getHeader('Result-Version')[0]);
        // the PATCH body carries only the mutated key; the omitted "existing" key is left to the
        // server-side merge, not re-sent by the client
        self::assertSame('{"added":"new"}', $patchRequest->getBody()->getContents());
    }

    public function testPatchJobResultAtomicallySingle409ThenSuccess(): void
    {
        $mock = new MockHandler([
            // first attempt
            new Response(200, ['Content-Type' => 'application/json'], self::jobResponseJson('123', ['a' => 1], 3)),
            new Response(409, ['Content-Type' => 'application/json'], (string) json_encode([
                'error' => 'Job "123" result version conflict',
            ])),
            // second attempt (re-read with refreshed version, then success)
            new Response(200, ['Content-Type' => 'application/json'], self::jobResponseJson('123', ['a' => 2], 7)),
            new Response(
                200,
                ['Content-Type' => 'application/json'],
                self::jobResponseJson('123', ['a' => 2, 'b' => 1], 8),
            ),
        ]);

        $container = [];
        // Use a bare HandlerStack (not HandlerStack::create) so the mock stack does NOT add its
        // own http_errors layer. The Client's own stack adds http_errors exactly once, mirroring
        // production's flat stack where a 409 surfaces cleanly (the transport retry decider only
        // retries >= 500). With a nested HandlerStack::create the inner http_errors would make the
        // 409 reach the decider's error branch and be retried at transport level, masking the
        // application-level 409 retry under test.
        $stack = new HandlerStack($mock);
        $stack->push(Middleware::history($container));
        $client = $this->createClientWithInternalToken(
            options: ['handler' => $stack],
        );

        $mutatorCalls = 0;
        $result = $client->patchJobResultAtomically('123', function (array $current) use (&$mutatorCalls) {
            $mutatorCalls++;
            $current['b'] = 1;
            return new GenericJobResult($current);
        });

        self::assertInstanceOf(Job::class, $result);
        self::assertSame(2, $mutatorCalls);
        self::assertIsArray($container);
        self::assertCount(4, $container);
        self::assertIsArray($container[1]);
        self::assertIsArray($container[3]);

        /** @var Request $firstPatch */
        $firstPatch = $container[1]['request'];
        self::assertSame('3', $firstPatch->getHeader('Result-Version')[0]);

        /** @var Request $secondPatch */
        $secondPatch = $container[3]['request'];
        self::assertSame('PATCH', $secondPatch->getMethod());
        self::assertSame('7', $secondPatch->getHeader('Result-Version')[0]);
        self::assertSame(
            json_encode(['a' => 2, 'b' => 1]),
            $secondPatch->getBody()->getContents(),
        );
    }

    public function testPatchJobResultAtomicallyRetryExhaustionThrowsResultVersionConflictException(): void
    {
        // 5 attempts each: GET (version) + PATCH -> 409, then retries are exhausted
        $responses = [];
        for ($i = 0; $i < 5; $i++) {
            $responses[] = new Response(
                200,
                ['Content-Type' => 'application/json'],
                self::jobResponseJson('123', ['a' => $i], $i),
            );
            $responses[] = new Response(409, ['Content-Type' => 'application/json'], (string) json_encode([
                'error' => 'Job "123" result version conflict',
            ]));
        }

        $mock = new MockHandler($responses);
        $container = [];
        // bare HandlerStack: mirror production's flat stack (see single-409 test for rationale)
        $stack = new HandlerStack($mock);
        $stack->push(Middleware::history($container));

        $client = $this->createClientWithInternalToken(
            options: ['handler' => $stack],
        );

        try {
            $client->patchJobResultAtomically('123', function (array $current) {
                $current['final'] = true;
                return new GenericJobResult($current);
            });
            self::fail('Expected ResultVersionConflictException was not thrown.');
        } catch (ResultVersionConflictException $e) {
            self::assertStringContainsString('result version conflict not resolved', $e->getMessage());
            self::assertSame(409, $e->getCode());
            // the originating 409 is preserved as the previous exception
            self::assertInstanceOf(ClientException::class, $e->getPrevious());
            self::assertSame(409, $e->getPrevious()->getCode());
        }

        // 5 * (GET + PATCH) = 10 requests, then it throws instead of overwriting
        self::assertIsArray($container);
        self::assertCount(10, $container);
    }

    public function testPatchJobResultAtomicallyNonArrayMutatorOutputThrowsAndSendsNoPatch(): void
    {
        $mock = new MockHandler([
            new Response(200, ['Content-Type' => 'application/json'], self::jobResponseJson('123', ['a' => 1], 3)),
        ]);

        $container = [];
        $stack = HandlerStack::create($mock);
        $stack->push(Middleware::history($container));
        $client = $this->createClientWithInternalToken(options: ['handler' => $stack]);

        $nonArrayResult = new class implements JsonSerializable {
            public function jsonSerialize(): string
            {
                return 'not-an-array';
            }
        };

        try {
            $client->patchJobResultAtomically('123', fn (array $current) => $nonArrayResult);
            self::fail('Expected ClientException was not thrown.');
        } catch (ClientException $e) {
            self::assertStringContainsString('must serialize to an array', $e->getMessage());
        }

        // only the GET was performed; no PATCH was sent
        self::assertIsArray($container);
        self::assertCount(1, $container);
        self::assertIsArray($container[0]);
        /** @var Request $request */
        $request = $container[0]['request'];
        self::assertSame('GET', $request->getMethod());
    }

    public function testPatchJobResultAtomicallyNonJsonSerializableMutatorOutputThrowsAndSendsNoPatch(): void
    {
        $mock = new MockHandler([
            new Response(200, ['Content-Type' => 'application/json'], self::jobResponseJson('123', ['a' => 1], 3)),
        ]);

        $container = [];
        $stack = HandlerStack::create($mock);
        $stack->push(Middleware::history($container));
        $client = $this->createClientWithInternalToken(options: ['handler' => $stack]);

        try {
            // mutator violates the contract and returns a plain array instead of a JsonSerializable
            // @phpstan-ignore-next-line
            $client->patchJobResultAtomically('123', fn (array $current) => ['not' => 'serializable']);
            self::fail('Expected ClientException was not thrown.');
        } catch (ClientException $e) {
            self::assertStringContainsString('must return a JsonSerializable', $e->getMessage());
        }

        // only the GET was performed; no PATCH was sent
        self::assertIsArray($container);
        self::assertCount(1, $container);
        self::assertIsArray($container[0]);
        /** @var Request $request */
        $request = $container[0]['request'];
        self::assertSame('GET', $request->getMethod());
    }

    public function testPatchJobResultAtomicallyInvalidJobId(): void
    {
        $client = $this->createClientWithInternalToken();

        $this->expectException(ClientException::class);
        $this->expectExceptionMessage('Invalid job ID: "".');

        $client->patchJobResultAtomically('', fn (array $current) => new GenericJobResult($current));
    }

    public function testPatchJobResultAtomicallyNon409ErrorPropagates(): void
    {
        $mock = new MockHandler([
            new Response(200, ['Content-Type' => 'application/json'], self::jobResponseJson('123', ['a' => 1], 3)),
            new Response(400, ['Content-Type' => 'application/json'], (string) json_encode([
                'error' => 'Header "Result-Version" must be a non-negative integer',
            ])),
        ]);

        $container = [];
        // bare HandlerStack: mirror production's flat stack (see single-409 test for rationale)
        $stack = new HandlerStack($mock);
        $stack->push(Middleware::history($container));
        $client = $this->createClientWithInternalToken(
            options: ['handler' => $stack],
        );

        try {
            $client->patchJobResultAtomically('123', fn (array $current) => new GenericJobResult($current));
            self::fail('Expected ClientException was not thrown.');
        } catch (ClientException $e) {
            self::assertSame(400, $e->getCode());
        }

        // GET + the single failing PATCH; no retry, no fallback
        self::assertIsArray($container);
        self::assertCount(2, $container);
    }

    public function testPatchJobResultAtomicallySendsVersionZeroAsString(): void
    {
        $mock = new MockHandler([
            // resultVersion omitted entirely -> defaults to 0
            new Response(200, ['Content-Type' => 'application/json'], (string) json_encode([
                'id' => '123',
                'runId' => '123',
                'projectId' => '123',
                'tokenId' => '123',
                '#tokenString' => 'KBC::XXX',
                'componentId' => 'my-component',
                'status' => 'processing',
                'desiredStatus' => 'processing',
                'branchType' => 'default',
                'result' => [],
            ])),
            new Response(200, ['Content-Type' => 'application/json'], self::jobResponseJson('123', ['x' => 1], 1)),
        ]);

        $container = [];
        $stack = HandlerStack::create($mock);
        $stack->push(Middleware::history($container));
        $client = $this->createClientWithInternalToken(options: ['handler' => $stack]);

        $client->patchJobResultAtomically('123', fn (array $current) => new GenericJobResult(['x' => 1]));

        self::assertIsArray($container);
        self::assertCount(2, $container);
        self::assertIsArray($container[1]);
        /** @var Request $patchRequest */
        $patchRequest = $container[1]['request'];
        self::assertSame(['0'], $patchRequest->getHeader('Result-Version'));
    }

    public function testPatchJobAtomicallySendsResultAndStatusUnderVersionLock(): void
    {
        $mock = new MockHandler([
            new Response(
                200,
                ['Content-Type' => 'application/json'],
                self::jobResponseJson('123', ['a' => 1], 3, rowVersion: 5),
            ),
            new Response(
                200,
                ['Content-Type' => 'application/json'],
                self::jobResponseJson('123', ['a' => 1, 'message' => 'boom'], 3, rowVersion: 6),
            ),
        ]);

        $container = [];
        $stack = HandlerStack::create($mock);
        $stack->push(Middleware::history($container));
        $client = $this->createClientWithInternalToken(options: ['handler' => $stack]);

        $result = $client->patchJobAtomically(
            '123',
            fn (array $current) => new GenericJobResult(['message' => 'boom']),
            JobInterface::STATUS_ERROR,
        );

        self::assertInstanceOf(Job::class, $result);
        self::assertIsArray($container);
        self::assertCount(2, $container);
        self::assertIsArray($container[1]);

        /** @var Request $patchRequest */
        $patchRequest = $container[1]['request'];
        self::assertSame('PATCH', $patchRequest->getMethod());
        // the whole-row optimistic lock uses PATCH /jobs/{id} and the Row-Version header
        self::assertSame('http://example.com/jobs/123', $patchRequest->getUri()->__toString());
        self::assertSame('5', $patchRequest->getHeader('Row-Version')[0]);
        self::assertSame([], $patchRequest->getHeader('Result-Version'));
        // result and status ride the same versioned job PATCH
        self::assertSame(
            json_encode(['result' => ['message' => 'boom'], 'status' => JobInterface::STATUS_ERROR]),
            $patchRequest->getBody()->getContents(),
        );
    }

    public function testPatchJobAtomicallyResultOnlyOmitsStatus(): void
    {
        $mock = new MockHandler([
            new Response(
                200,
                ['Content-Type' => 'application/json'],
                self::jobResponseJson('123', ['a' => 1], 3, rowVersion: 5),
            ),
            new Response(
                200,
                ['Content-Type' => 'application/json'],
                self::jobResponseJson('123', ['a' => 1, 'b' => 2], 3, rowVersion: 6),
            ),
        ]);

        $container = [];
        $stack = HandlerStack::create($mock);
        $stack->push(Middleware::history($container));
        $client = $this->createClientWithInternalToken(options: ['handler' => $stack]);

        $client->patchJobAtomically('123', fn (array $current) => new GenericJobResult(['b' => 2]));

        self::assertIsArray($container);
        self::assertCount(2, $container);
        self::assertIsArray($container[1]);

        /** @var Request $patchRequest */
        $patchRequest = $container[1]['request'];
        self::assertSame('http://example.com/jobs/123', $patchRequest->getUri()->__toString());
        self::assertSame('5', $patchRequest->getHeader('Row-Version')[0]);
        // no status key when none is passed
        self::assertSame('{"result":{"b":2}}', $patchRequest->getBody()->getContents());
    }

    public function testPatchJobAtomicallySendsMetricsInTheSameRequest(): void
    {
        $mock = new MockHandler([
            new Response(
                200,
                ['Content-Type' => 'application/json'],
                self::jobResponseJson('123', ['a' => 1], 3, rowVersion: 5),
            ),
            new Response(
                200,
                ['Content-Type' => 'application/json'],
                self::jobResponseJson('123', ['a' => 1, 'b' => 2], 3, rowVersion: 6),
            ),
        ]);

        $container = [];
        $stack = HandlerStack::create($mock);
        $stack->push(Middleware::history($container));
        $client = $this->createClientWithInternalToken(options: ['handler' => $stack]);

        $client->patchJobAtomically(
            '123',
            fn (array $current) => new GenericJobResult(['b' => 2]),
            JobInterface::STATUS_SUCCESS,
            (new JobMetrics())->setInputTablesBytesSum(10)->setOutputTablesBytesSum(20),
        );

        self::assertIsArray($container);
        self::assertCount(2, $container);
        self::assertIsArray($container[1]);

        /** @var Request $patchRequest */
        $patchRequest = $container[1]['request'];
        self::assertSame('5', $patchRequest->getHeader('Row-Version')[0]);
        self::assertSame(
            json_encode([
                'result' => ['b' => 2],
                'status' => JobInterface::STATUS_SUCCESS,
                'metrics' => [
                    'storage' => ['inputTablesBytesSum' => 10, 'outputTablesBytesSum' => 20],
                    'backend' => ['size' => null, 'containerSize' => null, 'context' => null],
                ],
            ]),
            $patchRequest->getBody()->getContents(),
        );
    }

    public function testPatchJobAtomicallyInvalidTransitionIsNotRetriedAndPropagates(): void
    {
        $mock = new MockHandler([
            new Response(
                200,
                ['Content-Type' => 'application/json'],
                self::jobResponseJson('123', ['a' => 1], 3, rowVersion: 5),
            ),
            // server rejects the transition on an already-terminal job
            new Response(400, ['Content-Type' => 'application/json'], (string) json_encode([
                'error' => 'Invalid status transition',
                'context' => ['stringCode' => StateTerminalException::STRING_CODE],
            ])),
        ]);

        $container = [];
        // bare HandlerStack: mirror production's flat stack (see single-409 test for rationale)
        $stack = new HandlerStack($mock);
        $stack->push(Middleware::history($container));
        $client = $this->createClientWithInternalToken(options: ['handler' => $stack]);

        try {
            $client->patchJobAtomically(
                '123',
                fn (array $current) => new GenericJobResult(['message' => 'late']),
                JobInterface::STATUS_SUCCESS,
            );
            self::fail('Expected StateTerminalException was not thrown.');
        } catch (ClientException $e) {
            // expected: an invalid transition is a terminal 4xx (not a version conflict), surfaced as
            // the typed StateTerminalException and not retried
            self::assertInstanceOf(StateTerminalException::class, $e);
        }

        // GET + the single failing PATCH; the invalid transition is NOT retried
        self::assertIsArray($container);
        self::assertCount(2, $container);
    }

    public function testPatchJobAtomicallyInvalidJobId(): void
    {
        $client = $this->createClientWithInternalToken();

        $this->expectException(ClientException::class);
        $this->expectExceptionMessage('Invalid job ID: "".');

        $client->patchJobAtomically(
            '',
            fn (array $current) => new GenericJobResult($current),
            JobInterface::STATUS_ERROR,
        );
    }

    public function testPatchJobAtomicallyWithoutResponseSendsVersionLockedPatchAndIgnoresResponseBody(): void
    {
        $mock = new MockHandler([
            new Response(
                200,
                ['Content-Type' => 'application/json'],
                self::jobResponseJson('123', ['a' => 1], 3, rowVersion: 5),
            ),
            // a body that does not parse as a job proves the response is not decoded
            new Response(200, ['Content-Type' => 'application/json'], 'not a job'),
        ]);

        $container = [];
        $stack = new HandlerStack($mock);
        $stack->push(Middleware::history($container));
        $client = $this->createClientWithInternalToken(options: ['handler' => $stack]);

        $client->patchJobAtomicallyWithoutResponse(
            '123',
            fn (array $current) => new GenericJobResult(['message' => 'boom']),
            JobInterface::STATUS_ERROR,
        );

        self::assertIsArray($container);
        self::assertCount(2, $container);
        self::assertIsArray($container[1]);

        /** @var Request $patchRequest */
        $patchRequest = $container[1]['request'];
        self::assertSame('PATCH', $patchRequest->getMethod());
        self::assertSame('http://example.com/jobs/123', $patchRequest->getUri()->__toString());
        self::assertSame('5', $patchRequest->getHeader('Row-Version')[0]);
        self::assertSame(
            json_encode(['result' => ['message' => 'boom'], 'status' => JobInterface::STATUS_ERROR]),
            $patchRequest->getBody()->getContents(),
        );
    }

    public function testPatchJobAtomicallyWithoutResponseRetriesConflictWithRefreshedRowVersion(): void
    {
        $mock = new MockHandler([
            new Response(
                200,
                ['Content-Type' => 'application/json'],
                self::jobResponseJson('123', ['a' => 1], 3, rowVersion: 5),
            ),
            new Response(409, ['Content-Type' => 'application/json'], (string) json_encode([
                'error' => 'Job "123" row version conflict',
            ])),
            new Response(
                200,
                ['Content-Type' => 'application/json'],
                self::jobResponseJson('123', ['a' => 2], 3, rowVersion: 6),
            ),
            new Response(200, ['Content-Type' => 'application/json'], 'not a job'),
        ]);

        $container = [];
        // bare HandlerStack: mirror production's flat stack (see single-409 test for rationale)
        $stack = new HandlerStack($mock);
        $stack->push(Middleware::history($container));
        $client = $this->createClientWithInternalToken(options: ['handler' => $stack]);

        $client->patchJobAtomicallyWithoutResponse(
            '123',
            function (array $current) {
                $current['b'] = 1;
                return new GenericJobResult($current);
            },
        );

        self::assertIsArray($container);
        self::assertCount(4, $container);
        self::assertIsArray($container[3]);

        /** @var Request $secondPatch */
        $secondPatch = $container[3]['request'];
        self::assertSame('6', $secondPatch->getHeader('Row-Version')[0]);
        self::assertSame(
            json_encode(['result' => ['a' => 2, 'b' => 1]]),
            $secondPatch->getBody()->getContents(),
        );
    }

    public function testPatchJobAtomicallyWithoutResponseThrowsWhenConflictRetriesAreExhausted(): void
    {
        $responses = [];
        for ($i = 0; $i < 5; $i++) {
            $responses[] = new Response(
                200,
                ['Content-Type' => 'application/json'],
                self::jobResponseJson('123', ['a' => $i], 3, rowVersion: $i + 1),
            );
            $responses[] = new Response(409, ['Content-Type' => 'application/json'], (string) json_encode([
                'error' => 'Job "123" row version conflict',
            ]));
        }

        $container = [];
        // bare HandlerStack: mirror production's flat stack (see single-409 test for rationale)
        $stack = new HandlerStack(new MockHandler($responses));
        $stack->push(Middleware::history($container));
        $client = $this->createClientWithInternalToken(options: ['handler' => $stack]);

        try {
            $client->patchJobAtomicallyWithoutResponse(
                '123',
                fn (array $current) => new GenericJobResult(['final' => true]),
            );
            self::fail('Expected ResultVersionConflictException was not thrown.');
        } catch (ResultVersionConflictException $e) {
            self::assertStringContainsString('row version conflict not resolved', $e->getMessage());
            self::assertSame(409, $e->getCode());
        }

        self::assertIsArray($container);
        self::assertCount(10, $container);
    }

    public function testPatchJobAtomicallyWithoutResponseInvalidTransitionIsNotRetriedAndPropagates(): void
    {
        $mock = new MockHandler([
            new Response(
                200,
                ['Content-Type' => 'application/json'],
                self::jobResponseJson('123', ['a' => 1], 3, rowVersion: 5),
            ),
            new Response(400, ['Content-Type' => 'application/json'], (string) json_encode([
                'error' => 'Invalid status transition',
                'context' => ['stringCode' => StateTerminalException::STRING_CODE],
            ])),
        ]);

        $container = [];
        // bare HandlerStack: mirror production's flat stack (see single-409 test for rationale)
        $stack = new HandlerStack($mock);
        $stack->push(Middleware::history($container));
        $client = $this->createClientWithInternalToken(options: ['handler' => $stack]);

        try {
            $client->patchJobAtomicallyWithoutResponse(
                '123',
                fn (array $current) => new GenericJobResult(['message' => 'late']),
                JobInterface::STATUS_SUCCESS,
            );
            self::fail('Expected StateTerminalException was not thrown.');
        } catch (ClientException $e) {
            self::assertInstanceOf(StateTerminalException::class, $e);
        }

        self::assertIsArray($container);
        self::assertCount(2, $container);
    }

    public function testPatchJobAtomicallyWithoutResponseInvalidJobId(): void
    {
        $client = $this->createClientWithInternalToken();

        $this->expectException(ClientException::class);
        $this->expectExceptionMessage('Invalid job ID: "".');

        $client->patchJobAtomicallyWithoutResponse('', fn (array $current) => new GenericJobResult($current));
    }
}
