<?php

declare(strict_types=1);

namespace Keboola\JobQueueInternalClient\Tests;

use ArrayObject;
use Closure;
use GuzzleHttp\Exception\ConnectException;
use GuzzleHttp\Handler\MockHandler;
use GuzzleHttp\HandlerStack;
use GuzzleHttp\Promise\FulfilledPromise;
use GuzzleHttp\Psr7\Response;
use Keboola\JobQueueInternalClient\Client;
use Keboola\JobQueueInternalClient\Exception\ClientException;
use Keboola\JobQueueInternalClient\Exception\JobHasNoStoredTokenException;
use Keboola\JobQueueInternalClient\ExistingJobFactory;
use Keboola\JobQueueInternalClient\JobAuthority\JobAuthorityClient;
use Keboola\JobQueueInternalClient\JobAuthority\JobAuthorityUnavailableException;
use Keboola\JobQueueInternalClient\JobFactory\JobObjectEncryptor;
use Keboola\JobQueueInternalClient\JobFactory\JobRuntimeResolver;
use Keboola\JobQueueInternalClient\JobFactory\JobStorageClientFactoryProvider;
use Keboola\JobQueueInternalClient\JobFactory\PlainJobInterface;
use Keboola\JobQueueInternalClient\NewJobFactory;
use Keboola\JobQueueInternalClient\Orchestration\OrchestrationJobMatcher;
use Keboola\PermissionChecker\BranchType;
use Keboola\StorageApi\ClientException as StorageClientException;
use Keboola\StorageApiBranch\Factory\AuthType;
use Keboola\StorageApiBranch\Factory\ClientOptions;
use Keboola\StorageApiBranch\Factory\StorageClientPlainFactory;
use Keboola\StorageApiBranch\StorageApiToken;
use PHPUnit\Framework\TestCase;
use Psr\Http\Client\ClientExceptionInterface;
use Psr\Http\Message\RequestInterface;
use Psr\Log\NullLogger;
use ReflectionFunction;
use RuntimeException;
use Throwable;

/**
 * A job created and read with a Storage client factory instead of a stored token. Storage answers from a middleware of
 * the factory options, so a request which does not go through them fails.
 */
class JobWithoutStoredTokenTest extends TestCase
{
    private const CREDENTIAL = 'kbc_txn_credential-of-the-caller';
    private const JOB_DATA = [
        'componentId' => 'keboola.component',
        'configId' => 'config-1',
        'mode' => 'run',
        'executor' => 'k8sContainers',
    ];

    private string $tokenPath;
    /** @var ArrayObject<int, RequestInterface> */
    private ArrayObject $storageRequests;
    /** @var ArrayObject<int, RequestInterface> */
    private ArrayObject $authorityRequests;

    protected function setUp(): void
    {
        parent::setUp();
        // what a PHP without the setting records, and what an error reporter can dump
        ini_set('zend.exception_ignore_args', '0');
        $this->tokenPath = (string) tempnam(sys_get_temp_dir(), 'k8s-token');
        file_put_contents($this->tokenPath, 'projected-token');
        $this->storageRequests = new ArrayObject();
        $this->authorityRequests = new ArrayObject();
    }

    protected function tearDown(): void
    {
        @unlink($this->tokenPath);
        parent::tearDown();
    }

    /**
     * @param list<string> $features
     */
    private function jobStorageClientFactory(array $features = []): StorageClientPlainFactory
    {
        $requests = $this->storageRequests;
        $middleware = static fn(callable $handler): callable => static function (
            RequestInterface $request,
        ) use (
            $requests,
            $features,
        ): FulfilledPromise {
            $requests->append($request);
            $path = $request->getUri()->getPath();
            $body = match (true) {
                str_ends_with($path, '/tokens/verify') => [
                    'id' => '456',
                    'description' => 'app account',
                    'owner' => ['id' => 123, 'name' => 'project', 'features' => $features],
                ],
                str_ends_with($path, '/tickets') => ['id' => '789'],
                str_ends_with($path, '/dev-branches/2') => ['id' => 2, 'name' => 'Dev', 'isDefault' => false],
                str_contains($path, '/dev-branches') => [
                    ['id' => 1, 'name' => 'Main', 'isDefault' => true],
                    ['id' => 2, 'name' => 'Dev', 'isDefault' => false],
                ],
                str_contains($path, '/configs/') => ['id' => 'config-1', 'configuration' => []],
                default => [
                    'id' => 'keboola.component',
                    'type' => 'extractor',
                    'data' => ['definition' => ['type' => 'aws-ecr', 'uri' => 'component', 'tag' => '1.0.0']],
                ],
            };

            return new FulfilledPromise(
                new Response(200, ['Content-Type' => 'application/json'], (string) json_encode($body)),
            );
        };

        return $this->storageClientFactoryWith($middleware);
    }

    private function storageClientFactoryWith(Closure $middleware): StorageClientPlainFactory
    {
        $options = new class ($middleware) extends ClientOptions {
            public function __construct(private readonly Closure $middleware)
            {
                parent::__construct(
                    url: 'http://storage.local',
                    token: 'kbc_txn_credential-of-the-caller',
                    backoffMaxTries: 0,
                    authType: AuthType::BEARER,
                );
            }

            public function getClientConstructOptions(): array
            {
                return parent::getClientConstructOptions() + ['middlewares' => [$this->middleware]];
            }
        };

        return new StorageClientPlainFactory($options);
    }

    /**
     * The factory of the service, which a job with its own factory must not use.
     */
    private function serviceStorageClientFactory(): StorageClientPlainFactory
    {
        $factory = $this->createMock(StorageClientPlainFactory::class);
        $factory->expects(self::never())->method('createClientWrapper');

        return $factory;
    }

    private function encryptor(): JobObjectEncryptor
    {
        $encryptor = $this->createMock(JobObjectEncryptor::class);
        $encryptor->method('encrypt')->willReturnArgument(0);
        $encryptor->method('decrypt')->willReturnArgument(0);

        return $encryptor;
    }

    /**
     * @param array{bool, int|null, string|null}|null $written answer of the authority write; null for the switch off
     */
    private function createFactory(?array $written): NewJobFactory
    {
        $authorityClient = null;
        if ($written !== null) {
            [$authority, $id, $tokenSource] = $written;
            $stack = HandlerStack::create(new MockHandler([new Response(200, [], (string) json_encode([
                'authority' => $authority,
                'id' => $id,
                'tokenSource' => $tokenSource,
            ]))]));
            $requests = $this->authorityRequests;
            $stack->push(static fn(callable $handler): callable => static function (
                RequestInterface $request,
                array $options,
            ) use (
                $handler,
                $requests,
            ) {
                $requests->append($request);

                return $handler($request, $options);
            });
            $authorityClient = new JobAuthorityClient(
                'http://connection.local',
                $this->tokenPath,
                new NullLogger(),
                1.0,
                1.0,
                0,
                0,
                $stack,
            );
        }

        return new NewJobFactory(
            $this->serviceStorageClientFactory(),
            new JobRuntimeResolver($this->serviceStorageClientFactory()),
            $this->encryptor(),
            $authorityClient,
        );
    }

    private function assertEveryStorageRequestCarriesTheCredential(): void
    {
        self::assertGreaterThan(0, count($this->storageRequests));
        foreach ($this->storageRequests as $request) {
            self::assertSame('Bearer ' . self::CREDENTIAL, $request->getHeaderLine('Authorization'));
            self::assertFalse($request->hasHeader('X-StorageApi-Token'));
        }
    }

    public function testAMintedJobIsCreatedAndReadWithTheCredentialAndStoresNone(): void
    {
        $job = $this->createFactory([true, 42, 'minted'])
            ->createNewJob(self::JOB_DATA, self::CREDENTIAL, $this->jobStorageClientFactory());

        self::assertSame(
            'Bearer ' . self::CREDENTIAL,
            $this->authorityRequests[0]?->getHeaderLine('X-Subject-Token'),
        );
        self::assertSame(42, $job->getJobAuthorityId());
        self::assertSame('minted', $job->getTokenSource());
        self::assertSame('456', $job->getTokenId());
        self::assertArrayNotHasKey('#tokenString', $job->jsonSerialize());
        self::assertStringNotContainsString(self::CREDENTIAL, (string) json_encode($job->jsonSerialize()));

        $requests = count($this->storageRequests);
        self::assertSame('keboola.component', $job->getComponentSpecification()->getId());
        self::assertSame('config-1', $job->getComponentConfiguration()['id']);
        self::assertSame([], $job->getProjectFeatures());
        self::assertGreaterThan($requests, count($this->storageRequests));
        $this->assertEveryStorageRequestCarriesTheCredential();

        $this->expectException(JobHasNoStoredTokenException::class);
        $job->getTokenDecrypted();
    }

    public function testAMintedJobHasNoPrivilegedToken(): void
    {
        $job = $this->createFactory([true, 42, 'minted'])->createNewJob(
            self::JOB_DATA,
            self::CREDENTIAL,
            $this->jobStorageClientFactory(['protected-default-branch']),
        );
        $requests = count($this->storageRequests);

        try {
            $job->getExecutionTokenDecrypted('application-token');
            self::fail('A minted job has no execution token.');
        } catch (JobHasNoStoredTokenException) {
            self::assertCount($requests, $this->storageRequests);
        }
    }

    public function testAChildNeedsTheParentAuthorityInsteadOfASubjectToken(): void
    {
        $job = $this->createFactory([true, 43, 'minted'])->createNewJob(
            self::JOB_DATA + ['parentJobAuthorityId' => 42],
            null,
            $this->jobStorageClientFactory(),
        );

        self::assertFalse($this->authorityRequests[0]?->hasHeader('X-Subject-Token'));
        self::assertSame('minted', $job->getTokenSource());
        self::assertArrayNotHasKey('#tokenString', $job->jsonSerialize());
    }

    /**
     * @return iterable<string, array{
     *     array{bool, int|null, string|null}|null, array<string, mixed>, string|null, string
     * }>
     */
    public static function refusedJobs(): iterable
    {
        yield 'the authority stores its token' => [
            [true, 42, 'stored'], [], self::CREDENTIAL, 'needs a stored token',
        ];
        yield 'no authority' => [
            [false, null, null], [], self::CREDENTIAL, 'needs a stored token',
        ];
        yield 'authority switched off' => [
            null, [], self::CREDENTIAL, 'which is switched off',
        ];
        yield 'DIND executor' => [
            [true, 42, 'minted'], ['executor' => 'dind'], self::CREDENTIAL, '"dind" executor',
        ];
        yield 'no proof' => [
            [true, 42, 'minted'], [], null, 'needs a subject token or a parent job authority',
        ];
        yield 'a token as well' => [
            [true, 42, 'minted'], ['#tokenString' => 'storage-token'], self::CREDENTIAL, 'Provide either',
        ];
    }

    /**
     * @dataProvider refusedJobs
     * @param array{bool, int|null, string|null}|null $written
     * @param array<string, mixed> $jobData
     */
    public function testAJobWithoutATokenIsRefused(
        ?array $written,
        array $jobData,
        ?string $subjectToken,
        string $message,
    ): void {
        try {
            $this->createFactory($written)->createNewJob(
                $jobData + self::JOB_DATA,
                $subjectToken,
                $this->jobStorageClientFactory(),
            );
            self::fail('The job must be refused.');
        } catch (ClientException $e) {
            self::assertStringContainsString($message, $e->getMessage());
            self::assertStringNotContainsString(self::CREDENTIAL, $e->getMessage());
        }
    }

    public function testAContainerJobRunsNoComponentSoDindIsAccepted(): void
    {
        $job = $this->createFactory([true, 42, 'minted'])->createNewJob(
            ['executor' => 'dind', 'type' => 'container'] + self::JOB_DATA,
            self::CREDENTIAL,
            $this->jobStorageClientFactory(),
        );

        self::assertSame('minted', $job->getTokenSource());
    }

    /**
     * Storage which cannot be reached; the error holds the request and so the credential.
     */
    private function unreachableStorageClientFactory(?Throwable $error = null): StorageClientPlainFactory
    {
        return $this->storageClientFactoryWith(
            static fn(callable $handler): callable => static function (RequestInterface $request) use ($error): never {
                throw $error ?? new ConnectException('Storage is not reachable.', $request);
            },
        );
    }

    /**
     * @param class-string<Throwable> $class
     */
    private static function assertHoldsNoRequest(Closure $call, string $class, string $message): void
    {
        try {
            $call();
            self::fail('The call must fail.');
        } catch (Throwable $e) {
            self::assertSame($class, $e::class);
            self::assertStringContainsString($message, $e->getMessage());
            for ($cause = $e; $cause !== null; $cause = $cause->getPrevious()) {
                self::assertNotInstanceOf(ClientExceptionInterface::class, $cause);
                foreach ($cause->getTrace() as $frame) {
                    // the frames of the library only, the arguments of the test itself hold the credential
                    $class = $frame['class'] ?? '';
                    $isLibrary = str_starts_with($class, 'Keboola\\JobQueueInternalClient\\')
                        && !str_contains($class, '\\Tests\\');
                    if ($isLibrary) {
                        self::assertHoldsNoCredential($frame['args'] ?? [], $class . '::' . $frame['function']);
                    }
                }
            }
        }
    }

    private static function assertHoldsNoCredential(mixed $value, string $where, int $depth = 0): void
    {
        self::assertNotInstanceOf(RequestInterface::class, $value, $where);
        self::assertNotInstanceOf(ClientExceptionInterface::class, $value, $where);
        if (is_string($value)) {
            self::assertStringNotContainsString(self::CREDENTIAL, $value, $where);
        }
        if ($value instanceof StorageApiToken) {
            self::assertNotSame(self::CREDENTIAL, $value->getTokenValue(), $where);
        }
        if ($value instanceof StorageClientPlainFactory) {
            self::assertNotSame(self::CREDENTIAL, $value->getClientOptionsReadOnly()->getToken(), $where);
        }
        if ($depth < 3) {
            $inner = match (true) {
                is_array($value) => $value,
                $value instanceof Closure => (new ReflectionFunction($value))->getStaticVariables(),
                default => [],
            };
            foreach ($inner as $item) {
                self::assertHoldsNoCredential($item, $where, $depth + 1);
            }
        }
    }

    public function testAnHttpErrorOfTheCreationHoldsNoRequest(): void
    {
        $factory = $this->createFactory([true, 42, 'minted']);
        $storage = $this->unreachableStorageClientFactory();

        self::assertHoldsNoRequest(
            fn() => $factory->createNewJob(self::JOB_DATA, self::CREDENTIAL, $storage),
            RuntimeException::class,
            'Storage is not reachable.',
        );
    }

    public function testAnHttpErrorOfAMintedJobReadHoldsNoRequest(): void
    {
        $data = $this->createFactory([true, 42, 'minted'])
            ->createNewJob(self::JOB_DATA, self::CREDENTIAL, $this->jobStorageClientFactory())
            ->jsonSerialize();
        foreach (self::storageFailures() as [$response, $class, $message]) {
            $provider = $this->createMock(JobStorageClientFactoryProvider::class);
            $provider->method('getStorageClientFactory')->willReturn($response === null
                ? $this->unreachableStorageClientFactory()
                : $this->refusingStorageClientFactory($response));
            $job = (new ExistingJobFactory($this->serviceStorageClientFactory(), $this->encryptor(), $provider))
                ->loadFromExistingJobData($data);

            // a refusal of the specification read is wrapped in the error of the job client
            $wrapped = $response === null ? $class : ClientException::class;
            self::assertHoldsNoRequest(fn() => $job->getComponentSpecification(), $wrapped, $message);
            self::assertHoldsNoRequest(fn() => $job->getComponentConfiguration(), $class, $message);
            self::assertHoldsNoRequest(fn() => $job->getProjectFeatures(), $class, $message);
        }
    }

    /**
     * @return list<array{Response|null, class-string<Throwable>, string}>
     */
    private static function storageFailures(): array
    {
        return [
            [null, RuntimeException::class, 'Storage is not reachable.'],
            [
                new Response(403, ['Content-Type' => 'application/json'], '{"error":"Access denied."}'),
                StorageClientException::class,
                'Access denied.',
            ],
        ];
    }

    private function refusingStorageClientFactory(Response $response): StorageClientPlainFactory
    {
        return $this->storageClientFactoryWith(
            static fn(callable $handler): callable => static fn() => new FulfilledPromise($response),
        );
    }

    public function testAnErrorOfTheCredentialItselfReachesTheCaller(): void
    {
        $error = new RuntimeException('The assertion cannot be renewed.');

        $this->expectExceptionObject($error);
        $this->createFactory([true, 42, 'minted'])
            ->createNewJob(self::JOB_DATA, self::CREDENTIAL, $this->unreachableStorageClientFactory($error));
    }

    public function testTheOrchestrationMatcherReadsWithTheFactory(): void
    {
        $orchestration = $this->createFactory([true, 42, 'minted'])->createNewJob(
            ['componentId' => 'keboola.orchestrator'] + self::JOB_DATA,
            self::CREDENTIAL,
            $this->jobStorageClientFactory(),
        );
        $this->storageRequests->exchangeArray([]);
        $internalClient = $this->createMock(Client::class);
        $internalClient->method('getJob')->willReturn($orchestration);
        $internalClient->method('listJobs')->willReturn([]);
        $matcher = new OrchestrationJobMatcher($internalClient, $this->serviceStorageClientFactory());

        try {
            $matcher->matchTaskJobsForOrchestrationJob(
                '789',
                null,
                projectId: '123',
                jobStorageClientFactory: $this->jobStorageClientFactory(),
            );
            self::fail('The fake configuration has no tasks.');
        } catch (ClientException $e) {
            self::assertStringContainsString('tasks must be an array', $e->getMessage());
        }
        $this->assertEveryStorageRequestCarriesTheCredential();
    }

    public function testARefusedCallerLeavesNoAuthorityBehind(): void
    {
        $factory = $this->createFactory([true, 42, 'minted']);

        try {
            $factory->createNewJob(
                self::JOB_DATA,
                self::CREDENTIAL,
                $this->jobStorageClientFactory(),
                function (BranchType $branchType, array $jobData): void {
                    self::assertSame(BranchType::DEFAULT, $branchType);
                    self::assertSame('keboola.component', $jobData['componentId']);
                    throw new RuntimeException('Not allowed to run the job.');
                },
            );
            self::fail('The job must be refused.');
        } catch (RuntimeException $e) {
            self::assertSame('Not allowed to run the job.', $e->getMessage());
        }
        self::assertCount(0, $this->authorityRequests);
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function shortLivedCredentials(): iterable
    {
        $podToken = 'e30.' . rtrim(base64_encode('{"sub":"system:serviceaccount:apps:app-1"}'), '=') . '.signature';
        // a payload whose base64url form differs from base64
        $urlSafePayload = rtrim(strtr(base64_encode(
            '{"sub":"system:serviceaccount:apps:app-1","n":"~~~???>>>"}',
        ), '+/', '-_'), '=');

        yield 'assertion' => [self::CREDENTIAL];
        yield 'pod token' => [$podToken];
        yield 'pod token in base64url' => ['e30.' . $urlSafePayload . '.signature'];
        yield 'a list of pod tokens' => [$podToken . ',' . $podToken];
        yield 'a pod token after another credential' => ['kbc_pat_a.b, ' . $podToken];
        yield 'a pod token with something appended' => [$podToken . '.more'];
        yield 'an assertion after another credential' => ['storage-token,' . self::CREDENTIAL];
    }

    /**
     * @dataProvider shortLivedCredentials
     */
    public function testAShortLivedCredentialIsNeverStored(string $credential): void
    {
        $factory = $this->createFactory([true, 42, 'stored']);

        try {
            $factory->createNewJob(['#tokenString' => $credential] + self::JOB_DATA);
            self::fail('The job must be refused.');
        } catch (ClientException $e) {
            self::assertStringContainsString('never stored in a job', $e->getMessage());
            self::assertStringNotContainsString($credential, $e->getMessage());
        }
        self::assertCount(0, $this->authorityRequests);
    }

    public function testAnErrorOfTheFactoryPathHoldsNoCredentialInItsTrace(): void
    {
        $factory = $this->createFactory([true, 42, 'stored']);
        $storage = $this->jobStorageClientFactory();

        // an error which is not replaced, its trace goes through the whole creation
        self::assertHoldsNoRequest(
            fn() => $factory->createNewJob(self::JOB_DATA, self::CREDENTIAL, $storage),
            ClientException::class,
            'needs a stored token',
        );
    }

    public function testATransportErrorOfTheAuthorityWriteChainsNothing(): void
    {
        $handler = HandlerStack::create(static function (RequestInterface $request): never {
            throw new ConnectException('Connection is down.', $request);
        });
        $client = new JobAuthorityClient(
            'http://connection.local',
            $this->tokenPath,
            new NullLogger(),
            1.0,
            1.0,
            0,
            0,
            $handler,
        );

        try {
            $client->write(123, '789', self::CREDENTIAL, null, true, false);
            self::fail('The write must fail.');
        } catch (JobAuthorityUnavailableException $e) {
            self::assertStringContainsString('Connection is down.', $e->getMessage());
            self::assertNull($e->getPrevious());
        }
    }

    public function testAnElasticJobKeepsItsTokenSource(): void
    {
        $data = $this->createFactory([true, 42, 'minted'])
            ->createNewJob(self::JOB_DATA, self::CREDENTIAL, $this->jobStorageClientFactory())
            ->jsonSerialize();
        $job = (new ExistingJobFactory($this->serviceStorageClientFactory(), $this->encryptor()))
            ->loadFromElasticJobData($data);

        self::assertSame('minted', $job->getTokenSource());
        self::assertSame(42, $job->getJobAuthorityId());
        $this->expectException(JobHasNoStoredTokenException::class);
        $job->getTokenDecrypted();
    }

    /**
     * @return iterable<string, array{string|null, bool, non-empty-string|null, string}>
     */
    public static function refusedMatches(): iterable
    {
        yield 'a token and a factory' => ['storage-token', true, '123', 'Provide either'];
        yield 'neither' => [null, false, '123', 'Provide either'];
    }

    /**
     * @dataProvider refusedMatches
     * @param non-empty-string|null $projectId
     */
    public function testTheOrchestrationMatcherRefuses(
        ?string $token,
        bool $withFactory,
        ?string $projectId,
        string $message,
    ): void {
        $internalClient = $this->createMock(Client::class);
        $internalClient->expects(self::never())->method('getJob');

        $this->expectException(ClientException::class);
        $this->expectExceptionMessage($message);
        (new OrchestrationJobMatcher($internalClient, $this->serviceStorageClientFactory()))
            ->matchTaskJobsForOrchestrationJob(
                '789',
                $token,
                projectId: $projectId,
                jobStorageClientFactory: $withFactory ? $this->jobStorageClientFactory() : null,
            );
    }

    /**
     * @return iterable<string, array{string, non-empty-string|null}>
     */
    public static function foreignJobs(): iterable
    {
        yield 'no project given' => ['999', null];
        yield 'the project of the job given' => ['999', '999'];
        yield 'another project given' => ['123', '999'];
    }

    /**
     * @dataProvider foreignJobs
     * @param non-empty-string|null $projectId
     */
    public function testTheOrchestrationMatcherHidesAJobOfAnotherProject(
        string $jobProjectId,
        ?string $projectId,
    ): void {
        $job = $this->createMock(PlainJobInterface::class);
        $job->method('getProjectId')->willReturn($jobProjectId);
        $internalClient = $this->createMock(Client::class);
        $internalClient->method('getJob')->willReturn($job);
        $internalClient->expects(self::never())->method('listJobs');
        $matcher = new OrchestrationJobMatcher($internalClient, $this->serviceStorageClientFactory());

        $this->expectException(ClientException::class);
        $this->expectExceptionMessage('Job "789" not found');
        $matcher->matchTaskJobsForOrchestrationJob(
            '789',
            null,
            projectId: $projectId,
            jobStorageClientFactory: $this->jobStorageClientFactory(),
        );
    }

    public function testAnHttpErrorOfTheOrchestrationMatcherHoldsNoRequest(): void
    {
        $orchestration = $this->createFactory([true, 42, 'minted'])->createNewJob(
            ['componentId' => 'keboola.orchestrator'] + self::JOB_DATA,
            self::CREDENTIAL,
            $this->jobStorageClientFactory(),
        );
        $internalClient = $this->createMock(Client::class);
        $internalClient->method('getJob')->willReturn($orchestration);
        $internalClient->method('listJobs')->willReturn([]);
        $matcher = new OrchestrationJobMatcher($internalClient, $this->serviceStorageClientFactory());
        $storage = $this->unreachableStorageClientFactory();

        self::assertHoldsNoRequest(
            fn() => $matcher->matchTaskJobsForOrchestrationJob(
                '789',
                null,
                projectId: '123',
                jobStorageClientFactory: $storage,
            ),
            RuntimeException::class,
            'Storage is not reachable.',
        );
    }

    public function testAJobOnADevelopmentBranchIsReadInThatBranch(): void
    {
        $job = $this->createFactory([true, 42, 'minted'])->createNewJob(
            ['branchId' => '2'] + self::JOB_DATA,
            self::CREDENTIAL,
            $this->jobStorageClientFactory(),
        );
        self::assertSame('2', $job->getBranchId());
        $this->storageRequests->exchangeArray([]);

        $job->getComponentConfiguration();

        $paths = array_map(
            fn(RequestInterface $request) => $request->getUri()->getPath(),
            $this->storageRequests->getArrayCopy(),
        );
        self::assertNotEmpty(array_filter($paths, fn(string $path) => str_contains($path, '/branch/2/')));
        self::assertEmpty(array_filter($paths, fn(string $path) => str_contains($path, '/branch/1/')));
    }

    public function testAnExistingMintedJobAsksTheProvider(): void
    {
        $data = $this->createFactory([true, 42, 'minted'])
            ->createNewJob(self::JOB_DATA, self::CREDENTIAL, $this->jobStorageClientFactory())
            ->jsonSerialize();
        $this->storageRequests->exchangeArray([]);

        $provider = $this->createMock(JobStorageClientFactoryProvider::class);
        $provider->expects(self::exactly(3))
            ->method('getStorageClientFactory')
            ->with(self::callback(fn(PlainJobInterface $job) => $job->getId() === '789'))
            ->willReturn($this->jobStorageClientFactory());
        $job = (new ExistingJobFactory($this->serviceStorageClientFactory(), $this->encryptor(), $provider))
            ->loadFromExistingJobData($data);

        $job->getComponentSpecification();
        $job->getComponentConfiguration();
        $job->getProjectFeatures();

        $this->assertEveryStorageRequestCarriesTheCredential();
    }

    public function testAnExistingMintedJobWithoutAProviderHasNoStorageAccess(): void
    {
        $data = $this->createFactory([true, 42, 'minted'])
            ->createNewJob(self::JOB_DATA, self::CREDENTIAL, $this->jobStorageClientFactory())
            ->jsonSerialize();
        $job = (new ExistingJobFactory($this->serviceStorageClientFactory(), $this->encryptor()))
            ->loadFromExistingJobData($data);

        $this->expectException(JobHasNoStoredTokenException::class);
        $job->getComponentSpecification();
    }
}
