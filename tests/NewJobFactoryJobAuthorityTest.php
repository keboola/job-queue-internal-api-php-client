<?php

declare(strict_types=1);

namespace Keboola\JobQueueInternalClient\Tests;

use ArrayObject;
use GuzzleHttp\Handler\MockHandler;
use GuzzleHttp\HandlerStack;
use GuzzleHttp\Middleware;
use GuzzleHttp\Psr7\Response;
use Keboola\JobQueueInternalClient\Exception\ClientException;
use Keboola\JobQueueInternalClient\Exception\JobHasNoStoredTokenException;
use Keboola\JobQueueInternalClient\JobAuthority\JobAuthorityClient;
use Keboola\JobQueueInternalClient\JobAuthority\JobAuthorityUnavailableException;
use Keboola\JobQueueInternalClient\JobFactory\JobInterface;
use Keboola\JobQueueInternalClient\JobFactory\JobObjectEncryptor;
use Keboola\JobQueueInternalClient\JobFactory\JobRuntimeResolver;
use Keboola\JobQueueInternalClient\JobFactory\JobType;
use Keboola\JobQueueInternalClient\NewJobFactory;
use Keboola\PermissionChecker\BranchType;
use Keboola\StorageApi\Client as StorageClient;
use Keboola\StorageApiBranch\ClientWrapper;
use Keboola\StorageApiBranch\Factory\StorageClientPlainFactory;
use Keboola\StorageApiBranch\StorageApiToken;
use PHPUnit\Framework\TestCase;
use Psr\Http\Message\RequestInterface;
use Psr\Log\NullLogger;
use RuntimeException;
use SensitiveParameter;

/**
 * The job authority write of a new job and what the job stores then; Storage and encryption are mocked.
 */
class NewJobFactoryJobAuthorityTest extends TestCase
{
    private const JOB_DATA = [
        '#tokenString' => 'exchanged-storage-token',
        'componentId' => 'keboola.component',
        'mode' => 'run',
    ];

    private string $tokenPath;
    /** @var ArrayObject<int, array> */
    private ArrayObject $history;

    protected function setUp(): void
    {
        parent::setUp();
        $this->tokenPath = (string) tempnam(sys_get_temp_dir(), 'k8s-token');
        file_put_contents($this->tokenPath, 'projected-token');
        $this->history = new ArrayObject();
    }

    protected function tearDown(): void
    {
        @unlink($this->tokenPath);
        parent::tearDown();
    }

    /**
     * @param list<Response>|null $responses null for the write switch off
     */
    private function createFactory(
        ?array $responses,
        bool $forwardTokenStep = false,
        string $executor = 'k8sContainers',
        string $type = 'standard',
    ): NewJobFactory {
        $token = $this->createMock(StorageApiToken::class);
        $token->method('getProjectId')->willReturn('123');
        $token->method('getTokenId')->willReturn('456');
        $token->method('getTokenInfo')->willReturn([]);
        $storageClient = $this->createMock(StorageClient::class);
        $storageClient->method('generateId')->willReturn('789');
        $clientWrapper = $this->createMock(ClientWrapper::class);
        $clientWrapper->method('getToken')->willReturn($token);
        $clientWrapper->method('getBasicClient')->willReturn($storageClient);
        $storageClientFactory = $this->createMock(StorageClientPlainFactory::class);
        $storageClientFactory->method('createClientWrapper')->willReturn($clientWrapper);

        $resolver = $this->createMock(JobRuntimeResolver::class);
        $resolver->method('resolveJobData')->willReturnCallback(
            fn(array $jobData) => [
                'branchType' => 'default',
                'branchId' => '1',
                'type' => $type,
                'executor' => $executor,
            ] + $jobData,
        );
        $resolver->method('hasForwardToken')->willReturn($forwardTokenStep);

        $encryptor = $this->createMock(JobObjectEncryptor::class);
        $encryptor->method('encrypt')->willReturnArgument(0);
        $encryptor->method('decrypt')->willReturnArgument(0);

        $authorityClient = null;
        if ($responses !== null) {
            $stack = HandlerStack::create(new MockHandler($responses));
            $history = $this->history;
            $stack->push(Middleware::history($history));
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

        return new NewJobFactory($storageClientFactory, $resolver, $encryptor, $authorityClient);
    }

    /**
     * The body of `JobAuthorityWriteResponse` in Connection.
     */
    private static function written(bool $authority, ?int $id, ?string $tokenSource): Response
    {
        return new Response(200, [], (string) json_encode([
            'authority' => $authority,
            'id' => $id,
            'tokenSource' => $tokenSource,
        ]));
    }

    private function request(): RequestInterface
    {
        $request = $this->history[0]['request'] ?? null;
        self::assertInstanceOf(RequestInterface::class, $request);

        return $request;
    }

    private static function assertStoresNoToken(JobInterface $job): void
    {
        self::assertArrayNotHasKey('#tokenString', $job->jsonSerialize());
        self::assertSame('', $job->getTokenString());
        try {
            $job->getTokenDecrypted();
            self::fail('A job with a minted token has no stored token.');
        } catch (JobHasNoStoredTokenException $e) {
            self::assertStringContainsString($job->getId(), $e->getMessage());
        }
    }

    private static function assertStoresTheToken(JobInterface $job): void
    {
        self::assertSame('exchanged-storage-token', $job->getTokenString());
        self::assertSame('exchanged-storage-token', $job->getTokenDecrypted());
    }

    public function testSwitchOffStoresTheTokenAndNoAuthority(): void
    {
        $job = $this->createFactory(null)->createNewJob(self::JOB_DATA, 'kbc_at_caller');

        self::assertSame('exchanged-storage-token', $job->getTokenString());
        self::assertArrayNotHasKey('jobAuthorityId', $job->jsonSerialize());
        self::assertArrayNotHasKey('tokenSource', $job->jsonSerialize());
    }

    public function testTheRawCredentialIsTheProofAndIsNotStored(): void
    {
        $job = $this->createFactory([self::written(true, 42, 'stored')])
            ->createNewJob(self::JOB_DATA, 'kbc_at_caller');

        self::assertSame('Bearer kbc_at_caller', $this->request()->getHeaderLine('X-Subject-Token'));
        self::assertSame(
            [
                'projectId' => 123,
                'jobId' => '789',
                'defaultBranchJob' => true,
                'forwardTokenStep' => false,
            ],
            json_decode((string) $this->request()->getBody(), true),
        );
        self::assertStringNotContainsString('kbc_at_caller', (string) json_encode($job->jsonSerialize()));
        self::assertSame(42, $job->getJobAuthorityId());
        self::assertSame('stored', $job->getTokenSource());
        self::assertStoresTheToken($job);
    }

    public function testTheStorageTokenIsTheProofOfAnyOtherCaller(): void
    {
        $job = $this->createFactory([self::written(true, 43, 'minted')], true)->createNewJob(self::JOB_DATA);

        self::assertSame('Bearer exchanged-storage-token', $this->request()->getHeaderLine('X-Subject-Token'));
        $body = json_decode((string) $this->request()->getBody(), true);
        self::assertIsArray($body);
        self::assertTrue($body['forwardTokenStep']);
        self::assertStoresNoToken($job);
    }

    public function testADindJobAsksForNoForwardTokenStep(): void
    {
        $job = $this->createFactory([self::written(true, 45, 'stored')], true, 'dind')
            ->createNewJob(self::JOB_DATA);

        $body = json_decode((string) $this->request()->getBody(), true);
        self::assertIsArray($body);
        self::assertFalse($body['forwardTokenStep']);
        self::assertStoresTheToken($job);
    }

    public function testAMintedJobCannotRunOnDind(): void
    {
        // the caller holds a token, so only the answer of the write tells that the job would store none
        $factory = $this->createFactory([self::written(true, 46, 'minted')], false, 'dind');

        $this->expectException(ClientException::class);
        $this->expectExceptionMessage('A job which stores no token cannot run on the "dind" executor.');
        $factory->createNewJob(self::JOB_DATA);
    }

    public function testAMintedContainerJobMayHaveTheDindExecutor(): void
    {
        $job = $this->createFactory(
            [self::written(true, 47, 'minted')],
            false,
            'dind',
            JobType::ORCHESTRATION_CONTAINER->value,
        )->createNewJob(self::JOB_DATA);

        self::assertStoresNoToken($job);
    }

    public function testAChildSendsTheParentAuthorityAndNoCredential(): void
    {
        $job = $this->createFactory([self::written(true, 44, 'stored')])
            ->createNewJob(self::JOB_DATA + ['parentJobAuthorityId' => 42]);

        self::assertFalse($this->request()->hasHeader('X-Subject-Token'));
        $body = json_decode((string) $this->request()->getBody(), true);
        self::assertIsArray($body);
        self::assertSame(42, $body['parentJobAuthorityId']);
        self::assertStoresTheToken($job);
    }

    public function testAPlainTokenHasNoAuthorityAndKeepsItsToken(): void
    {
        $job = $this->createFactory([self::written(false, null, null)])->createNewJob(self::JOB_DATA);

        self::assertNull($job->getJobAuthorityId());
        self::assertSame('exchanged-storage-token', $job->getTokenDecrypted());
    }

    public function testARefusedCallerWithAStoredTokenLeavesNoAuthorityAndNoTokenInTheTrace(): void
    {
        $factory = $this->createFactory([self::written(true, 42, 'stored')]);
        $ignoreArguments = (string) ini_get('zend.exception_ignore_args');
        ini_set('zend.exception_ignore_args', '0');

        try {
            $factory->createNewJob(
                self::JOB_DATA,
                authorize: static function (BranchType $branchType, #[SensitiveParameter] array $jobData): never {
                    throw new RuntimeException('Not allowed to run the job.');
                },
            );
            self::fail('The job must be refused.');
        } catch (RuntimeException $e) {
            self::assertSame('Not allowed to run the job.', $e->getMessage());
            // the frames of the factory only, the ones of the test runner hold its own data
            $frames = array_filter(
                $e->getTrace(),
                fn(array $frame) => str_starts_with($frame['class'] ?? '', 'Keboola\\JobQueueInternalClient\\New'),
            );
            self::assertNotEmpty($frames);
            self::assertStringNotContainsString(
                self::JOB_DATA['#tokenString'],
                print_r(array_column($frames, 'args'), true),
            );
        } finally {
            ini_set('zend.exception_ignore_args', $ignoreArguments);
        }
        self::assertCount(0, $this->history);
    }

    public function testTheCreationFailsWhenTheAuthorityCannotBeWritten(): void
    {
        $factory = $this->createFactory([new Response(503)]);

        $this->expectException(JobAuthorityUnavailableException::class);
        $factory->createNewJob(self::JOB_DATA);
    }
}
