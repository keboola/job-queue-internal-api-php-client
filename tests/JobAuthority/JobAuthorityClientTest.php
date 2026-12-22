<?php

declare(strict_types=1);

namespace Keboola\JobQueueInternalClient\Tests\JobAuthority;

use ArrayObject;
use GuzzleHttp\Handler\MockHandler;
use GuzzleHttp\HandlerStack;
use GuzzleHttp\Middleware;
use GuzzleHttp\Psr7\Response;
use Keboola\JobQueueInternalClient\JobAuthority\JobAuthorityClient;
use Keboola\JobQueueInternalClient\JobAuthority\JobAuthorityRefusedException;
use Keboola\JobQueueInternalClient\JobAuthority\JobAuthorityUnavailableException;
use PHPUnit\Framework\TestCase;
use Psr\Http\Message\RequestInterface;
use Psr\Log\NullLogger;

class JobAuthorityClientTest extends TestCase
{
    private string $tokenPath;
    /** @var ArrayObject<int, array> */
    private ArrayObject $history;

    private function request(int $index): RequestInterface
    {
        $request = $this->history[$index]['request'] ?? null;
        self::assertInstanceOf(RequestInterface::class, $request);

        return $request;
    }

    protected function setUp(): void
    {
        parent::setUp();
        $this->tokenPath = (string) tempnam(sys_get_temp_dir(), 'k8s-token');
        file_put_contents($this->tokenPath, "projected-token\n");
        $this->history = new ArrayObject();
    }

    protected function tearDown(): void
    {
        @unlink($this->tokenPath);
        parent::tearDown();
    }

    /**
     * @param list<Response|\Throwable> $responses
     */
    private function createClient(array $responses, int $maxRetries = 2): JobAuthorityClient
    {
        $stack = HandlerStack::create(new MockHandler($responses));
        $history = $this->history;
        $stack->push(Middleware::history($history));

        return new JobAuthorityClient(
            'http://connection.local',
            $this->tokenPath,
            new NullLogger(),
            1.0,
            1.0,
            $maxRetries,
            0,
            $stack,
        );
    }

    private static function json(int $status, array $body): Response
    {
        return new Response($status, ['Content-Type' => 'application/json'], (string) json_encode($body));
    }

    private static function refusal(int $status, string $code, ?string $reason = null): Response
    {
        $body = ['error' => 'Refused', 'code' => $code, 'status' => 'error'];
        if ($reason !== null) {
            $body['params'] = ['reason' => $reason];
        }

        return self::json($status, $body);
    }

    public function testWriteTopLevelSendsCredentialAsProofAndReadsProjectedToken(): void
    {
        $client = $this->createClient([self::json(200, ['authority' => true, 'id' => 42, 'tokenSource' => 'stored'])]);

        $result = $client->write(123, '1234567890', 'caller-credential', null, false, false);

        self::assertTrue($result->hasAuthority);
        self::assertSame(42, $result->id);
        self::assertSame('stored', $result->tokenSource);
        self::assertFalse($result->isMinted());
        $request = $this->request(0);
        self::assertSame('/manage/internal/auth-bridge/job-authorities', $request->getUri()->getPath());
        self::assertSame('Bearer projected-token', $request->getHeaderLine('X-Kubernetes-Authorization'));
        self::assertSame('Bearer caller-credential', $request->getHeaderLine('X-Subject-Token'));
        self::assertSame(
            [
                'projectId' => 123,
                'jobId' => '1234567890',
                'defaultBranchJob' => false,
                'forwardTokenStep' => false,
            ],
            json_decode((string) $request->getBody(), true),
        );
    }

    public function testWriteChildSendsParentAuthorityIdWithoutCredential(): void
    {
        $client = $this->createClient([self::json(200, ['authority' => true, 'id' => 43, 'tokenSource' => 'minted'])]);

        $result = $client->write(123, '1234567891', null, 42, false, true);

        self::assertTrue($result->isMinted());
        $request = $this->request(0);
        self::assertFalse($request->hasHeader('X-Subject-Token'));
        self::assertSame(
            [
                'projectId' => 123,
                'jobId' => '1234567891',
                'defaultBranchJob' => false,
                'forwardTokenStep' => true,
                'parentJobAuthorityId' => 42,
            ],
            json_decode((string) $request->getBody(), true),
        );
    }

    public function testWriteSendsTheBranchTypeOfTheJob(): void
    {
        $client = $this->createClient([
            self::json(200, ['authority' => true, 'id' => 44, 'tokenSource' => 'minted']),
            self::json(200, ['authority' => true, 'id' => 45, 'tokenSource' => 'minted']),
        ]);

        $client->write(123, '1234567892', 'caller-credential', null, true, false);
        $client->write(123, '1234567893', null, 44, true, false);

        foreach ([0, 1] as $index) {
            $body = json_decode((string) $this->request($index)->getBody(), true);
            self::assertIsArray($body);
            self::assertTrue($body['defaultBranchJob']);
        }
    }

    public function testWriteWithoutAuthorityForPlainToken(): void
    {
        $client = $this->createClient([
            self::json(200, ['authority' => false, 'id' => null, 'tokenSource' => null]),
        ]);

        $result = $client->write(123, '1', 'plain-storage-token', null, false, false);

        self::assertFalse($result->hasAuthority);
        self::assertNull($result->id);
        self::assertNull($result->tokenSource);
    }

    public function testWriteRequiresExactlyOneProof(): void
    {
        $client = $this->createClient([]);

        $this->expectException(JobAuthorityRefusedException::class);
        $client->write(123, '1', 'credential', 42, false, false);
    }

    public function testWriteRetriesA5xxAndSucceeds(): void
    {
        $client = $this->createClient([
            new Response(503),
            self::json(200, ['authority' => true, 'id' => 7, 'tokenSource' => 'stored']),
        ]);

        self::assertSame(7, $client->write(123, '1', 'credential', null, false, false)->id);
        self::assertCount(2, $this->history);
    }

    public function testWriteFailsAsUnavailableAfterTheRetriesAreSpent(): void
    {
        $client = $this->createClient([new Response(500), new Response(502), new Response(503)]);

        try {
            $client->write(123, '1', 'credential', null, false, false);
            self::fail('The write must fail.');
        } catch (JobAuthorityUnavailableException $e) {
            self::assertStringContainsString('503', $e->getMessage());
        }
        self::assertCount(3, $this->history);
    }

    public function testA4xxIsFinalAndNotRetried(): void
    {
        $client = $this->createClient([
            self::refusal(401, 'manage.jobAuthority.proofInvalid'),
            self::json(200, ['authority' => true, 'id' => 1, 'tokenSource' => 'stored']),
        ]);

        try {
            $client->write(123, '1', 'credential', null, false, false);
            self::fail('The write must be refused.');
        } catch (JobAuthorityRefusedException $e) {
            self::assertSame(401, $e->getCode());
            self::assertSame('manage.jobAuthority.proofInvalid', $e->errorCode);
        }
        self::assertCount(1, $this->history);
    }

    public function testMissingProjectedTokenFileIsUnavailable(): void
    {
        unlink($this->tokenPath);
        $client = $this->createClient([], 0);

        $this->expectException(JobAuthorityUnavailableException::class);
        $client->write(123, '1', 'credential', null, false, false);
    }

    /**
     * The token body of `TokenIssuanceResponse` in Connection for a job authority.
     */
    public function testMintSendsProjectAndAuthorityAndReadsTheToken(): void
    {
        $client = $this->createClient([self::json(200, [
            'mode' => 'token',
            'tokenId' => '777',
            'token' => 'job-token',
            'expires' => '2026-12-26T10:00:00+00:00',
            'privileged' => false,
            'created' => '2026-12-22T10:00:00+00:00',
        ])]);

        $token = $client->mintStorageToken(42, 123);

        self::assertSame('job-token', $token->getToken());
        self::assertSame('777', $token->tokenId);
        self::assertSame('2026-12-26T10:00:00+00:00', $token->expires->format(DATE_ATOM));
        self::assertFalse($token->privileged);
        self::assertStringNotContainsString('job-token', print_r($token, true));
        self::assertSame('/manage/internal/auth-bridge/mint-storage-token', $this->request(0)->getUri()->getPath());
        self::assertSame('Bearer projected-token', $this->request(0)->getHeaderLine('X-Kubernetes-Authorization'));
        self::assertSame(
            ['projectId' => 123, 'jobAuthorityId' => 42],
            json_decode((string) $this->request(0)->getBody(), true),
        );
    }

    /**
     * @return iterable<string, array{int, string, string|null}>
     */
    public function finalRefusals(): iterable
    {
        yield 'refused with a reason' => [403, 'manage.authBridge.mintRefused', 'principalNotGated'];
        yield 'refused without a reason' => [403, 'manage.authBridge.mintRefused', null];
        yield 'authority ended' => [409, 'manage.authBridge.authorityEnded', null];
    }

    /**
     * @dataProvider finalRefusals
     */
    public function testMintRefusalIsFinalAndCarriesTheReason(int $status, string $code, ?string $reason): void
    {
        $client = $this->createClient([self::refusal($status, $code, $reason), new Response(500)]);

        try {
            $client->mintStorageToken(42, 123);
            self::fail('The mint must be refused.');
        } catch (JobAuthorityRefusedException $e) {
            self::assertSame($status, $e->getCode());
            self::assertSame($code, $e->errorCode);
            self::assertSame($reason, $e->reason);
        }
        self::assertCount(1, $this->history);
    }

    public function testMintRetriesA5xx(): void
    {
        $client = $this->createClient([new Response(502), new Response(502), new Response(502)]);

        try {
            $client->mintStorageToken(42, 123);
            self::fail('The mint must fail.');
        } catch (JobAuthorityUnavailableException) {
            self::assertCount(3, $this->history);
        }
    }

    public function testEndAndPod(): void
    {
        $client = $this->createClient([new Response(204), new Response(204)]);

        $client->end(42, 123, 'finished');
        $client->registerPod(42, 123, 'pod-uid');

        self::assertSame(
            '/manage/internal/auth-bridge/job-authorities/42/end',
            $this->request(0)->getUri()->getPath(),
        );
        self::assertSame(
            ['projectId' => 123, 'reason' => 'finished'],
            json_decode((string) $this->request(0)->getBody(), true),
        );
        self::assertSame(
            ['projectId' => 123, 'podUid' => 'pod-uid'],
            json_decode((string) $this->request(1)->getBody(), true),
        );
    }

    public function testCreateIfConfiguredExistsOnlyWithAUrl(): void
    {
        $logger = new NullLogger();

        self::assertNull(JobAuthorityClient::createIfConfigured(null, null, $logger, 1.0, 1.0, 0, 0));
        self::assertNull(JobAuthorityClient::createIfConfigured('', null, $logger, 1.0, 1.0, 0, 0));
        self::assertInstanceOf(
            JobAuthorityClient::class,
            JobAuthorityClient::createIfConfigured(
                'http://connection.local',
                $this->tokenPath,
                $logger,
                1.0,
                1.0,
                0,
                0,
            ),
        );

        $this->expectException(JobAuthorityUnavailableException::class);
        $this->expectExceptionMessage('CONNECTION_K8S_TOKEN_PATH');
        JobAuthorityClient::createIfConfigured('http://connection.local', null, $logger, 1.0, 1.0, 0, 0);
    }

    public function testCreateIfEnabledIsNullWhenOffAndFailsWithTheNameWhenOnWithoutUrl(): void
    {
        self::assertNull(JobAuthorityClient::createIfEnabled(false, null, null, new NullLogger(), 1.0, 1.0, 0, 0));

        $this->expectException(JobAuthorityUnavailableException::class);
        $this->expectExceptionMessage('CONNECTION_INTERNAL_URL');
        JobAuthorityClient::createIfEnabled(true, null, $this->tokenPath, new NullLogger(), 1.0, 1.0, 0, 0);
    }
}
