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

    public function testWriteTopLevelSendsCredentialAsProofAndReadsProjectedToken(): void
    {
        $client = $this->createClient([self::json(200, ['authority' => true, 'id' => 42, 'tokenSource' => 'stored'])]);

        $result = $client->write(123, '1234567890', 'caller-credential', null, false);

        self::assertTrue($result->hasAuthority);
        self::assertSame(42, $result->id);
        self::assertSame('stored', $result->tokenSource);
        self::assertFalse($result->isMinted());
        $request = $this->request(0);
        self::assertSame('/manage/internal/auth-bridge/job-authorities', $request->getUri()->getPath());
        self::assertSame('Bearer projected-token', $request->getHeaderLine('X-Kubernetes-Authorization'));
        self::assertSame('Bearer caller-credential', $request->getHeaderLine('X-Subject-Token'));
        self::assertSame(
            ['projectId' => 123, 'jobId' => '1234567890', 'defaultBranchJob' => false],
            json_decode((string) $request->getBody(), true),
        );
    }

    public function testWriteChildSendsParentAuthorityIdWithoutCredential(): void
    {
        $client = $this->createClient([self::json(200, ['authority' => true, 'id' => 43, 'tokenSource' => 'minted'])]);

        $result = $client->write(123, '1234567891', null, 42, false);

        self::assertTrue($result->isMinted());
        $request = $this->request(0);
        self::assertFalse($request->hasHeader('X-Subject-Token'));
        self::assertSame(
            ['projectId' => 123, 'jobId' => '1234567891', 'defaultBranchJob' => false, 'parentJobAuthorityId' => 42],
            json_decode((string) $request->getBody(), true),
        );
    }

    public function testWriteSendsTheBranchTypeOfTheJob(): void
    {
        $client = $this->createClient([
            self::json(200, ['authority' => true, 'id' => 44, 'tokenSource' => 'minted']),
            self::json(200, ['authority' => true, 'id' => 45, 'tokenSource' => 'minted']),
        ]);

        $client->write(123, '1234567892', 'caller-credential', null, true);
        $client->write(123, '1234567893', null, 44, true);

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

        $result = $client->write(123, '1', 'plain-storage-token', null, false);

        self::assertFalse($result->hasAuthority);
        self::assertNull($result->id);
        self::assertNull($result->tokenSource);
    }

    public function testWriteRequiresExactlyOneProof(): void
    {
        $client = $this->createClient([]);

        $this->expectException(JobAuthorityRefusedException::class);
        $client->write(123, '1', 'credential', 42, false);
    }

    public function testWriteRetriesA5xxAndSucceeds(): void
    {
        $client = $this->createClient([
            new Response(503),
            self::json(200, ['authority' => true, 'id' => 7, 'tokenSource' => 'stored']),
        ]);

        self::assertSame(7, $client->write(123, '1', 'credential', null, false)->id);
        self::assertCount(2, $this->history);
    }

    public function testWriteFailsAsUnavailableAfterTheRetriesAreSpent(): void
    {
        $client = $this->createClient([new Response(500), new Response(502), new Response(503)]);

        try {
            $client->write(123, '1', 'credential', null, false);
            self::fail('The write must fail.');
        } catch (JobAuthorityUnavailableException $e) {
            self::assertStringContainsString('503', $e->getMessage());
        }
        self::assertCount(3, $this->history);
    }

    public function testA4xxIsFinalAndNotRetried(): void
    {
        $client = $this->createClient([
            self::json(401, ['code' => 'manage.jobAuthority.proofInvalid']),
            self::json(200, ['authority' => true, 'id' => 1, 'tokenSource' => 'stored']),
        ]);

        try {
            $client->write(123, '1', 'credential', null, false);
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
        $client->write(123, '1', 'credential', null, false);
    }

    public function testStartAllowedAndRefused(): void
    {
        $client = $this->createClient([
            self::json(200, [
                'allowed' => true,
                'token' => 'job-token',
                'tokenId' => 777,
                'expires' => '2026-12-26T10:00:00+00:00',
                'reason' => null,
                'revokeReason' => null,
            ]),
            self::json(200, [
                'allowed' => false,
                'token' => null,
                'tokenId' => null,
                'expires' => null,
                'reason' => 'manage.jobAuthority.ended',
                'revokeReason' => null,
            ]),
        ]);

        $allowed = $client->start(42, 123);
        self::assertTrue($allowed->allowed);
        self::assertSame('job-token', $allowed->getToken());
        self::assertSame(777, $allowed->tokenId);
        self::assertSame('2026-12-26T10:00:00+00:00', $allowed->expires?->format('c'));
        self::assertSame(
            '/manage/internal/auth-bridge/job-authorities/42/start',
            $this->request(0)->getUri()->getPath(),
        );

        $refused = $client->start(42, 123);
        self::assertFalse($refused->allowed);
        self::assertSame('manage.jobAuthority.ended', $refused->reason);
        $this->expectException(JobAuthorityRefusedException::class);
        $refused->getToken();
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
