<?php

declare(strict_types=1);

namespace Keboola\JobQueueInternalClient\JobAuthority;

use DateTimeImmutable;
use GuzzleHttp\Client;
use GuzzleHttp\Exception\GuzzleException;
use GuzzleHttp\HandlerStack;
use JsonException;
use Psr\Log\LoggerInterface;
use SensitiveParameter;
use Throwable;

/**
 * Client of the job authority endpoints of Connection (write, end, pod) and of the token mint for a job authority.
 * The caller proves itself with the projected Kubernetes service account token, read from its file on every request
 * because the kubelet rotates it. No token (projected, Storage or job token) is ever logged, and no redirect is
 * followed.
 *
 * Every call is safe to repeat, so a network error, a timeout or a 5xx is retried; a 4xx (403 and 409 included) is
 * final.
 */
class JobAuthorityClient
{
    private const BASE_PATH = '/manage/internal/auth-bridge/job-authorities';
    private const MINT_PATH = '/manage/internal/auth-bridge/mint-storage-token';
    private readonly Client $httpClient;

    public function __construct(
        string $connectionInternalUrl,
        private readonly string $kubernetesTokenPath,
        private readonly LoggerInterface $logger,
        float $timeoutSeconds,
        float $connectTimeoutSeconds,
        private readonly int $maxRetries,
        private readonly int $retryDelayMicroseconds,
        ?HandlerStack $handlerStack = null,
    ) {
        if (trim($connectionInternalUrl) === '') {
            throw new JobAuthorityUnavailableException(
                'The Connection internal URL (CONNECTION_INTERNAL_URL) is not set.',
            );
        }
        if (trim($kubernetesTokenPath) === '') {
            throw new JobAuthorityUnavailableException(
                'The projected token path (CONNECTION_K8S_TOKEN_PATH) is not set.',
            );
        }
        $this->httpClient = new Client([
            'base_uri' => rtrim($connectionInternalUrl, '/'),
            'handler' => $handlerStack ?? HandlerStack::create(),
            'http_errors' => false,
            'timeout' => $timeoutSeconds,
            'connect_timeout' => $connectTimeoutSeconds,
            'allow_redirects' => false,
            'headers' => ['Accept' => 'application/json', 'User-Agent' => 'Job Queue'],
        ]);
    }

    /**
     * For the holder of jobs: a job with an authority must reach Connection to mint, end and register its pod even
     * while the write switch is off, so the client exists whenever the Connection URL is configured. Returns null
     * when it is not; a URL without the projected token path fails with its name.
     */
    public static function createIfConfigured(
        ?string $connectionInternalUrl,
        ?string $kubernetesTokenPath,
        LoggerInterface $logger,
        float $timeoutSeconds,
        float $connectTimeoutSeconds,
        int $maxRetries,
        int $retryDelayMicroseconds,
    ): ?self {
        return self::createIfEnabled(
            trim((string) $connectionInternalUrl) !== '',
            $connectionInternalUrl,
            $kubernetesTokenPath,
            $logger,
            $timeoutSeconds,
            $connectTimeoutSeconds,
            $maxRetries,
            $retryDelayMicroseconds,
        );
    }

    /**
     * Returns null when the switch is off, so the job creation path is the one without the call. A missing value the
     * switched-on client needs fails with its name.
     */
    public static function createIfEnabled(
        bool $enabled,
        ?string $connectionInternalUrl,
        ?string $kubernetesTokenPath,
        LoggerInterface $logger,
        float $timeoutSeconds,
        float $connectTimeoutSeconds,
        int $maxRetries,
        int $retryDelayMicroseconds,
    ): ?self {
        if (!$enabled) {
            return null;
        }

        return new self(
            (string) $connectionInternalUrl,
            (string) $kubernetesTokenPath,
            $logger,
            $timeoutSeconds,
            $connectTimeoutSeconds,
            $maxRetries,
            $retryDelayMicroseconds,
        );
    }

    /**
     * Writes the authority of a job: the creating credential is the proof of a top-level job, the parent authority
     * id is the proof of a child. Exactly one of them is given. Every write carries the branch type of the
     * job (Connection grants the privileged token of a default branch job from this stored value only) and whether the
     * job itself has a `forward_token` step (a mint is refused without it; a child does not inherit it).
     *
     * @throws JobAuthorityRefusedException
     * @throws JobAuthorityUnavailableException
     */
    public function write(
        int $projectId,
        string $jobId,
        #[SensitiveParameter] ?string $subjectToken,
        ?int $parentJobAuthorityId,
        bool $defaultBranchJob,
        bool $forwardTokenStep,
    ): JobAuthorityResult {
        if (($subjectToken === null) === ($parentJobAuthorityId === null)) {
            throw new JobAuthorityRefusedException(
                'Exactly one of the creating credential and the parent job authority id is required.',
                400,
            );
        }
        $body = [
            'projectId' => $projectId,
            'jobId' => $jobId,
            'defaultBranchJob' => $defaultBranchJob,
            'forwardTokenStep' => $forwardTokenStep,
        ];
        $headers = [];
        if ($parentJobAuthorityId !== null) {
            $body['parentJobAuthorityId'] = $parentJobAuthorityId;
        } else {
            $headers['X-Subject-Token'] = 'Bearer ' . $subjectToken;
        }

        $answer = $this->send('POST', self::BASE_PATH, $body, $headers);
        if (($answer['authority'] ?? null) === false) {
            return JobAuthorityResult::none();
        }
        $id = $answer['id'] ?? null;
        $source = $answer['tokenSource'] ?? null;
        if (($answer['authority'] ?? null) !== true
            || !is_int($id)
            || !in_array(
                $source,
                [JobAuthorityResult::TOKEN_SOURCE_STORED, JobAuthorityResult::TOKEN_SOURCE_MINTED],
                true,
            )
        ) {
            throw new JobAuthorityUnavailableException(
                'Connection answered the job authority write with an unexpected body.',
            );
        }

        return JobAuthorityResult::written($id, $source);
    }

    /**
     * The Storage token for the `forward_token` step of a job. A repeated call answers the live token.
     * Connection refuses with 403 (the reason in {@see JobAuthorityRefusedException::$reason}) or 409 (the authority
     * has ended); both are final.
     *
     * @throws JobAuthorityRefusedException
     * @throws JobAuthorityUnavailableException
     */
    public function mintStorageToken(int $jobAuthorityId, int $projectId): JobAuthorityToken
    {
        $answer = $this->send('POST', self::MINT_PATH, [
            'projectId' => $projectId,
            'jobAuthorityId' => $jobAuthorityId,
        ]);
        $token = $answer['token'] ?? null;
        $tokenId = $answer['tokenId'] ?? null;
        $expires = $answer['expires'] ?? null;
        $privileged = $answer['privileged'] ?? null;
        if (($answer['mode'] ?? null) !== 'token' || !is_string($token) || $token === ''
            || !is_string($tokenId) || !is_string($expires) || !is_bool($privileged)
        ) {
            throw new JobAuthorityUnavailableException('Connection answered the token mint with an unexpected body.');
        }
        try {
            $expiresAt = new DateTimeImmutable($expires);
        } catch (Throwable $e) {
            throw new JobAuthorityUnavailableException(
                'Connection answered the token mint with an invalid expiry.',
                $e,
            );
        }

        return new JobAuthorityToken($token, $tokenId, $expiresAt, $privileged);
    }

    /**
     * @param 'finished'|'failed'|'cancelled'|'terminated' $reason
     * @throws JobAuthorityRefusedException
     * @throws JobAuthorityUnavailableException
     */
    public function end(int $jobAuthorityId, int $projectId, string $reason): void
    {
        $this->send('POST', sprintf('%s/%d/end', self::BASE_PATH, $jobAuthorityId), [
            'projectId' => $projectId,
            'reason' => $reason,
        ]);
    }

    /**
     * @throws JobAuthorityRefusedException
     * @throws JobAuthorityUnavailableException
     */
    public function registerPod(int $jobAuthorityId, int $projectId, string $podUid): void
    {
        $this->send('POST', sprintf('%s/%d/pod', self::BASE_PATH, $jobAuthorityId), [
            'projectId' => $projectId,
            'podUid' => $podUid,
        ]);
    }

    /**
     * @param array<string, mixed> $json
     * @param array<string, string> $extraHeaders
     * @return array<string, mixed>
     */
    private function send(
        string $method,
        string $path,
        #[SensitiveParameter] array $json,
        #[SensitiveParameter] array $extraHeaders = [],
    ): array {
        $attempt = 0;
        while (true) {
            try {
                return $this->sendOnce($method, $path, $json, $extraHeaders);
            } catch (JobAuthorityUnavailableException $e) {
                if ($attempt >= $this->maxRetries) {
                    throw $e;
                }
                $attempt++;
                usleep($this->retryDelayMicroseconds * $attempt);
            }
        }
    }

    /**
     * @param array<string, mixed> $json
     * @param array<string, string> $extraHeaders
     * @return array<string, mixed>
     */
    private function sendOnce(
        string $method,
        string $path,
        #[SensitiveParameter] array $json,
        #[SensitiveParameter] array $extraHeaders,
    ): array {
        $headers = ['X-Kubernetes-Authorization' => 'Bearer ' . $this->readProjectedToken()] + $extraHeaders;
        try {
            $response = $this->httpClient->request($method, $path, ['headers' => $headers, 'json' => $json]);
        } catch (GuzzleException $e) {
            // The message of a transfer error names only the URL, never the request headers or body.
            $this->logger->warning(sprintf('Job authority %s %s failed: %s', $method, $path, $e->getMessage()));
            throw new JobAuthorityUnavailableException(
                sprintf('Connection is not reachable: %s', $e->getMessage()),
                $e,
            );
        }

        $status = $response->getStatusCode();
        if ($status >= 500) {
            throw new JobAuthorityUnavailableException(
                sprintf('Connection answered %s %s with %d.', $method, $path, $status),
            );
        }
        $raw = (string) $response->getBody();
        $body = [];
        if ($raw !== '') {
            try {
                $decoded = json_decode($raw, true, flags: JSON_THROW_ON_ERROR);
            } catch (JsonException $e) {
                $decoded = null;
            }
            if (is_array($decoded)) {
                /** @var array<string, mixed> $body */
                $body = $decoded;
            } elseif ($status < 300) {
                throw new JobAuthorityUnavailableException(
                    'Connection answered with a body that is not a JSON object.',
                );
            }
        }
        if ($status >= 300) {
            $code = $body['code'] ?? null;
            $error = $body['error'] ?? null;
            $code = is_scalar($code) ? (string) $code : null;
            $params = $body['params'] ?? null;
            $reason = is_array($params) && is_string($params['reason'] ?? null) ? $params['reason'] : null;
            throw new JobAuthorityRefusedException(
                sprintf(
                    'Connection refused %s %s with %d%s%s.',
                    $method,
                    $path,
                    $status,
                    $code !== null ? ' "' . $code . '"' : (is_string($error) ? ': ' . $error : ''),
                    $reason !== null ? ' (' . $reason . ')' : '',
                ),
                $status,
                $code,
                $reason,
            );
        }

        return $body;
    }

    private function readProjectedToken(): string
    {
        $token = @file_get_contents($this->kubernetesTokenPath);
        if ($token === false || trim($token) === '') {
            throw new JobAuthorityUnavailableException(
                sprintf('The projected token file "%s" is missing or empty.', $this->kubernetesTokenPath),
            );
        }

        return trim($token);
    }
}
