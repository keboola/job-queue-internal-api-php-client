<?php

declare(strict_types=1);

namespace Keboola\JobQueueInternalClient;

use Closure;
use Keboola\JobQueueInternalClient\Exception\ClientException;
use Keboola\JobQueueInternalClient\JobAuthority\JobAuthorityClient;
use Keboola\JobQueueInternalClient\JobAuthority\JobAuthorityRefusedException;
use Keboola\JobQueueInternalClient\JobAuthority\JobAuthorityResult;
use Keboola\JobQueueInternalClient\JobAuthority\JobAuthorityUnavailableException;
use Keboola\JobQueueInternalClient\JobFactory\Behavior;
use Keboola\JobQueueInternalClient\JobFactory\FullJobDefinition;
use Keboola\JobQueueInternalClient\JobFactory\Job;
use Keboola\JobQueueInternalClient\JobFactory\JobInterface;
use Keboola\JobQueueInternalClient\JobFactory\JobObjectEncryptor;
use Keboola\JobQueueInternalClient\JobFactory\JobRuntimeResolver;
use Keboola\JobQueueInternalClient\JobFactory\JobType;
use Keboola\JobQueueInternalClient\JobFactory\NewJobDefinition;
use Keboola\JobQueueInternalClient\JobFactory\PlainJobInterface;
use Keboola\JobQueueInternalClient\JobFactory\RequestFreeErrors;
use Keboola\JobQueueInternalClient\JobFactory\Runtime\Executor;
use Keboola\JobQueueInternalClient\JobFactory\ShortLivedCredential;
use Keboola\JobQueueInternalClient\JobFactory\SingleJobStorageClientFactoryProvider;
use Keboola\JobQueueInternalClient\JobFactory\TokenlessNewJobDefinition;
use Keboola\PermissionChecker\BranchType;
use Keboola\StorageApi\ClientException as StorageClientException;
use Keboola\StorageApiBranch\Factory\AuthType;
use Keboola\StorageApiBranch\Factory\ClientOptions;
use Keboola\StorageApiBranch\Factory\StorageClientPlainFactory;
use SensitiveParameter;

class NewJobFactory extends JobFactory
{
    public function __construct(
        private readonly StorageClientPlainFactory $storageClientFactory,
        private readonly JobRuntimeResolver $jobRuntimeResolver,
        private readonly JobObjectEncryptor $objectEncryptor,
        private readonly ?JobAuthorityClient $jobAuthorityClient = null,
    ) {
    }

    /**
     * @param string|null $subjectToken the raw credential the caller sent, the proof of the job authority write. Only
     *     passed on to Connection, never stored. Without it the proof is `#tokenString`.
     * @param StorageClientPlainFactory|null $jobStorageClientFactory creates a job which stores no token, instead of
     *     `#tokenString`: the base client options of the factory carry the credential. A top-level job also needs
     *     `$subjectToken`, a child `parentJobAuthorityId`. The job must get the token source `minted`.
     * @param (Closure(BranchType, array<mixed>): void)|null $authorize throws when the caller may not run the resolved
     *     job; it is called before the authority of the job is written, so a refusal leaves none behind.
     */
    public function createNewJob(
        #[SensitiveParameter] array $data,
        #[SensitiveParameter] ?string $subjectToken = null,
        #[SensitiveParameter] ?StorageClientPlainFactory $jobStorageClientFactory = null,
        ?Closure $authorize = null,
    ): JobInterface {
        if ($jobStorageClientFactory === null) {
            return $this->buildNewJob($data, $subjectToken, null, $authorize);
        }
        $this->checkTokenlessJob($data, $subjectToken);

        return RequestFreeErrors::run(
            fn() => $this->buildNewJob($data, $subjectToken, $jobStorageClientFactory, $authorize),
        );
    }

    private function buildNewJob(
        #[SensitiveParameter] array $data,
        #[SensitiveParameter] ?string $subjectToken,
        #[SensitiveParameter] ?StorageClientPlainFactory $jobStorageClientFactory,
        ?Closure $authorize,
    ): JobInterface {
        $data = $this->validateJobData(
            $data,
            $jobStorageClientFactory === null ? NewJobDefinition::class : TokenlessNewJobDefinition::class,
        );
        $storedToken = isset($data['#tokenString']) ? (string) $data['#tokenString'] : null;
        if ($storedToken !== null && ShortLivedCredential::is($storedToken)) {
            throw new ClientException(
                'A job cannot be created with this credential: it lives only minutes and is never stored in a job.',
                400,
            );
        }

        try {
            $clientWrapper = $jobStorageClientFactory !== null
                ? $jobStorageClientFactory->createClientWrapper(new ClientOptions())
                : $this->storageClientFactory->createClientWrapper(new ClientOptions(
                    token: $storedToken,
                    authType: AuthType::STORAGE_TOKEN,
                ));
            $token = $clientWrapper->getToken();

            $jobId = $clientWrapper->getBasicClient()->generateId();
            $runId = empty($data['parentRunId']) ? $jobId :
                $data['parentRunId'] . PlainJobInterface::RUN_ID_DELIMITER . $jobId;
        } catch (StorageClientException $e) {
            throw new ClientException(
                'Cannot create job: "' . $e->getMessage() . '".',
                $e->getCode(),
                $e,
            );
        }

        if (!empty($data['variableValuesId']) && !empty($data['variableValuesData']) &&
             !empty($data['variableValuesData']['values'])
        ) {
            throw new ClientException(
                'Provide either "variableValuesId" or "variableValuesData", but not both.',
            );
        }

        $jobData = [
            'id' => $jobId,
            'deduplicationId' => $data['deduplicationId'] ?? null,
            'runId' => $runId,
            'projectId' => $token->getProjectId(),
            'projectName' => $token->getProjectName(),
            'tokenId' => $token->getTokenId(),
            'tokenDescription' => $token->getTokenDesc(),
            'status' => JobInterface::STATUS_CREATED,
            'desiredStatus' => JobInterface::DESIRED_STATUS_PROCESSING,
            'mode' => $data['mode'],
            'componentId' => $data['componentId'],
            'configId' => $data['configId'] ?? null,
            'configData' => $data['configData'] ?? null,
            'configRowIds' => $data['configRowIds'] ?? null,
            'tag' => $data['tag'] ?? null,
            'parallelism' => $data['parallelism'] ?? null,
            'backend' => $data['backend'] ?? null,
            'executor' => $data['executor'] ?? null,
            'behavior' => $data['behavior'] ?? (new Behavior())->toDataArray(),
            'result' => [],
            'usageData' => [],
            'isFinished' => false,
            'branchId' => $data['branchId'] ?? null,
            'type' => $data['type'] ?? null,
            'variableValuesId' => $data['variableValuesId'] ?? null,
            'variableValuesData' => $data['variableValuesData'] ?? [],
            'orchestrationJobId' => $data['orchestrationJobId'] ?? null,
            'orchestrationTaskId' => $data['orchestrationTaskId'] ?? null,
            'orchestrationPhaseId' => $data['orchestrationPhaseId'] ?? null,
            'onlyOrchestrationTaskIds' => $data['onlyOrchestrationTaskIds'] ?? null,
            'previousJobId' => $data['previousJobId'] ?? null,
            'runtimeTimezone' => $data['runtimeTimezone'] ?? null,
            'delay' => $data['delay'] ?? null,
            'delayedStartTime' => $data['delayedStartTime'] ?? null,
        ];
        // AuthZ 2.5 (DMD-3524): record the creator's credential when the caller provided one.
        /** @var mixed $creator */
        // @phpstan-ignore-next-line (the creator key is added by NewJobDefinition, not in its phpstan shape)
        $creator = $data['creator'] ?? null;
        if (is_array($creator) && $creator !== []) {
            $jobData['creator'] = $creator;
        }
        if ($storedToken !== null) {
            $jobData['#tokenString'] = $storedToken;
        }
        $jobData = $this->jobRuntimeResolver->resolveJobData($jobData, $token, $jobStorageClientFactory);
        if ($jobStorageClientFactory !== null) {
            $this->refuseTokenlessDindJob($jobData['executor'], (string) $jobData['type']);
        }

        if ($authorize !== null) {
            $authorize(BranchType::from($jobData['branchType']), $jobData);
        }

        // The write comes last, so a job that fails validation above leaves no authority behind.
        $parentId = $data['parentJobAuthorityId'] ?? null;
        $authority = $this->writeJobAuthority(
            is_int($parentId) ? $parentId : null,
            $subjectToken ?? $storedToken ?? '',
            (string) $jobId,
            (int) $token->getProjectId(),
            BranchType::from($jobData['branchType']) === BranchType::DEFAULT,
            // A DIND job runs its components inside one container, which cannot tell them apart by a token of the
            // pod. Without the step Connection leaves the token source `stored` and the job keeps its own token.
            $this->jobRuntimeResolver->hasForwardToken() && $jobData['executor'] !== Executor::DIND->value,
        );
        if ($authority->hasAuthority) {
            $jobData['jobAuthorityId'] = $authority->id;
            $jobData['tokenSource'] = $authority->tokenSource;
        }
        if ($jobStorageClientFactory !== null && !$authority->isMinted()) {
            throw new ClientException(
                'The job cannot be created: its job authority needs a stored token, which this caller has none of.',
            );
        }
        // A minted token is asked for when the job needs it. With a stored source the token of the job is the only
        // one there is: Connection mints none for such an authority.
        if ($authority->isMinted()) {
            // A caller which holds a token learns only now that the job would store none. The authority stays: only
            // its holder can end it.
            $this->refuseTokenlessDindJob($jobData['executor'], (string) $jobData['type']);
            unset($jobData['#tokenString']);
        }

        $data = $this->objectEncryptor->encrypt(
            $jobData,
            (string) $data['componentId'],
            $token->getProjectId(),
            BranchType::from($jobData['branchType']),
            $token->getFeatures(),
        );

        $data = $this->validateJobData($data, FullJobDefinition::class);
        assert(isset($data['id']) && isset($data['mode']) && isset($data['isFinished']));
        return new Job(
            $this->objectEncryptor,
            $this->storageClientFactory,
            $data,
            $jobStorageClientFactory === null
                ? null
                : new SingleJobStorageClientFactoryProvider($jobStorageClientFactory),
        );
    }

    /**
     * A DIND job needs a stored token. A container job runs no component, so its executor does not matter.
     */
    private function refuseTokenlessDindJob(mixed $executor, string $type): void
    {
        if ($executor === Executor::DIND->value && !JobType::from($type)->isContainer()) {
            throw new ClientException('A job which stores no token cannot run on the "dind" executor.');
        }
    }

    /**
     * What can be refused before any call, for a job created without a stored token.
     */
    private function checkTokenlessJob(array $data, #[SensitiveParameter] ?string $subjectToken): void
    {
        if (isset($data['#tokenString'])) {
            throw new ClientException('Provide either "#tokenString" or a Storage client factory of the job.');
        }
        if ($this->jobAuthorityClient === null) {
            throw new ClientException('A job which stores no token needs the job authority, which is switched off.');
        }
        if (($subjectToken === null || $subjectToken === '') && !is_int($data['parentJobAuthorityId'] ?? null)) {
            throw new ClientException('A job which stores no token needs a subject token or a parent job authority.');
        }
    }

    /**
     * A child of a job with an authority is proven by the parent authority id; any other job by the credential it is
     * created with. With the switch off (no client) no job has an authority.
     *
     * @throws JobAuthorityRefusedException
     * @throws JobAuthorityUnavailableException
     */
    private function writeJobAuthority(
        ?int $parentJobAuthorityId,
        #[SensitiveParameter] string $subjectToken,
        string $jobId,
        int $projectId,
        bool $defaultBranchJob,
        bool $forwardTokenStep,
    ): JobAuthorityResult {
        if ($this->jobAuthorityClient === null) {
            return JobAuthorityResult::none();
        }

        return $this->jobAuthorityClient->write(
            $projectId,
            $jobId,
            $parentJobAuthorityId === null ? $subjectToken : null,
            $parentJobAuthorityId,
            $defaultBranchJob,
            $forwardTokenStep,
        );
    }
}
