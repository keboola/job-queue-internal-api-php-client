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
use Keboola\JobQueueInternalClient\JobFactory\NewJobDefinition;
use Keboola\JobQueueInternalClient\JobFactory\PlainJobInterface;
use Keboola\JobQueueInternalClient\JobFactory\Runtime\Executor;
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
     * @param (Closure(BranchType, array<mixed>): void)|null $authorize throws when the caller may not run the resolved
     *     job; it is called before the authority of the job is written, so a refusal leaves none behind.
     */
    public function createNewJob(
        array $data,
        #[SensitiveParameter] ?string $subjectToken = null,
        ?Closure $authorize = null,
    ): JobInterface {
        $data = $this->validateJobData($data, NewJobDefinition::class);

        try {
            $clientWrapper = $this->storageClientFactory->createClientWrapper(new ClientOptions(
                token: (string) $data['#tokenString'],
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
            '#tokenString' => $data['#tokenString'],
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
        $jobData = $this->jobRuntimeResolver->resolveJobData($jobData, $token);

        if ($authorize !== null) {
            $authorize(BranchType::from($jobData['branchType']), $jobData);
        }

        // The write comes last, so a job that fails validation above leaves no authority behind.
        $parentId = $data['parentJobAuthorityId'] ?? null;
        $authority = $this->writeJobAuthority(
            is_int($parentId) ? $parentId : null,
            $subjectToken ?? (string) $data['#tokenString'],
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
        // A minted token is asked for when the job needs it. With a stored source the token of the job is the only
        // one there is: Connection mints none for such an authority.
        if ($authority->isMinted()) {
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
        return new Job($this->objectEncryptor, $this->storageClientFactory, $data);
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
