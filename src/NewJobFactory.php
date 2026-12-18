<?php

declare(strict_types=1);

namespace Keboola\JobQueueInternalClient;

use Keboola\JobQueueInternalClient\Exception\ClientException;
use Keboola\JobQueueInternalClient\JobFactory\Behavior;
use Keboola\JobQueueInternalClient\JobFactory\FullJobDefinition;
use Keboola\JobQueueInternalClient\JobFactory\Job;
use Keboola\JobQueueInternalClient\JobFactory\JobInterface;
use Keboola\JobQueueInternalClient\JobFactory\JobObjectEncryptor;
use Keboola\JobQueueInternalClient\JobFactory\JobRuntimeResolver;
use Keboola\JobQueueInternalClient\JobFactory\NewJobDefinition;
use Keboola\JobQueueInternalClient\JobFactory\PlainJobInterface;
use Keboola\PermissionChecker\BranchType;
use Keboola\StorageApi\ClientException as StorageClientException;
use Keboola\StorageApiBranch\Factory\AuthType;
use Keboola\StorageApiBranch\Factory\ClientOptions;
use Keboola\StorageApiBranch\Factory\StorageClientPlainFactory;

class NewJobFactory extends JobFactory
{
    public function __construct(
        private readonly StorageClientPlainFactory $storageClientFactory,
        private readonly JobRuntimeResolver $jobRuntimeResolver,
        private readonly JobObjectEncryptor $objectEncryptor,
    ) {
    }

    public function createNewJob(array $data): JobInterface
    {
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
        // A token created by another token (e.g. a job's execution token) names its creator in the
        // verify payload; the job queue uses it to match the job to a parent job's token.
        $creatorToken = $token->getTokenInfo()['creatorToken'] ?? null;
        if (is_array($creatorToken) && isset($creatorToken['id']) && is_scalar($creatorToken['id'])) {
            $jobData['creatorTokenId'] = (string) $creatorToken['id'];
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
}
