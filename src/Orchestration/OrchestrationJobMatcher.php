<?php

declare(strict_types=1);

namespace Keboola\JobQueueInternalClient\Orchestration;

use Keboola\JobQueueInternalClient\Client;
use Keboola\JobQueueInternalClient\Exception\ClientException;
use Keboola\JobQueueInternalClient\Exception\OrchestrationJobMatcherValidationException;
use Keboola\JobQueueInternalClient\JobFactory;
use Keboola\JobQueueInternalClient\JobFactory\PlainJobInterface;
use Keboola\JobQueueInternalClient\JobFactory\RequestFreeErrors;
use Keboola\JobQueueInternalClient\JobListOptions;
use Keboola\StorageApi\Components;
use Keboola\StorageApiBranch\Factory\AuthType;
use Keboola\StorageApiBranch\Factory\ClientOptions;
use Keboola\StorageApiBranch\Factory\StorageClientPlainFactory;
use SensitiveParameter;

// https://keboola.atlassian.net/wiki/spaces/ENGG/pages/3074195457/DRAFT+RFC-2023-011+-+Rerun+orchestration#Pair-Jobs-and-Tasks
class OrchestrationJobMatcher
{
    /**
     * @param Client<PlainJobInterface> $internalClient
     */
    public function __construct(
        private readonly Client $internalClient,
        private readonly StorageClientPlainFactory $storageClientFactory,
    ) {
    }

    /**
     * @param AuthType $authType How $token was authenticated: STORAGE_TOKEN (legacy, sent as
     *     X-StorageApi-Token) or BEARER (sent as Authorization: Bearer + X-KBC-ProjectId).
     * @param non-empty-string|null $projectId Project of the caller: the job must belong to it, and it is
     *     sent as X-KBC-ProjectId when $authType is BEARER.
     * @param StorageClientPlainFactory|null $jobStorageClientFactory used instead of $token, which is null then: the
     *     base client options of the factory carry the credential. The job must belong to the project of that
     *     credential as Storage verifies it, and to $projectId too when one is given.
     * @throws ClientException With code 404 when the job belongs to another project.
     */
    public function matchTaskJobsForOrchestrationJob(
        string $jobId,
        #[SensitiveParameter] ?string $token,
        AuthType $authType = AuthType::STORAGE_TOKEN,
        ?string $projectId = null,
        #[SensitiveParameter] ?StorageClientPlainFactory $jobStorageClientFactory = null,
    ): OrchestrationJobMatcherResults {
        if (($token === null) === ($jobStorageClientFactory === null)) {
            throw new ClientException('Provide either a token or a Storage client factory of the job.');
        }
        try {
            $job = $this->internalClient->getJob($jobId);
        } catch (ClientException $e) {
            if ($e->getCode() === 404) {
                throw new ClientException(sprintf('Job "%s" not found', $jobId), 404, $e);
            }
            throw $e;
        }
        // The internal client is not scoped to the caller's project, so the job has to be checked here;
        // a job of another project is answered like a missing one.
        $verifiedProjectId = $jobStorageClientFactory === null ? null : RequestFreeErrors::run(
            fn() => $jobStorageClientFactory->createClientWrapper(new ClientOptions())->getToken()->getProjectId(),
        );
        foreach ([$projectId, $verifiedProjectId] as $callerProjectId) {
            if ($callerProjectId !== null && $job->getProjectId() !== $callerProjectId) {
                throw new ClientException(sprintf('Job "%s" not found', $jobId), 404);
            }
        }
        $childJobs = $this->getOrchestrationTaskJobs($job);
        if ($jobStorageClientFactory === null) {
            $configuration = $this->getCurrentOrchestrationConfiguration(
                $job,
                $this->createComponentsApi((string) $token, $job->getBranchId(), $authType, $projectId),
            );
        } else {
            $configuration = RequestFreeErrors::run(fn() => $this->getCurrentOrchestrationConfiguration(
                $job,
                new Components($jobStorageClientFactory
                    ->createClientWrapper((new ClientOptions())->setBranchId($job->getBranchId()))
                    ->getBranchClient()),
            ));
        }
        $this->validateInputs($job, $configuration);
        $matchedTasks = [];
        assert(is_array($configuration['tasks']));
        foreach ($configuration['tasks'] as $task) {
            assert(is_array($task));
            assert(is_scalar($task['id']));

            $matched = false;
            foreach ($childJobs as $index => $childJob) {
                if (((string) $task['id']) === $childJob->getOrchestrationTaskId()) {
                    $matchedTasks[] = new OrchestrationTaskMatched(
                        (string) $task['id'],
                        true,
                        $childJob->getId(),
                        $childJob->getComponentId(),
                        $childJob->getConfigId(),
                        $childJob->getStatus(),
                    );
                    unset($childJobs[$index]);
                    $matched = true;
                    break;
                }
            }
            if (!$matched) {
                $matchedTasks[] = new OrchestrationTaskMatched((string) $task['id'], false, null, null, null, null);
            }
        }
        return new OrchestrationJobMatcherResults(
            $job->getId(),
            $job->getConfigId(),
            $matchedTasks,
        );
    }

    /**
     * @return array<PlainJobInterface>
     */
    private function getOrchestrationTaskJobs(PlainJobInterface $job): array
    {
        return $this->internalClient->listJobs(
            (new JobListOptions())->setParentRunId($job->getId()),
            true,
        );
    }

    private function getCurrentOrchestrationConfiguration(PlainJobInterface $job, Components $componentsApi): array
    {
        $configuration = $job->getConfigData();
        if ($configuration) {
            return $configuration;
        }

        $result = JobFactory\JobConfigurationResolver::resolveJobConfiguration(
            $job,
            $componentsApi,
        );
        assert(is_array($result['configuration']));
        return $result['configuration'];
    }

    private function validateInputs(PlainJobInterface $job, array $configuration): void
    {
        /* since the matcher accepts a jobId, we need to check that it is a sort of sensible input -
            the main use case is root orchestration job, but it seems that a phaseContainer might be
            equally valid input. */
        if (!in_array($job->getComponentId(), [JobFactory::ORCHESTRATOR_COMPONENT, JobFactory::FLOW_COMPONENT], true)) {
            throw new OrchestrationJobMatcherValidationException(sprintf(
                'Job "%s" is not an orchestration job.',
                $job->getId(),
            ));
        }
        if (!isset($configuration['tasks']) || !is_array($configuration['tasks'])) {
            throw new OrchestrationJobMatcherValidationException(sprintf(
                'Orchestration "%s" tasks must be an array.',
                $job->getId(),
            ));
        }
        // @phpstan-ignore-next-line
        array_walk($configuration['tasks'], function (array $task) {
            if (!isset($task['id'])) {
                throw new OrchestrationJobMatcherValidationException(sprintf(
                    'Task does not have an id. (%s)',
                    json_encode($task),
                ));
            }
        });
    }

    private function createComponentsApi(
        #[SensitiveParameter] string $token,
        ?string $branchId,
        AuthType $authType = AuthType::STORAGE_TOKEN,
        ?string $projectId = null,
    ): Components {
        $clientOptions = (new ClientOptions())
            ->setBranchId($branchId)
            ->setToken($token)
            ->setAuthType($authType);
        if ($projectId !== null) {
            $clientOptions->setProjectId((int) $projectId);
        }
        return new Components(
            $this->storageClientFactory->createClientWrapper($clientOptions)->getBranchClient(),
        );
    }
}
