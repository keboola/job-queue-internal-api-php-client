<?php

declare(strict_types=1);

namespace Keboola\JobQueueInternalClient\Orchestration;

use Keboola\JobQueueInternalClient\Client;
use Keboola\JobQueueInternalClient\Exception\OrchestrationJobMatcherValidationException;
use Keboola\JobQueueInternalClient\JobFactory;
use Keboola\JobQueueInternalClient\JobFactory\PlainJobInterface;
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
        private Client $internalClient,
        private readonly StorageClientPlainFactory $storageClientFactory,
    ) {
    }

    /**
     * Returns a copy of this matcher using the given internal API client (e.g. a per-request
     * client passing the caller's credential on, AuthZ 2.5) instead of the default one.
     *
     * @param Client<PlainJobInterface> $internalClient
     */
    public function withClient(Client $internalClient): self
    {
        $clone = clone $this;
        $clone->internalClient = $internalClient;
        return $clone;
    }

    /**
     * @param AuthType $authType How $token was authenticated: STORAGE_TOKEN (legacy, sent as
     *     X-StorageApi-Token) or BEARER (sent as Authorization: Bearer + X-KBC-ProjectId).
     * @param non-empty-string|null $projectId Project the bearer is verified in (sent as
     *     X-KBC-ProjectId when $authType is BEARER).
     */
    public function matchTaskJobsForOrchestrationJob(
        string $jobId,
        #[SensitiveParameter] string $token,
        AuthType $authType = AuthType::STORAGE_TOKEN,
        ?string $projectId = null,
    ): OrchestrationJobMatcherResults {
        $job = $this->internalClient->getJob($jobId);
        $childJobs = $this->getOrchestrationTaskJobs($job);
        $configuration = $this->getCurrentOrchestrationConfiguration(
            $job,
            $this->createComponentsApi($token, $job->getBranchId(), $authType, $projectId),
        );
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
