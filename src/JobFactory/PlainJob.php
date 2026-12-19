<?php

declare(strict_types=1);

namespace Keboola\JobQueueInternalClient\JobFactory;

use DateInterval;
use DateTimeImmutable;
use DateTimeZone;
use InvalidArgumentException;
use JsonSerializable;
use Keboola\JobQueueInternalClient\JobFactory\Runtime\Backend;
use Keboola\JobQueueInternalClient\JobFactory\Runtime\Executor;
use Keboola\JobQueueInternalClient\Result\JobMetrics;
use Keboola\PermissionChecker\BranchType;

class PlainJob implements JsonSerializable, PlainJobInterface
{
    private ?DateTimeImmutable $endTime = null;
    private ?DateTimeImmutable $startTime = null;
    private ?DateTimeImmutable $delayedStartTime = null;
    private ?DateTimeImmutable $createdTime = null;

    /**
     * @param array{
     *     id: string,
     *     runId: string,
     *     projectId: string,
     *     projectName?: string|null,
     *     tokenId: string,
     *     tokenDescription?: string|null,
     *     creator?: array{type: string, id: string, name: string, adminId: int|null}|null,
     *     '#tokenString'?: string,
     *     jobAuthorityId?: int|string|null,
     *     tokenSource?: 'stored'|'minted'|null,
     *     componentId: string,
     *     configId?: string|int|null,
     *     mode: string,
     *     configRowIds?: list<scalar>,
     *     tag?: string|null,
     *     parentRunId?: string|null,
     *     configData?: array,
     *     createdTime?: string|null,
     *     startTime?: string|null,
     *     endTime?: string|null,
     *     delayedStartTime?: string|null,
     *     delay?: string|int|null,
     *     requestedDelay?: string|int|null,
     *     durationSeconds?: string|int|null,
     *     result?: array,
     *     resultVersion?: int|string|null,
     *     rowVersion?: int|string|null,
     *     usageData?: array,
     *     status: string,
     *     desiredStatus: string,
     *     type?: string|null,
     *     parallelism?: int|string|null,
     *     behavior?: array{onError?: string|null},
     *     isFinished: bool,
     *     url?: string|null,
     *     branchId?: string|null,
     *     branchType: string,
     *     variableValuesId?: string|null,
     *     variableValuesData?: array{values?: list<array{name: string, value: string}>},
     *     backend?: array{
     *         type?: string|null,
     *         containerType?: string|null,
     *         context?: string|null,
     *     }|null,
     *     executor?: string|null,
     *     metrics?: array{
     *         storage?: array{
     *             inputTablesBytesSum?: int|string|null,
     *             outputTablesBytesSum?: int|string|null,
     *         },
     *         backend?: array{
     *             size?: string|null,
     *             containerSize?: string|null,
     *             context?: string|null,
     *         }
     *     }|null,
     *     orchestrationJobId?: string|null,
     *     orchestrationTaskId?: string|null,
     *     orchestrationPhaseId?: string|null,
     *     onlyOrchestrationTaskIds?: list<scalar>|null,
     *     previousJobId?: string|null,
     *     runtimeTimezone?: string|null,
     *     runnerId?: string|null,
     *     deduplicationId?: string|null,
     * } $data
     */
    public function __construct(private array $data)
    {
        // @phpstan-ignore-next-line
        if (!isset($data['branchType'])) {
            throw new InvalidArgumentException('Missing required parameter "branchType"');
        }

        $this->data['isFinished'] = in_array($this->getStatus(), PlainJobInterface::STATUSES_FINISHED);
        $this->data['parentRunId'] = $this->getParentRunId();

        if (!empty($this->data['startTime'])) {
            $this->startTime = new DateTimeImmutable($this->data['startTime'], new DateTimeZone('utc'));
            $this->data['startTime'] = $this->startTime->format('c');
        }

        if (!empty($this->data['endTime'])) {
            $this->endTime = new DateTimeImmutable($this->data['endTime'], new DateTimeZone('utc'));
            $this->data['endTime'] = $this->endTime->format('c');
        }
        if (!empty($this->data['createdTime'])) {
            $this->createdTime = new DateTimeImmutable($this->data['createdTime'], new DateTimeZone('utc'));
            $this->data['createdTime'] = $this->createdTime->format('c');
        }

        $this->initializeDelayedStartTime();
    }

    private function initializeDelayedStartTime(): void
    {
        if (!empty($this->data['delayedStartTime'])) {
            $this->delayedStartTime = new DateTimeImmutable($this->data['delayedStartTime'], new DateTimeZone('utc'));
            $this->data['delayedStartTime'] = $this->delayedStartTime->format('c');
        } elseif (!empty($this->data['delay'])) {
            $this->delayedStartTime = new DateTimeImmutable('now', new DateTimeZone('utc'));
            $this->delayedStartTime = $this->delayedStartTime->add(
                new DateInterval('PT' . (int) $this->data['delay'] . 'S'),
            );
            $this->data['delayedStartTime'] = $this->delayedStartTime->format('c');
        }
    }

    public function getId(): string
    {
        return $this->data['id'];
    }

    public function getDeduplicationId(): ?string
    {
        return $this->data['deduplicationId'] ?? null;
    }

    public function getComponentId(): string
    {
        return $this->data['componentId'];
    }

    public function getConfigData(): array
    {
        return $this->data['configData'] ?? [];
    }

    public function getConfigId(): ?string
    {
        return isset($this->data['configId']) ? (string) $this->data['configId'] : null;
    }

    public function getMode(): string
    {
        return $this->data['mode'];
    }

    public function getProjectId(): string
    {
        return $this->data['projectId'];
    }

    public function getProjectName(): ?string
    {
        return $this->data['projectName'] ?? null;
    }

    public function getResult(): array
    {
        return $this->data['result'] ?? [];
    }

    public function getResultVersion(): int
    {
        return isset($this->data['resultVersion']) ? (int) $this->data['resultVersion'] : 0;
    }

    public function getRowVersion(): int
    {
        return isset($this->data['rowVersion']) ? (int) $this->data['rowVersion'] : 1;
    }

    public function getConfigRowIds(): array
    {
        return $this->data['configRowIds'] ?? [];
    }

    public function getStatus(): string
    {
        return $this->data['status'];
    }

    public function getDesiredStatus(): string
    {
        return $this->data['desiredStatus'];
    }

    public function getTag(): ?string
    {
        return $this->data['tag'] ?? null;
    }

    /**
     * Empty for a job whose token source is `minted`: such a job stores no token.
     */
    public function getTokenString(): string
    {
        return $this->data['#tokenString'] ?? '';
    }

    public function getJobAuthorityId(): ?int
    {
        return isset($this->data['jobAuthorityId']) ? (int) $this->data['jobAuthorityId'] : null;
    }

    /**
     * `stored` or `minted` for a job with a job authority, null for a job without one (it stores its token).
     */
    public function getTokenSource(): ?string
    {
        return $this->data['tokenSource'] ?? null;
    }

    public function getTokenId(): string
    {
        return $this->data['tokenId'];
    }

    public function getTokenDescription(): string
    {
        return $this->data['tokenDescription'] ?? '';
    }

    public function getCreator(): ?array
    {
        $creator = $this->data['creator'] ?? null;
        return is_array($creator) ? $creator : null;
    }

    public function getParentRunId(): string
    {
        $parts = explode(self::RUN_ID_DELIMITER, $this->getRunId());
        array_pop($parts);
        return implode(self::RUN_ID_DELIMITER, $parts);
    }

    public function getRunId(): string
    {
        return $this->data['runId'];
    }

    public function isFinished(): bool
    {
        return (bool) $this->data['isFinished'];
    }

    /** Whether a finished job delivered; `null` for an unfinished status. */
    public static function resolveIsSuccess(string $status): ?bool
    {
        if (in_array($status, PlainJobInterface::STATUSES_SUCCESSFUL, true)) {
            return true;
        }
        if (in_array($status, PlainJobInterface::STATUSES_FAILED, true)) {
            return false;
        }
        return null;
    }

    public function getUsageData(): array
    {
        return $this->data['usageData'] ?? [];
    }

    public function getBackend(): Backend
    {
        return Backend::fromDataArray($this->data['backend'] ?? []);
    }

    public function getExecutor(): Executor
    {
        return isset($this->data['executor']) ? Executor::from($this->data['executor']) : Executor::getDefault();
    }

    public function getType(): JobType
    {
        return isset($this->data['type']) ?
            JobType::from($this->data['type']) :
            JobType::STANDARD;
    }

    public function getParallelism(): ?string
    {
        return isset($this->data['parallelism']) ? (string) $this->data['parallelism'] : null;
    }

    public function getBehavior(): Behavior
    {
        return isset($this->data['behavior'])
            ? Behavior::fromDataArray($this->data['behavior'])
            : new Behavior();
    }

    public function jsonSerialize(): array
    {
        return $this->data;
    }

    public function getBranchType(): BranchType
    {
        return BranchType::from($this->data['branchType']);
    }

    public function getBranchId(): ?string
    {
        return $this->data['branchId'] ?? null;
    }

    public function getVariableValuesId(): ?string
    {
        return $this->data['variableValuesId'] ?? null;
    }

    public function getVariableValuesData(): array
    {
        return $this->data['variableValuesData'] ?? [];
    }

    public function getVariableValues(): VariableValues
    {
        return VariableValues::fromDataArray($this->data);
    }

    public function hasVariables(): bool
    {
        return $this->getVariableValuesId() || !$this->getVariableValues()->isEmpty();
    }

    public function getStartTime(): ?DateTimeImmutable
    {
        return $this->startTime;
    }

    public function getEndTime(): ?DateTimeImmutable
    {
        return $this->endTime;
    }

    public function getDurationSeconds(): ?int
    {
        return isset($this->data['durationSeconds']) ? (int) $this->data['durationSeconds'] : null;
    }

    public function getMetrics(): JobMetrics
    {
        return JobMetrics::fromDataArray($this->data);
    }

    public function isInRunMode(): bool
    {
        return in_array($this->getMode(), [self::MODE_RUN, self::MODE_FORCE_RUN]);
    }

    public function getOrchestrationJobId(): ?string
    {
        return $this->data['orchestrationJobId'] ?? null;
    }

    /**
     * @return non-empty-string|null
     */
    public function getOrchestrationTaskId(): ?string
    {
        return (isset($this->data['orchestrationTaskId']) && $this->data['orchestrationTaskId'] !== '')
            ? (string) $this->data['orchestrationTaskId']
            : null;
    }

    /**
     * @return non-empty-string|null
     */
    public function getOrchestrationPhaseId(): ?string
    {
        return (isset($this->data['orchestrationPhaseId']) && $this->data['orchestrationPhaseId'] !== '')
            ? (string) $this->data['orchestrationPhaseId']
            : null;
    }

    /**
     * @deprecated For the flow use-case use getOnlyFlowTaskIds()
     * @return list<scalar>|null
     */
    public function getOnlyOrchestrationTaskIds(): ?array
    {
        return $this->data['onlyOrchestrationTaskIds'] ?? null;
    }

    /**
     * Public alias of getOnlyOrchestrationTaskIds(). The internal data key stays "onlyOrchestrationTaskIds".
     *
     * @return list<scalar>|null
     */
    public function getOnlyFlowTaskIds(): ?array
    {
        return $this->data['onlyOrchestrationTaskIds'] ?? null;
    }

    /**
     * @return non-empty-string|null
     */
    public function getPreviousJobId(): ?string
    {
        return (isset($this->data['previousJobId']) && $this->data['previousJobId'] !== '')
            ? (string) $this->data['previousJobId']
            : null;
    }

    /**
     * Timezone the job was triggered in (e.g. the schedule's cron timezone); null when not provided.
     *
     * @return non-empty-string|null
     */
    public function getRuntimeTimezone(): ?string
    {
        return (isset($this->data['runtimeTimezone']) && $this->data['runtimeTimezone'] !== '')
            ? (string) $this->data['runtimeTimezone']
            : null;
    }

    public function getRunnerId(): ?string
    {
        return $this->data['runnerId'] ?? null;
    }

    public function getCreatedTime(): ?DateTimeImmutable
    {
        return $this->createdTime;
    }

    public function getDelayedStartTime(): ?DateTimeImmutable
    {
        return $this->delayedStartTime;
    }

    /**
     * The delay (in seconds) the job was originally created with, as persisted by the internal API.
     *
     * Unlike the transient `delay` creation input, this is a read-only attribute that coexists with
     * `delayedStartTime` on a stored job. Returns null for jobs created before the value was persisted
     * and for jobs that were never delayed.
     */
    public function getRequestedDelay(): ?int
    {
        return isset($this->data['requestedDelay']) ? (int) $this->data['requestedDelay'] : null;
    }
}
