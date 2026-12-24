<?php

declare(strict_types=1);

namespace Keboola\JobQueueInternalClient\JobFactory;

use Closure;
use Keboola\JobQueueInternalClient\Exception\ClientException;
use Keboola\JobQueueInternalClient\Exception\JobHasNoStoredTokenException;
use Keboola\JobQueueInternalClient\JobAuthority\JobAuthorityResult;
use Keboola\JobQueueInternalClient\JobFactory;
use Keboola\PermissionChecker\BranchType;
use Keboola\StorageApi\ClientException as StorageApiClientException;
use Keboola\StorageApi\Components as ComponentsApiClient;
use Keboola\StorageApi\Options\TokenCreateOptions;
use Keboola\StorageApi\Tokens;
use Keboola\StorageApiBranch\ClientWrapper;
use Keboola\StorageApiBranch\Factory\AuthType;
use Keboola\StorageApiBranch\Factory\ClientOptions;
use Keboola\StorageApiBranch\Factory\StorageClientPlainFactory;
use SensitiveParameter;
use Symfony\Component\Uid\Uuid;

class Job extends PlainJob implements JobInterface
{
    private ?ComponentsApiClient $componentsApiClient = null;
    private ?ComponentSpecification $componentSpecification = null;

    private ?string $tokenDecrypted = null;
    private ?string $executionTokenDecrypted = null;
    private ?array $componentConfigurationDecrypted = null;
    private ?array $configDataDecrypted = null;

    private ?array $componentConfiguration = null;
    private ?array $projectFeatures = null;

    public function __construct(
        private readonly JobObjectEncryptor $objectEncryptor,
        private readonly StorageClientPlainFactory $storageClientFactory,
        array $data,
        private readonly ?JobStorageClientFactoryProvider $jobStorageClientFactoryProvider = null,
    ) {
        parent::__construct($data);
    }

    /**
     * @throws JobHasNoStoredTokenException when the token of the job is minted
     */
    public function getTokenDecrypted(): string
    {
        if ($this->isMinted()) {
            throw new JobHasNoStoredTokenException(sprintf(
                'Job "%s" gets a minted token and stores no Storage token.',
                $this->getId(),
            ));
        }

        return $this->tokenDecrypted ??= $this->objectEncryptor->decrypt(
            $this->getTokenString(),
            $this->getComponentId(),
            $this->getProjectId(),
            $this->getConfigId(),
            $this->getBranchType(),
        );
    }

    /**
     * @param non-empty-string|null $applicationToken
     */
    public function getExecutionTokenDecrypted(?string $applicationToken): string
    {
        // a privileged token is created from the stored one, a minted job has none to create it from
        if ($this->isMinted()) {
            return $this->getTokenDecrypted();
        }

        if (in_array(JobFactory::PROTECTED_DEFAULT_BRANCH_FEATURE, $this->getProjectFeatures())
            && ($this->getBranchType() === BranchType::DEFAULT)
        ) {
            return $this->executionTokenDecrypted ??= $this->createPrivilegedToken($applicationToken);
        }

        return $this->getTokenDecrypted();
    }

    public function getComponentConfigurationDecrypted(): ?array
    {
        if ($this->getConfigId() === null) {
            return null;
        }

        return $this->componentConfigurationDecrypted ??= $this->objectEncryptor->decrypt(
            $this->getComponentConfiguration(),
            $this->getComponentId(),
            $this->getProjectId(),
            $this->getConfigId(),
            $this->getBranchType(),
        );
    }

    public function getConfigDataDecrypted(): array
    {
        return $this->configDataDecrypted ??= $this->objectEncryptor->decrypt(
            $this->getConfigData(),
            $this->getComponentId(),
            $this->getProjectId(),
            $this->getConfigId(),
            $this->getBranchType(),
        );
    }

    public function getComponentSpecification(): ComponentSpecification
    {
        if ($this->componentSpecification !== null) {
            return $this->componentSpecification;
        }

        $data = $this->readFromStorage(function () {
            try {
                return $this->getComponentsApiClient()->getComponent($this->getComponentId());
            } catch (StorageApiClientException $e) {
                throw new ClientException('Failed to fetch component specification: '.$e->getMessage(), 0, $e);
            }
        });

        return $this->componentSpecification = new ComponentSpecification($data);
    }

    public function getComponentConfiguration(): array
    {
        if ($this->componentConfiguration !== null) {
            return $this->componentConfiguration;
        }
        return $this->componentConfiguration = $this->readFromStorage(
            fn() => JobConfigurationResolver::resolveJobConfiguration($this, $this->getComponentsApiClient()),
        );
    }

    private function getComponentsApiClient(): ComponentsApiClient
    {
        if ($this->componentsApiClient !== null) {
            return $this->componentsApiClient;
        }

        $componentsApiClient = new ComponentsApiClient(
            $this->getStorageClientWrapper()->getBranchClient(),
        );
        // the credential of a minted job expires, so a client holding it is not kept
        if (!$this->isMinted()) {
            $this->componentsApiClient = $componentsApiClient;
        }

        return $componentsApiClient;
    }

    public function getProjectFeatures(): array
    {
        if ($this->projectFeatures !== null) {
            return $this->projectFeatures;
        }

        /** @var array $token */
        $token = $this->readFromStorage(
            fn() => $this->getStorageClientWrapper()->getBranchClient()->verifyToken(),
        );

        // @phpstan-ignore-next-line
        return $this->projectFeatures = $token['owner']['features'];
    }

    /**
     * @param non-empty-string|null $applicationToken
     */
    private function createPrivilegedToken(?string $applicationToken): string
    {
        $tokens = new Tokens($this->getStorageClientWrapper()->getBasicClient());
        $options = new TokenCreateOptions();
        $options->setDescription(sprintf('Execution Token for job %s', $this->getId()));
        $options->setCanManageBuckets(true);
        $options->setCanReadAllFileUploads(true);
        $options->setExpiresIn(self::EXECUTION_TOKEN_TIMEOUT_SECONDS);
        /** @var array{token: string} $token */
        $token = $tokens->createTokenPrivilegedInProtectedDefaultBranch($options, $applicationToken);

        return $token['token'];
    }

    public static function generateRunnerId(): string
    {
        return (string) Uuid::v4();
    }

    /**
     * @template T
     * @param Closure(): T $read
     * @return T
     */
    private function readFromStorage(#[SensitiveParameter] Closure $read): mixed
    {
        return $this->isMinted() ? RequestFreeErrors::run($read) : $read();
    }

    private function isMinted(): bool
    {
        return $this->getTokenSource() === JobAuthorityResult::TOKEN_SOURCE_MINTED;
    }

    private function getStorageClientWrapper(): ClientWrapper
    {
        if ($this->isMinted() && $this->jobStorageClientFactoryProvider !== null) {
            return $this->jobStorageClientFactoryProvider
                ->getStorageClientFactory($this)
                ->createClientWrapper(new ClientOptions(branchId: $this->getBranchId()));
        }

        return $this->storageClientFactory->createClientWrapper(
            new ClientOptions(
                null,
                $this->getTokenDecrypted(),
                $this->getBranchId(),
                authType: AuthType::STORAGE_TOKEN,
            ),
        );
    }
}
