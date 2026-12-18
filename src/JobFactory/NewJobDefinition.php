<?php

declare(strict_types=1);

namespace Keboola\JobQueueInternalClient\JobFactory;

use InvalidArgumentException;
use Keboola\JobQueueInternalClient\JobFactory\Runtime\Executor;
use Symfony\Component\Config\Definition\Builder\ArrayNodeDefinition;
use Symfony\Component\Config\Definition\Builder\TreeBuilder;
use Symfony\Component\Config\Definition\ConfigurationInterface;
use Symfony\Component\Config\Definition\Processor;

class NewJobDefinition implements ConfigurationInterface
{
    public function getConfigTreeBuilder(): TreeBuilder
    {
        $treeBuilder = new TreeBuilder('job');
        $this->getRootDefinition($treeBuilder);
        return $treeBuilder;
    }

    public function processData(array $jobData): array
    {
        $processor = new Processor();
        return $processor->processConfiguration($this, [$jobData]);
    }

    protected function getRootDefinition(TreeBuilder $treeBuilder): ArrayNodeDefinition
    {
        /** @var ArrayNodeDefinition $rootNode */
        $rootNode = $treeBuilder->getRootNode();
        // @formatter:off
        $rootNode
            ->children()
                ->scalarNode('deduplicationId')
                    ->validate()
                        ->ifTrue(fn($v) => $v !== null && !is_string($v))
                        ->thenInvalid('value must be a string')
                    ->end()
                    ->validate()
                        ->ifTrue(fn($v) => $v === '')
                        ->thenInvalid('value cannot be empty string')
                    ->end()
                ->end()
                ->scalarNode('#tokenString')->isRequired()->cannotBeEmpty()->end()
                ->scalarNode('configId')->end()
                ->scalarNode('componentId')
                    ->isRequired()->cannotBeEmpty()
                    // the component ID ends up in a Kubernetes pod label value, so it must satisfy its syntax
                    ->validate()
                        ->ifTrue(fn(string|int|float|bool $v) => !preg_match(
                            '/\A[A-Za-z0-9](?:[-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?\z/',
                            (string) $v,
                        ))
                        ->then(fn(string|int|float|bool $v) => throw new InvalidArgumentException(
                            sprintf('Invalid component ID "%s".', $v),
                        ))
                    ->end()
                ->end()
                ->arrayNode('result')->ignoreExtraKeys(false)->end()
                ->scalarNode('mode')->defaultValue('run')
                    ->validate()
                        ->ifNotInArray([
                            JobInterface::MODE_RUN,
                            JobInterface::MODE_DEBUG,
                            JobInterface::MODE_FORCE_RUN,
                        ])
                        ->thenInvalid('Mode must be one of "run", "forceRun" or "debug".')
                    ->end()
                ->end()
                ->arrayNode('configRowIds')
                    ->prototype('scalar')
                    ->end()
                ->end()
                ->scalarNode('tag')->end()
                ->scalarNode('parentRunId')->end()
                ->arrayNode('configData')->ignoreExtraKeys(false)->end()
                ->scalarNode('branchId')->end()
                ->scalarNode('delay')->end()
                ->scalarNode('delayedStartTime')->end()
                ->scalarNode('type')->end()
                ->scalarNode('parallelism')->end()
                ->scalarNode('variableValuesId')->end()
                ->arrayNode('variableValuesData')
                    ->children()
                        ->arrayNode('values')
                            ->prototype('array')
                                ->children()
                                    ->scalarNode('name')->isRequired()->cannotBeEmpty()->end()
                                    ->scalarNode('value')->isRequired()->cannotBeEmpty()->end()
                                ->end()
                            ->end()
                        ->end()
                    ->end()
                ->end()
                ->arrayNode('backend')->ignoreExtraKeys(true)
                    ->children()
                        ->scalarNode('type')->end()
                        ->scalarNode('containerType')->end()
                        ->scalarNode('context')->end()
                    ->end()
                ->end()
                ->enumNode('executor')
                    ->values([null, ...array_map(fn(Executor $e) => $e->value, Executor::cases())])
                ->end()
                ->arrayNode('behavior')->ignoreExtraKeys(true)
                    ->children()
                        ->scalarNode('onError')->end()
                    ->end()
                ->end()
                ->scalarNode('orchestrationJobId')->end()
                ->scalarNode('orchestrationTaskId')
                    ->validate()
                        ->ifTrue(fn($v) => $v !== null && !is_string($v))
                        ->thenInvalid('value must be a string')
                    ->end()
                    ->validate()
                        ->ifTrue(fn($v) => $v === '')
                        ->thenInvalid('value cannot be empty string')
                    ->end()
                ->end()
                ->scalarNode('orchestrationPhaseId')
                    ->validate()
                        ->ifTrue(fn($v) => $v !== null && !is_string($v))
                        ->thenInvalid('value must be a string')
                    ->end()
                    ->validate()
                        ->ifTrue(fn($v) => $v === '')
                        ->thenInvalid('value cannot be empty string')
                    ->end()
                ->end()
                ->variableNode('onlyOrchestrationTaskIds')
                    ->validate()
                        ->ifTrue(fn($v) => $v !== null && !is_array($v))
                        ->thenInvalid('value must be an array')
                    ->end()
                    ->validate()
                        ->ifTrue(fn($v) => $v === [])
                        ->thenInvalid('value cannot be empty list')
                    ->end()
                    ->validate()
                        ->ifTrue(fn($v) => count(array_filter((array) ($v ?? []), fn($i) => !is_scalar($i))) > 0)
                        ->thenInvalid('items must be scalars')
                    ->end()
                    ->validate()
                        ->ifTrue(fn($v) => count(array_filter((array) ($v ?? []), fn($i) => $i === '')) > 0)
                        ->thenInvalid('item cannot be empty string')
                    ->end()
                    ->validate()
                        // @phpstan-ignore argument.type (validated as scalars above)
                        ->ifTrue(fn($v) => $v !== null && is_array($v) && count($v) !== count(array_unique($v)))
                        ->thenInvalid('items must be unique')
                    ->end()
                ->end()
                ->scalarNode('previousJobId')
                    ->validate()
                        ->ifTrue(fn($v) => $v !== null && !is_string($v))
                        ->thenInvalid('value must be a string')
                    ->end()
                    ->validate()
                        ->ifTrue(fn($v) => $v === '')
                        ->thenInvalid('value cannot be empty string')
                    ->end()
                ->end()
                ->scalarNode('runtimeTimezone')
                    ->validate()
                        ->ifTrue(fn($v) => $v !== null && !is_string($v))
                        ->thenInvalid('value must be a string')
                    ->end()
                    ->validate()
                        ->ifTrue(fn($v) => $v === '')
                        ->thenInvalid('value cannot be empty string')
                    ->end()
                ->end()
                ->arrayNode('creator')
                    ->info('Credential of the person who created the job (AuthZ 2.5): the callingCredential ' .
                        'block of Connection tokens/verify for bearer callers.')
                    ->beforeNormalization()->ifNull()->thenUnset()->end()
                    ->children()
                        ->enumNode('kind')->values(['session', 'pat', 'token'])->isRequired()->end()
                        ->scalarNode('id')->isRequired()->cannotBeEmpty()->end()
                        ->scalarNode('patName')->defaultNull()->end()
                        ->arrayNode('person')
                            ->info('The person behind the credential; absent for a Storage token.')
                            ->beforeNormalization()->ifNull()->thenUnset()->end()
                            ->children()
                                ->integerNode('id')->isRequired()->end()
                                ->scalarNode('name')->isRequired()->cannotBeEmpty()->end()
                                ->scalarNode('email')->isRequired()->cannotBeEmpty()->end()
                            ->end()
                        ->end()
                    ->end()
                ->end()
            ->end();
        // @formatter:on
        return $rootNode;
    }
}
