<?php

declare(strict_types=1);

namespace Keboola\JobQueueInternalClient\JobFactory;

use Symfony\Component\Config\Definition\Builder\ArrayNodeDefinition;
use Symfony\Component\Config\Definition\Builder\TreeBuilder;

/**
 * A new job created with a Storage client factory instead of a token.
 */
class TokenlessNewJobDefinition extends NewJobDefinition
{
    protected function getRootDefinition(TreeBuilder $treeBuilder): ArrayNodeDefinition
    {
        $rootNode = parent::getRootDefinition($treeBuilder);
        // redefining the node drops the requirement
        $rootNode->children()->scalarNode('#tokenString')->cannotBeEmpty()->end();

        return $rootNode;
    }
}
