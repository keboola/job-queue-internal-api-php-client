<?php

declare(strict_types=1);

namespace Keboola\JobQueueInternalClient\Exception;

use LogicException;

/**
 * A job whose token source is `minted` stores no Storage token; its token comes from the job authority at the start
 * of the job.
 */
class MintedJobTokenException extends LogicException
{
}
