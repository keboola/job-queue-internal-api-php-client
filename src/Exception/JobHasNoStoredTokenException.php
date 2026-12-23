<?php

declare(strict_types=1);

namespace Keboola\JobQueueInternalClient\Exception;

use LogicException;

/**
 * A job whose token source is `minted` stores no Storage token: whoever needs a credential for it gets it from
 * the job authority.
 */
class JobHasNoStoredTokenException extends LogicException
{
}
