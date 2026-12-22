<?php

declare(strict_types=1);

namespace Keboola\JobQueueInternalClient\Exception;

use LogicException;

/**
 * A job with a job authority stores no Storage token (D97): whoever needs a credential for it gets it from the
 * authority.
 */
class JobHasNoStoredTokenException extends LogicException
{
}
