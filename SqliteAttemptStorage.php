<?php

declare(strict_types=1);

namespace GalacticShrine\Ender\Bridge\SQLiteRateLimiter;

use GalacticShrine\Translation\Contracts\ExceptionMessages;
use GalacticShrine\Ender\RateLimiter\RateLimitDecision;
use GalacticShrine\Ender\RateLimiter\Storage\AttemptStorageInterface;
use PDO;
use Throwable;

/** Single-host SQLite atomic fixed-window counters across PHP processes. */
final class SqliteAttemptStorage implements AttemptStorageInterface
{
    public function __construct(private readonly PDO $Database)
    {
        if ($Database->getAttribute(PDO::ATTR_DRIVER_NAME) !== 'sqlite') {
            $Exception = new \InvalidArgumentException('SQLite PDO connection required.');
            if (class_exists(ExceptionMessages::class)) {
                ExceptionMessages::Attach(
                    $Exception,
                    'ender.rate_limit.storage_incompatible',
                );
            }
            throw $Exception;
        }
        $Database->setAttribute(PDO::ATTR_ERRMODE, PDO::ERRMODE_EXCEPTION);
        $Database->exec('PRAGMA busy_timeout = 5000');
        $Database->exec('CREATE TABLE IF NOT EXISTS ender_rate_attempts (
            attempt_key TEXT PRIMARY KEY NOT NULL,
            count INTEGER NOT NULL,
            reset_at INTEGER NOT NULL
        )');
        $Database->exec('CREATE INDEX IF NOT EXISTS idx_ender_rate_reset ON ender_rate_attempts(reset_at)');
    }

    public function Consume(string $Key, int $Limit, int $WindowSeconds, int $Now): RateLimitDecision
    {
        if ($this->Database->inTransaction()) {
            $Exception = new \LogicException('Rate limiter manages its own SQLite transactions.');
            if (class_exists(ExceptionMessages::class)) {
                ExceptionMessages::Attach(
                    $Exception,
                    'ender.rate_limit.storage_busy',
                );
            }
            throw $Exception;
        }
        $this->Database->exec('BEGIN IMMEDIATE');
        try {
            $Get = $this->Database->prepare('SELECT count, reset_at FROM ender_rate_attempts WHERE attempt_key = :key');
            $Get->execute(['key' => $Key]);
            $Row = $Get->fetch(PDO::FETCH_ASSOC);
            $Get->closeCursor();
            if ($Row === false || $Now >= (int) $Row['reset_at']) {
                $Count = 1;
                $ResetAt = $Now + $WindowSeconds;
                $Put = $this->Database->prepare('INSERT INTO ender_rate_attempts(attempt_key,count,reset_at)
                    VALUES (:key, :count, :reset)
                    ON CONFLICT(attempt_key) DO UPDATE SET count=excluded.count,reset_at=excluded.reset_at');
                $Put->execute(['key' => $Key, 'count' => $Count, 'reset' => $ResetAt]);
                $Allowed = true;
            } else {
                $Count = (int) $Row['count'];
                $ResetAt = (int) $Row['reset_at'];
                $Allowed = $Count < $Limit;
                if ($Allowed) {
                    ++$Count;
                    $Update = $this->Database->prepare('UPDATE ender_rate_attempts SET count = :count WHERE attempt_key = :key');
                    $Update->execute(['count' => $Count, 'key' => $Key]);
                }
            }
            $this->Database->commit();
            return new RateLimitDecision($Allowed, $Limit, max(0, $Limit - $Count),
                $Allowed ? 0 : max(1, $ResetAt - $Now), $ResetAt);
        } catch (Throwable $Error) {
            if ($this->Database->inTransaction()) { $this->Database->rollBack(); }
            throw $Error;
        }
    }

    public function Reset(string $Key): void
    {
        $Delete = $this->Database->prepare('DELETE FROM ender_rate_attempts WHERE attempt_key = :key');
        $Delete->execute(['key' => $Key]);
    }

    public function PruneExpired(int $Now): int
    {
        $Delete = $this->Database->prepare('DELETE FROM ender_rate_attempts WHERE reset_at <= :now');
        $Delete->execute(['now' => $Now]);
        return $Delete->rowCount();
    }
}
