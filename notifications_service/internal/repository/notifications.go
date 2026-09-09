package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/vladlim/notifications/notifications_service/internal/service/notification"
)

func (p *postgres) ClaimNotification(
	ctx context.Context,
	idempotencyKey uuid.UUID,
	payloadHash string,
	leaseDuration time.Duration,
) (uuid.UUID, bool, error) {
	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return uuid.Nil, false, fmt.Errorf("begin claim transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	processingToken := uuid.New()
	commandTag, err := tx.Exec(ctx, `
		INSERT INTO notification_inbox (
			idempotency_key,
			payload_hash,
			status,
			processing_token,
			lease_until,
			attempts
		)
		VALUES ($1, $2, 'processing', $3, now() + ($4 * interval '1 microsecond'), 1)
		ON CONFLICT (idempotency_key) DO NOTHING
	`, idempotencyKey, payloadHash, processingToken, leaseDuration.Microseconds())
	if err != nil {
		return uuid.Nil, false, fmt.Errorf("insert inbox record: %w", err)
	}

	if commandTag.RowsAffected() == 1 {
		if err := tx.Commit(ctx); err != nil {
			return uuid.Nil, false, fmt.Errorf("commit new inbox claim: %w", err)
		}
		return processingToken, true, nil
	}

	var (
		storedHash  string
		status      string
		leaseActive bool
	)
	if err := tx.QueryRow(ctx, `
		SELECT payload_hash, status, COALESCE(lease_until > now(), false)
		FROM notification_inbox
		WHERE idempotency_key = $1
		FOR UPDATE
	`, idempotencyKey).Scan(&storedHash, &status, &leaseActive); err != nil {
		return uuid.Nil, false, fmt.Errorf("lock inbox record: %w", err)
	}

	if storedHash != payloadHash {
		return uuid.Nil, false, notification.ErrIdempotencyConflict
	}

	switch status {
	case "sent":
		if err := tx.Commit(ctx); err != nil {
			return uuid.Nil, false, fmt.Errorf("commit existing inbox claim: %w", err)
		}
		return uuid.Nil, false, nil

	case "failed":
		if err := tx.Commit(ctx); err != nil {
			return uuid.Nil, false, fmt.Errorf("commit failed inbox claim: %w", err)
		}
		return uuid.Nil, false, notification.ErrPreviouslyFailed

	case "processing":
		if leaseActive {
			if err := tx.Commit(ctx); err != nil {
				return uuid.Nil, false, fmt.Errorf("commit active inbox claim: %w", err)
			}
			return uuid.Nil, false, notification.ErrAlreadyProcessing
		}

		commandTag, err = tx.Exec(ctx, `
			UPDATE notification_inbox
			SET processing_token = $2,
				lease_until = now() + ($3 * interval '1 microsecond'),
				attempts = attempts + 1,
				last_error = NULL,
				updated_at = now()
			WHERE idempotency_key = $1
			  AND status = 'processing'
		`, idempotencyKey, processingToken, leaseDuration.Microseconds())
		if err != nil {
			return uuid.Nil, false, fmt.Errorf("reclaim expired inbox record: %w", err)
		}
		if commandTag.RowsAffected() != 1 {
			return uuid.Nil, false, fmt.Errorf("reclaim expired inbox record: expected one updated row")
		}

		if err := tx.Commit(ctx); err != nil {
			return uuid.Nil, false, fmt.Errorf("commit reclaimed inbox record: %w", err)
		}
		return processingToken, true, nil

	default:
		return uuid.Nil, false, fmt.Errorf("unknown inbox status %q", status)
	}
}

func (p *postgres) MarkNotificationSent(
	ctx context.Context,
	idempotencyKey uuid.UUID,
	processingToken uuid.UUID,
) error {
	commandTag, err := p.pool.Exec(ctx, `
		UPDATE notification_inbox
		SET status = 'sent',
			processed_at = now(),
			lease_until = NULL,
			updated_at = now()
		WHERE idempotency_key = $1
		  AND processing_token = $2
		  AND status = 'processing'
	`, idempotencyKey, processingToken)
	if err != nil {
		return fmt.Errorf("mark notification sent: %w", err)
	}
	if commandTag.RowsAffected() != 1 {
		return fmt.Errorf("mark notification sent: inbox claim is no longer owned")
	}
	return nil
}

func (p *postgres) MarkNotificationFailed(
	ctx context.Context,
	idempotencyKey uuid.UUID,
	processingToken uuid.UUID,
	processErr error,
) error {
	commandTag, err := p.pool.Exec(ctx, `
		UPDATE notification_inbox
		SET status = 'failed',
			last_error = $3,
			lease_until = NULL,
			updated_at = now()
		WHERE idempotency_key = $1
		  AND processing_token = $2
		  AND status = 'processing'
	`, idempotencyKey, processingToken, processErr.Error())
	if err != nil {
		return fmt.Errorf("mark notification failed: %w", err)
	}
	if commandTag.RowsAffected() != 1 {
		return fmt.Errorf("mark notification failed: inbox claim is no longer owned")
	}
	return nil
}

func (p *postgres) ReleaseNotification(
	ctx context.Context,
	idempotencyKey uuid.UUID,
	processingToken uuid.UUID,
) error {
	commandTag, err := p.pool.Exec(ctx, `
		UPDATE notification_inbox
		SET lease_until = now(),
			updated_at = now()
		WHERE idempotency_key = $1
		  AND processing_token = $2
		  AND status = 'processing'
	`, idempotencyKey, processingToken)
	if err != nil {
		return fmt.Errorf("release notification claim: %w", err)
	}
	if commandTag.RowsAffected() != 1 {
		return fmt.Errorf("release notification claim: inbox claim is no longer owned")
	}
	return nil
}
