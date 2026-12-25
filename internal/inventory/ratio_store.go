package inventory

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// RatioStore keeps each configuration's learned IndexRatio.
type RatioStore struct {
	db *sql.DB
}

// NewRatioStore returns a RatioStore. The schema must already be
// migrated.
func NewRatioStore(db *sql.DB) *RatioStore { return &RatioStore{db: db} }

// IndexRatio returns the index ratio the configuration's latest built
// run measured: the zero IndexRatio when none has been recorded.
func (s *RatioStore) IndexRatio(ctx context.Context, source, name string) (IndexRatio, error) {
	var r IndexRatio
	err := s.db.QueryRowContext(ctx,
		`SELECT file_format, ratio FROM index_ratios WHERE source = ? AND name = ?`, source, name,
	).Scan(&r.FileFormat, &r.Ratio)
	if errors.Is(err, sql.ErrNoRows) {
		return IndexRatio{}, nil
	}
	if err != nil {
		return IndexRatio{}, fmt.Errorf("get index ratio %s/%s: %w", source, name, err)
	}

	return r, nil
}

// RecordIndexRatio replaces the configuration's index ratio.
func (s *RatioStore) RecordIndexRatio(ctx context.Context, source, name string, r IndexRatio) error {
	_, err := s.db.ExecContext(ctx, `
        INSERT INTO index_ratios (source, name, file_format, ratio, updated_at)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(source, name) DO UPDATE SET
            file_format = excluded.file_format,
            ratio       = excluded.ratio,
            updated_at  = excluded.updated_at`,
		source, name, r.FileFormat, r.Ratio, time.Now().Unix(),
	)
	if err != nil {
		return fmt.Errorf("record index ratio %s/%s: %w", source, name, err)
	}

	return nil
}
