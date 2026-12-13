package trip

import (
	"context"
	"fmt"

	"github.com/google/uuid"
)

func (r *Repository) TryMarkCommandProcessed(ctx context.Context, commandID, tripID uuid.UUID) (bool, error) {
	const query = `
		INSERT INTO processed_commands (command_id, trip_id)
		VALUES ($1, $2)
		ON CONFLICT (command_id) DO NOTHING
	`

	result, err := r.executor(ctx).Exec(ctx, query, commandID, tripID)
	if err != nil {
		return false, fmt.Errorf("mark command processed: %w", err)
	}
	return result.RowsAffected() == 1, nil
}
