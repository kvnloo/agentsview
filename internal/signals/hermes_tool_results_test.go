package signals

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHermesEventStatusDrivesToolHealthAndRunawayLoopWithoutResultContent(t *testing.T) {
	// Under archive_content="transcripts", InputJSON and ResultContent are
	// stripped; EventStatus retained on tool_result_events must still drive
	// IsFailure, ClassifyToolOutcome, ComputeToolHealth, and RunawayToolLoopSpan.
	rows := make([]ToolCallRow, 0, 12)
	for i := range 12 {
		status := "completed"
		switch {
		case i >= 2 && i < 6:
			status = "errored"
		case i >= 6 && i < 9:
			status = "denied"
		case i == 9:
			status = "cancelled"
		}
		rows = append(rows, ToolCallRow{
			ToolName:            "terminal",
			Category:            "Bash",
			MessageOrdinal:      i + 1,
			CallIndex:           0,
			ToolUseID:           "hermes-call",
			ResultContentLength: 64,
			EventStatus:         status,
		})
	}

	assert.False(t, IsFailure(rows[0]))
	assert.True(t, IsFailure(rows[2]))
	assert.True(t, IsFailure(rows[6]))
	assert.True(t, IsFailure(rows[9]))
	assert.Equal(t, ToolOutcomeErrored, ClassifyToolOutcome(rows[2]))
	assert.Equal(t, ToolOutcomeErrored, ClassifyToolOutcome(rows[6]))

	health := ComputeToolHealth(rows)
	assert.Equal(t, 8, health.FailureSignalCount)
	assert.Equal(t, 8, health.ConsecutiveFailureMax)

	_, _, spanLen, ok := RunawayToolLoopSpan(rows)
	require.True(t, ok, "8 failures across 12 Hermes calls must flag runaway tool loop")
	assert.Equal(t, 12, spanLen)
}
