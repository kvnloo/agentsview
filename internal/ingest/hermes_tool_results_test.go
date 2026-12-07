package ingest_test

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	_ "github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/dbtest"
	"go.kenn.io/agentsview/internal/ingest"
	"go.kenn.io/agentsview/internal/parser"
)

func createHermesLoopStateDB(t *testing.T, root string) {
	t.Helper()
	conn, err := sql.Open("sqlite3", filepath.Join(root, "state.db"))
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	_, err = conn.ExecContext(t.Context(), `
		CREATE TABLE sessions (
			id TEXT PRIMARY KEY, source TEXT NOT NULL, model TEXT,
			parent_session_id TEXT, started_at REAL NOT NULL, ended_at REAL,
			message_count INTEGER DEFAULT 0, input_tokens INTEGER DEFAULT 0,
			output_tokens INTEGER DEFAULT 0, cache_read_tokens INTEGER DEFAULT 0,
			cache_write_tokens INTEGER DEFAULT 0, reasoning_tokens INTEGER DEFAULT 0,
			estimated_cost_usd REAL, actual_cost_usd REAL,
			cost_status TEXT, cost_source TEXT, title TEXT, api_call_count INTEGER DEFAULT 0
		);
		CREATE TABLE messages (
			id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT NOT NULL,
			role TEXT NOT NULL, content TEXT, tool_call_id TEXT, tool_calls TEXT,
			tool_name TEXT, timestamp REAL NOT NULL, finish_reason TEXT,
			reasoning TEXT, reasoning_content TEXT, reasoning_details TEXT,
			codex_reasoning_items TEXT, codex_message_items TEXT
		);
		INSERT INTO sessions (id, source, model, started_at, ended_at, message_count)
		VALUES ('local-loop-session', 'cli', 'gpt-5.4', 1778767200.0, 1778767300.0, 26);
		INSERT INTO messages (session_id, role, content, timestamp)
		VALUES ('local-loop-session', 'user', 'fix the failing build in main.go and run tests', 1778767201.0);
	`)
	require.NoError(t, err)

	// Insert 12 tool turns: 4 successful, 5 nonzero-exit terminal failures,
	// 3 blocked/denied approval calls -> triggers tool_result_events=12,
	// tool_failure_signal_count=8, runaway_tool_loop_count=1 under BOTH full
	// and transcripts archive_content policies.
	ts := 1778767202.0
	for i := range 12 {
		callID := fmt.Sprintf("toolu_hermes_%02d", i)
		toolCalls := fmt.Sprintf(
			`[{"id":%q,"call_id":%q,"type":"function","function":{"name":"terminal","arguments":"{\"command\":\"go test ./...\"}"}}]`,
			callID, callID,
		)
		var toolOutput string
		switch {
		case i < 4:
			toolOutput = `{"output":"ok","exit_code":0,"error":null}`
		case i < 9:
			toolOutput = `{"output":"FAIL","exit_code":1,"error":null}` + "\n\n[Tool loop warning: same_tool_failure_warning]"
		default:
			toolOutput = `{"output":"","exit_code":-1,"status":"blocked","error":"BLOCKED: matches deny rule"}`
		}
		_, err = conn.ExecContext(t.Context(),
			`INSERT INTO messages (session_id, role, content, tool_call_id, tool_calls, tool_name, timestamp) VALUES (?, 'assistant', '', NULL, ?, NULL, ?)`,
			"local-loop-session", toolCalls, ts,
		)
		require.NoError(t, err)
		ts += 1.0
		_, err = conn.ExecContext(t.Context(),
			`INSERT INTO messages (session_id, role, content, tool_call_id, tool_calls, tool_name, timestamp) VALUES (?, 'tool', ?, ?, NULL, 'terminal', ?)`,
			"local-loop-session", toolOutput, callID, ts,
		)
		require.NoError(t, err)
		ts += 1.0
	}
}

func TestHermesStateDBEmitsToolResultEventsAndSignalsUnderBothArchivePolicies(t *testing.T) {
	for _, policy := range []config.ArchiveContent{
		config.ArchiveContentFull,
		config.ArchiveContentTranscripts,
	} {
		t.Run(string(policy), func(t *testing.T) {
			root := t.TempDir()
			createHermesLoopStateDB(t, root)

			provider, ok := parser.NewProvider(parser.AgentHermes, parser.ProviderConfig{
				Roots:   []string{root},
				Machine: "local",
			})
			require.True(t, ok)

			sources, err := provider.Discover(t.Context())
			require.NoError(t, err)
			require.Len(t, sources, 1)

			outcome, err := provider.Parse(t.Context(), parser.ParseRequest{Source: sources[0]})
			require.NoError(t, err)
			require.Len(t, outcome.Results, 1)

			opts := ingest.ContentOptions{ArchiveContent: policy}
			candidate, err := ingest.PrepareCandidate(t.Context(), outcome.Results[0].Result, opts)
			require.NoError(t, err)
			prepared, err := ingest.Finalize(t.Context(), candidate, opts)
			require.NoError(t, err)

			assert.Equal(t, 8, prepared.Signals.ToolFailureSignalCount)
			assert.Equal(t, 8, prepared.Signals.ConsecutiveFailureMax)
			assert.Equal(t, 8, prepared.Signals.FinalFailureStreak)
			assert.Equal(t, 1, prepared.Signals.QualitySignals.RunawayToolLoopCount)

			database := dbtest.OpenTestDB(t)
			database.SetArchiveContent(policy)
			written, err := database.WriteSessionBatch([]db.SessionBatchWrite{{
				Session:  prepared.Session,
				Messages: prepared.Messages,
				Signals:  prepared.Signals,
			}})
			require.NoError(t, err)
			require.Empty(t, written.Errors)

			stored, err := database.GetMessages(t.Context(), prepared.Session.ID, 0, 100, true)
			require.NoError(t, err)
			eventStatuses := make(map[string]int)
			totalEvents := 0
			for _, msg := range stored {
				for _, call := range msg.ToolCalls {
					for _, ev := range call.ResultEvents {
						totalEvents++
						assert.Equal(t, "tool_result", ev.Source)
						eventStatuses[ev.Status]++
						if policy == config.ArchiveContentTranscripts {
							assert.Empty(t, ev.Content, "transcripts policy must strip event payload text while keeping status")
						}
					}
				}
			}
			assert.Equal(t, 12, totalEvents)
			assert.Equal(t, 4, eventStatuses["completed"])
			assert.Equal(t, 5, eventStatuses["errored"])
			assert.Equal(t, 3, eventStatuses["denied"])

			sess, err := database.GetSessionFull(t.Context(), prepared.Session.ID)
			require.NoError(t, err)
			assert.Equal(t, 8, sess.ToolFailureSignalCount)
			assert.Equal(t, 1, sess.RunawayToolLoopCount)
		})
	}
}

func TestHermesJSONLEmitsToolResultEventsAndSignals(t *testing.T) {
	root := t.TempDir()
	sessionsDir := filepath.Join(root, "sessions")
	require.NoError(t, os.MkdirAll(sessionsDir, 0o755))
	raw := `{"role":"session_meta","platform":"cli","timestamp":"2026-12-07T10:00:00"}
{"role":"user","content":"verify deployment in app.go","timestamp":"2026-12-07T10:00:01"}
{"role":"assistant","content":"","tool_calls":[{"id":"c1","function":{"name":"terminal","arguments":"{\"command\":\"go test\"}"}}],"timestamp":"2026-12-07T10:00:02"}
{"role":"tool","tool_call_id":"c1","content":"{\"output\":\"FAIL\",\"exit_code\":1,\"error\":null}","timestamp":"2026-12-07T10:00:03"}
{"role":"assistant","content":"","tool_calls":[{"id":"c2","function":{"name":"kanban_complete","arguments":"{}"}}],"timestamp":"2026-12-07T10:00:04"}
{"role":"tool","tool_call_id":"c2","content":"{\"error\":\"BLOCKED by done-gate\"}","timestamp":"2026-12-07T10:00:05"}
{"role":"assistant","content":"","tool_calls":[{"id":"c3","function":{"name":"terminal","arguments":"{\"command\":\"go test\"}"}}],"timestamp":"2026-12-07T10:00:06"}
{"role":"tool","tool_call_id":"c3","content":"{\"output\":\"PASS\",\"exit_code\":0,\"error\":null}","timestamp":"2026-12-07T10:00:07"}
`
	require.NoError(t, os.WriteFile(filepath.Join(sessionsDir, "20261207_100000_deadbeef.jsonl"), []byte(raw), 0o600))

	provider, ok := parser.NewProvider(parser.AgentHermes, parser.ProviderConfig{
		Roots:   []string{sessionsDir},
		Machine: "local",
	})
	require.True(t, ok)
	sources, err := provider.Discover(t.Context())
	require.NoError(t, err)
	require.Len(t, sources, 1)
	outcome, err := provider.Parse(t.Context(), parser.ParseRequest{Source: sources[0]})
	require.NoError(t, err)
	require.Len(t, outcome.Results, 1)

	opts := ingest.ContentOptions{ArchiveContent: config.ArchiveContentTranscripts}
	candidate, err := ingest.PrepareCandidate(t.Context(), outcome.Results[0].Result, opts)
	require.NoError(t, err)
	prepared, err := ingest.Finalize(t.Context(), candidate, opts)
	require.NoError(t, err)

	assert.Equal(t, 2, prepared.Signals.ToolFailureSignalCount)
	assert.Equal(t, 2, prepared.Signals.ConsecutiveFailureMax)
	assert.Equal(t, 0, prepared.Signals.FinalFailureStreak)

	var statuses []string
	for _, msg := range prepared.Messages {
		for _, call := range msg.ToolCalls {
			require.Len(t, call.ResultEvents, 1)
			assert.Equal(t, "tool_result", call.ResultEvents[0].Source)
			statuses = append(statuses, call.ResultEvents[0].Status)
		}
	}
	assert.Equal(t, []string{"errored", "denied", "completed"}, statuses)
}
