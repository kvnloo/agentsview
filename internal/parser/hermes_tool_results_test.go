package parser

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	_ "github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClassifyHermesToolResultStatus(t *testing.T) {
	tests := []struct {
		name    string
		content string
		want    string
	}{
		{
			name:    "empty",
			content: "   ",
			want:    "",
		},
		{
			name:    "terminal_success",
			content: `{"output":"ok\n","exit_code":0,"error":null,"cwd":"/tmp"}`,
			want:    "completed",
		},
		{
			name:    "terminal_nonzero_exit",
			content: `{"output":"test failed","exit_code":1,"error":null}`,
			want:    "errored",
		},
		{
			name:    "terminal_timeout_with_trailing_hook_warning",
			content: "{\"output\":\"[Command timed out after 180s]\",\"exit_code\":124,\"error\":null}\n\n[Tool loop warning: same_tool_failure_warning; count=3]",
			want:    "errored",
		},
		{
			name:    "terminal_blocked_deny_rule",
			content: `{"output":"","exit_code":-1,"status":"blocked","error":"BLOCKED: this command matches the user-defined deny rule 'find ~ *'"}`,
			want:    "denied",
		},
		{
			name:    "terminal_refusing_broad_root",
			content: `{"exit_code":-1,"status":"blocked","error":"Refusing to search /: it is a broad root"}`,
			want:    "denied",
		},
		{
			name:    "kanban_done_gate_blocked",
			content: `{"error":"BLOCKED by done-gate (kanban proof): no machine-checkable proof after your last edit."}`,
			want:    "denied",
		},
		{
			name:    "kanban_block_domain_status_not_failure",
			content: `{"ok":true,"task_id":"t_12345678","status":"blocked"}`,
			want:    "completed",
		},
		{
			name:    "kanban_create_ok_with_trailing_ledger_note",
			content: "{\"ok\":true,\"task_id\":\"t_87654321\",\"status\":\"ready\"}\n\nFailure ledger (at create): known failure.",
			want:    "completed",
		},
		{
			name:    "execute_code_error_status",
			content: `{"status":"error","output":"Traceback (most recent call last):\nRuntimeError: boom"}`,
			want:    "errored",
		},
		{
			name:    "execute_code_timeout",
			content: `{"status":"timeout","output":"timed out"}`,
			want:    "errored",
		},
		{
			name:    "process_manage_wait_poll_still_running",
			content: `{"status":"timeout","process_running":true,"timeout_note":"Wait window elapsed"}`,
			want:    "",
		},
		{
			name:    "patch_success_false",
			content: `{"success":false,"error":"Could not find a match for old_string"}`,
			want:    "errored",
		},
		{
			name:    "ok_false_without_error",
			content: `{"ok":false,"detail":"invalid state"}`,
			want:    "errored",
		},
		{
			name:    "is_error_true",
			content: `{"is_error":true,"output":"tool failed"}`,
			want:    "errored",
		},
		{
			name:    "cancelled_status",
			content: `{"status":"cancelled","error":"cancelled by user"}`,
			want:    "cancelled",
		},
		{
			name:    "generic_read_file_json",
			content: `{"content":"package main\n","total_lines":1}`,
			want:    "",
		},
		{
			name:    "pruned_terminal_exit_zero",
			content: "[terminal] ran `go test ./...` -> exit 0, 12 lines output — full result: ~/.hermes/cache/pruned/a.json",
			want:    "completed",
		},
		{
			name:    "pruned_terminal_exit_nonzero",
			content: "[terminal] ran `go test ./...` -> exit 2, 4 lines output | last: FAIL",
			want:    "errored",
		},
		{
			name:    "pruned_blocked_not_run",
			content: "[execute_code] BLOCKED, not run — full result: ~/.hermes/cache/pruned/b.json",
			want:    "denied",
		},
		{
			name:    "plain_text_blocked_prefix",
			content: "BLOCKED: approval required",
			want:    "denied",
		},
		{
			name:    "plain_text_error_prefix",
			content: "Error: file not found",
			want:    "errored",
		},
		{
			name:    "plain_text_normal",
			content: "hello world",
			want:    "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, classifyHermesToolResultStatus(tt.content))
		})
	}
}

func TestParseHermesToolResultsEmitSourceAndStatusAcrossFormats(t *testing.T) {
	t.Run("state_db", func(t *testing.T) {
		root := t.TempDir()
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
			VALUES ('sess-tools', 'cli', 'gpt-5.4', 1778767200.0, 1778767260.0, 7);
			INSERT INTO messages (session_id, role, content, tool_call_id, tool_calls, tool_name, timestamp) VALUES
			('sess-tools', 'user', 'run tests and complete task', NULL, NULL, NULL, 1778767201.0),
			('sess-tools', 'assistant', '', NULL,
				'[{"id":"c1","type":"function","function":{"name":"terminal","arguments":"{\"command\":\"go test\"}"}},{"call_id":"c2","type":"function","function":{"name":"terminal","arguments":"{\"command\":\"find ~ -name x\"}"}},{"id":"c3","type":"function","function":{"name":"terminal","arguments":"{\"command\":\"echo ok\"}"}}]',
				NULL, 1778767202.0),
			('sess-tools', 'tool', '{"output":"FAIL","exit_code":1,"error":null}', 'c1', NULL, 'terminal', 1778767203.0),
			('sess-tools', 'tool', '{"output":"","exit_code":-1,"status":"blocked","error":"BLOCKED: matches deny rule"}', 'c2', NULL, 'terminal', 1778767204.0),
			('sess-tools', 'tool', '{"output":"ok\n","exit_code":0,"error":null}', 'c3', NULL, 'terminal', 1778767205.0);
		`)
		require.NoError(t, err)

		results, err := parseHermesTestArchive(t, root, "", "local")
		require.NoError(t, err)
		require.Len(t, results, 1)
		msgs := results[0].Messages
		require.Len(t, msgs, 5)
		require.Len(t, msgs[1].ToolCalls, 3)
		assert.Equal(t, "c2", msgs[1].ToolCalls[1].ToolUseID, "call_id fallback must populate ToolUseID")

		want := []struct {
			id     string
			status string
		}{
			{"c1", "errored"},
			{"c2", "denied"},
			{"c3", "completed"},
		}
		for i, w := range want {
			require.Len(t, msgs[2+i].ToolResults, 1)
			tr := msgs[2+i].ToolResults[0]
			assert.Equal(t, w.id, tr.ToolUseID)
			assert.Equal(t, "tool_result", tr.Source)
			assert.Equal(t, w.status, tr.Status)
		}
	})

	t.Run("jsonl", func(t *testing.T) {
		root := t.TempDir()
		path := filepath.Join(root, "20261207_100000_abcd1234.jsonl")
		raw := `{"role":"session_meta","platform":"cli","timestamp":"2026-12-07T10:00:00"}
{"role":"user","content":"check status","timestamp":"2026-12-07T10:00:01"}
{"role":"assistant","content":"","tool_calls":[{"id":"j1","function":{"name":"terminal","arguments":"{\"command\":\"false\"}"}}],"timestamp":"2026-12-07T10:00:02"}
{"role":"tool","tool_call_id":"j1","content":"{\"output\":\"\",\"exit_code\":1,\"error\":null}","timestamp":"2026-12-07T10:00:03"}
`
		require.NoError(t, os.WriteFile(path, []byte(raw), 0o600))
		_, msgs, err := parseHermesTestSession(t, path, "proj", "local")
		require.NoError(t, err)
		require.Len(t, msgs, 3)
		require.Len(t, msgs[2].ToolResults, 1)
		assert.Equal(t, "tool_result", msgs[2].ToolResults[0].Source)
		assert.Equal(t, "errored", msgs[2].ToolResults[0].Status)
	})

	t.Run("json", func(t *testing.T) {
		root := t.TempDir()
		path := filepath.Join(root, "session_20261207_100100_efgh5678.json")
		raw := `{
			"platform":"cli",
			"messages":[
				{"role":"user","content":"run tool","timestamp":"2026-12-07T10:01:00"},
				{"role":"assistant","content":"","tool_calls":[{"id":"s1","function":{"name":"kanban_complete","arguments":"{}"}}],"timestamp":"2026-12-07T10:01:01"},
				{"role":"tool","tool_call_id":"s1","content":"{\"error\":\"BLOCKED by done-gate\"}","timestamp":"2026-12-07T10:01:02"}
			]
		}`
		require.NoError(t, os.WriteFile(path, []byte(raw), 0o600))
		_, msgs, err := parseHermesTestSession(t, path, "proj", "local")
		require.NoError(t, err)
		require.Len(t, msgs, 3)
		require.Len(t, msgs[2].ToolResults, 1)
		assert.Equal(t, "tool_result", msgs[2].ToolResults[0].Source)
		assert.Equal(t, "denied", msgs[2].ToolResults[0].Status)
	})
}
