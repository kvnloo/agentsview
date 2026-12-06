package db_test

import (
	"database/sql"
	"path/filepath"
	"strings"
	"testing"

	_ "github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/dbtest"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/sync"
)

func TestHermesNativeAssistantReasoningDoesNotBloatFTSOrTrigram(t *testing.T) {
	ctx := t.Context()
	hermesRoot := t.TempDir()
	statePath := filepath.Join(hermesRoot, "state.db")

	sig := strings.Repeat("Q3J5cHRvU2lnbmF0dXJlQmxvYg==", 64)
	encryptedCodex := strings.Repeat("Q29kZXhFbmNyeXB0ZWRCbG9i", 64)
	nativeWithThinking := `[{"type":"claude-subscription-directsdk-experimental.native_assistant","version":1,"messages":[{"type":"message","role":"assistant","content":[{"type":"thinking","thinking":"Evaluating storage layout carefully.","signature":"` + sig + `"},{"type":"text","text":"Storage audit complete and clean."}]}],"projection":{"content":"Storage audit complete and clean."}}]`
	nativeNoThinking := `[{"type":"claude-subscription-directsdk-experimental.native_assistant","version":1,"messages":[{"type":"message","role":"assistant","content":[{"type":"text","text":"Second clean assistant response."}]}],"projection":{"content":"Second clean assistant response."}}]`
	codexReasoning := `[{"type":"reasoning","id":"rs_99","encrypted_content":"` + encryptedCodex + `","summary":[{"type":"summary_text","text":"Codex summary thought."}]}]`

	rawDB, err := sql.Open("sqlite3", statePath)
	require.NoError(t, err)
	defer func() { _ = rawDB.Close() }()

	_, err = rawDB.ExecContext(ctx, `
		CREATE TABLE sessions (
			id TEXT PRIMARY KEY,
			source TEXT NOT NULL,
			model TEXT,
			parent_session_id TEXT,
			started_at REAL NOT NULL,
			ended_at REAL,
			message_count INTEGER DEFAULT 0,
			tool_call_count INTEGER DEFAULT 0,
			input_tokens INTEGER DEFAULT 0,
			output_tokens INTEGER DEFAULT 0,
			cache_read_tokens INTEGER DEFAULT 0,
			cache_write_tokens INTEGER DEFAULT 0,
			reasoning_tokens INTEGER DEFAULT 0,
			estimated_cost_usd REAL,
			actual_cost_usd REAL,
			cost_status TEXT,
			cost_source TEXT,
			title TEXT,
			api_call_count INTEGER DEFAULT 0
		);
		CREATE TABLE messages (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			session_id TEXT NOT NULL,
			role TEXT NOT NULL,
			content TEXT,
			tool_call_id TEXT,
			tool_calls TEXT,
			tool_name TEXT,
			timestamp REAL NOT NULL,
			finish_reason TEXT,
			reasoning TEXT,
			reasoning_content TEXT,
			reasoning_details TEXT,
			codex_reasoning_items TEXT,
			codex_message_items TEXT
		);
		CREATE TABLE session_model_usage (
			session_id TEXT NOT NULL,
			model TEXT NOT NULL,
			input_tokens INTEGER DEFAULT 0,
			output_tokens INTEGER DEFAULT 0,
			cache_read_tokens INTEGER DEFAULT 0,
			cache_write_tokens INTEGER DEFAULT 0,
			reasoning_tokens INTEGER DEFAULT 0,
			estimated_cost_usd REAL,
			actual_cost_usd REAL,
			cost_status TEXT,
			cost_source TEXT
		);
		INSERT INTO sessions (id, source, model, started_at, ended_at, message_count, title)
		VALUES ('20261206_120000_bloat01', 'cli', 'claude-sonnet-5', 1796558400.0, 1796558500.0, 5, 'Storage bloat regression');
		INSERT INTO messages (session_id, role, content, timestamp, reasoning_details, codex_reasoning_items) VALUES
			('20261206_120000_bloat01', 'user', 'Audit the archive storage footprint', 1796558401.0, NULL, NULL),
			('20261206_120000_bloat01', 'assistant', 'Storage audit complete and clean.', 1796558402.0, ?, NULL),
			('20261206_120000_bloat01', 'user', 'Show the remaining results', 1796558402.5, NULL, NULL),
			('20261206_120000_bloat01', 'assistant', 'Second clean assistant response.', 1796558403.0, ?, NULL),
			('20261206_120000_bloat01', 'assistant', 'Third reply after codex reasoning.', 1796558404.0, NULL, ?);
	`, nativeWithThinking, nativeNoThinking, codexReasoning)
	require.NoError(t, err)
	require.NoError(t, rawDB.Close())

	archive := dbtest.OpenTestDB(t)
	engine := sync.NewEngine(ctx, archive, sync.EngineConfig{
		AgentDirs: map[parser.AgentType][]string{
			parser.AgentHermes: {hermesRoot},
		},
		Machine: "local",
	})
	t.Cleanup(engine.Close)

	stats := engine.SyncAll(ctx, nil)
	require.Equal(t, 1, stats.Synced)

	sessionID := "hermes:20261206_120000_bloat01"
	msgs, err := archive.GetAllMessages(ctx, sessionID)
	require.NoError(t, err)
	require.Len(t, msgs, 5)

	// 1. Verify stored rows have clean content, dialogue_text, and thinking_text without raw JSON or signatures.
	assert.Equal(t, "Audit the archive storage footprint", msgs[0].Content)
	assert.Equal(t, new("Audit the archive storage footprint"), msgs[0].DialogueText)

	assert.True(t, msgs[1].HasThinking)
	assert.Equal(t, "Evaluating storage layout carefully.", msgs[1].ThinkingText)
	assert.Equal(t, new("Storage audit complete and clean."), msgs[1].DialogueText)
	assert.Equal(t, "[Thinking]\nEvaluating storage layout carefully.\n[/Thinking]\nStorage audit complete and clean.", msgs[1].Content)

	assert.Equal(t, "Show the remaining results", msgs[2].Content)
	assert.Equal(t, new("Show the remaining results"), msgs[2].DialogueText)

	assert.False(t, msgs[3].HasThinking)
	assert.Empty(t, msgs[3].ThinkingText)
	assert.Equal(t, "Second clean assistant response.", msgs[3].Content)
	assert.Equal(t, new("Second clean assistant response."), msgs[3].DialogueText)

	assert.True(t, msgs[4].HasThinking)
	assert.Equal(t, "Codex summary thought.", msgs[4].ThinkingText)
	assert.Equal(t, new("Third reply after codex reasoning."), msgs[4].DialogueText)

	for _, m := range msgs {
		for _, forbidden := range []string{"native_assistant", sig, encryptedCodex, "encrypted_content"} {
			assert.NotContains(t, m.Content, forbidden)
			assert.NotContains(t, m.ThinkingText, forbidden)
			if m.DialogueText != nil {
				assert.NotContains(t, *m.DialogueText, forbidden)
			}
		}
	}

	// 2. Verify clean dialogue IS searchable via messages_fts (both Search and SearchContent).
	for _, tc := range []struct {
		query   string
		ordinal int
	}{
		{"Audit the archive storage footprint", 0},
		{"Storage audit complete and clean", 1},
		{"Second clean assistant response", 3},
		{"Third reply after codex reasoning", 4},
	} {
		page, err := archive.Search(ctx, db.SearchFilter{Query: tc.query})
		require.NoError(t, err, tc.query)
		require.Len(t, page.Results, 1, tc.query)
		assert.Equal(t, sessionID, page.Results[0].SessionID)

		contentPage, err := archive.SearchContent(ctx, db.ContentSearchFilter{
			Pattern: `"` + tc.query + `"`, Mode: "fts", Sources: []string{"messages"}, Limit: 10,
		})
		require.NoError(t, err, tc.query)
		require.Len(t, contentPage.Matches, 1, tc.query)
		assert.Equal(t, tc.ordinal, contentPage.Matches[0].Ordinal, tc.query)
	}

	// 3. Verify messages_fts does NOT double-index content+rendered and does NOT index thinking or signatures.
	var nonEmptyRendered int
	require.NoError(t, archive.Reader().QueryRowContext(ctx,
		`SELECT count(*) FROM message_search_content v JOIN messages m ON m.id = v.id WHERE m.session_id = ? AND v.rendered <> ''`,
		sessionID,
	).Scan(&nonEmptyRendered))
	assert.Zero(t, nonEmptyRendered, "Hermes messages without inline tool renderings must not double-index rendered")

	trigramAND := func(s string) string {
		r := []rune(s)
		if len(r) > 9 {
			r = r[:9]
		}
		var parts []string
		for i := 0; i+3 <= len(r); i++ {
			parts = append(parts, `"`+string(r[i:i+3])+`"`)
		}
		return strings.Join(parts, " AND ")
	}

	for _, forbidden := range []string{"native_assistant", "Evaluating storage layout", "Codex summary thought", sig[:24], encryptedCodex[:24]} {
		var ftsHits int
		require.NoError(t, archive.Reader().QueryRowContext(ctx,
			"SELECT count(*) FROM messages_fts WHERE messages_fts MATCH ?",
			db.PrepareFTSQuery(forbidden),
		).Scan(&ftsHits))
		assert.Zero(t, ftsHits, "messages_fts must not index %q", forbidden)

		// Also verify message_trigram_fts does NOT contain these trigrams.
		var trigHits int
		require.NoError(t, archive.Reader().QueryRowContext(ctx,
			`SELECT count(*) FROM message_trigram_fts WHERE message_trigram_fts MATCH ?`,
			trigramAND(forbidden),
		).Scan(&trigHits))
		assert.Zero(t, trigHits, "message_trigram_fts must not index %q", forbidden)

		subPage, err := archive.SearchContent(ctx, db.ContentSearchFilter{
			Pattern: `"` + forbidden + `"`, Mode: "substring", Sources: []string{"messages"}, Limit: 10,
		})
		require.NoError(t, err)
		assert.Empty(t, subPage.Matches, "literal substring search on messages must not match %q", forbidden)
	}

	// 4. Verify human-readable thinking IS searchable via thinking source, while signatures are absent.
	thinkingPage, err := archive.SearchContent(ctx, db.ContentSearchFilter{
		Pattern: "Evaluating storage layout", Mode: "substring", Sources: []string{"thinking"}, Limit: 10,
	})
	require.NoError(t, err)
	require.Len(t, thinkingPage.Matches, 1)
	assert.Equal(t, "thinking", thinkingPage.Matches[0].Location)

	var sigInThinking int
	require.NoError(t, archive.Reader().QueryRowContext(ctx,
		`SELECT count(*) FROM thinking_trigram_fts WHERE thinking_trigram_fts MATCH ?`,
		trigramAND(sig[:12]),
	).Scan(&sigInThinking))
	assert.Zero(t, sigInThinking, "thinking_trigram_fts must not index base64 signatures")
}
