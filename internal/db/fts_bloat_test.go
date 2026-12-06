package db

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/config"
)

func TestMessagesFTSNoDoubleIndexingAndStripsThinking(t *testing.T) {
	d := testDB(t)
	ctx := t.Context()
	requireFTS(t, d)

	seedSearchSession(t, d, "s1", "proj", nil)
	sig := strings.Repeat("U2lnbmF0dXJlQmFzZTY0", 16)
	insertMessages(t, d,
		// Plain message: dialogue equals content (deduplicated to NULL + dialogue_is_content=1).
		Message{
			SessionID: "s1", Ordinal: 0, Role: "user",
			Content:      "plain dialogue needle",
			DialogueText: new("plain dialogue needle"),
		},
		// Classified assistant with [Thinking] and clean dialogue (no inline tool renderings).
		Message{
			SessionID: "s1", Ordinal: 1, Role: "assistant",
			Content:      "[Thinking]\nprivate reasoning " + sig + "\n[/Thinking]\nclean assistant reply",
			ThinkingText: "private reasoning",
			DialogueText: new("clean assistant reply"),
			HasThinking:  true,
		},
		// Legacy unclassified row (dialogue_text IS NULL) containing raw [Thinking]...[/Thinking].
		Message{
			SessionID: "s1", Ordinal: 2, Role: "assistant",
			Content:     "[Thinking]\nlegacy_raw_json_blob " + sig + "\n[/Thinking]\nlegacy visible reply",
			HasThinking: true,
		},
		// Classified assistant with [Thinking] AND inline tool rendering.
		Message{
			SessionID: "s1", Ordinal: 3, Role: "assistant",
			Content:      "alpha [Thinking]\nhidden_thought_block\n[/Thinking] beta [Bash: go test ./widget]",
			ThinkingText: "hidden_thought_block",
			DialogueText: new("alpha beta"),
			HasThinking:  true,
			HasToolUse:   true,
		},
	)

	// Verify message_search_content view emits empty rendered when identical to
	// content/dialogue, and strips [Thinking]...[/Thinking] everywhere.
	rows, err := d.getReader().QueryContext(ctx, `
		SELECT m.ordinal, v.content, v.rendered
		FROM message_search_content v
		JOIN messages m ON m.id = v.id
		WHERE m.session_id = 's1'
		ORDER BY m.ordinal`)
	require.NoError(t, err)
	defer rows.Close()

	type viewRow struct {
		ordinal  int
		content  string
		rendered string
	}
	var got []viewRow
	for rows.Next() {
		var r viewRow
		require.NoError(t, rows.Scan(&r.ordinal, &r.content, &r.rendered))
		got = append(got, r)
	}
	require.NoError(t, rows.Err())
	require.Len(t, got, 4)

	assert.Equal(t, "plain dialogue needle", got[0].content)
	assert.Empty(t, got[0].rendered, "plain message must not be double-indexed in rendered")

	assert.Equal(t, "clean assistant reply", got[1].content)
	assert.Empty(t, got[1].rendered, "thinking+dialogue message must not be double-indexed in rendered")

	assert.Equal(t, "\nlegacy visible reply", got[2].content)
	assert.Empty(t, got[2].rendered, "legacy row must not be double-indexed in rendered")

	assert.Equal(t, "alpha beta", got[3].content)
	assert.Equal(t, "alpha  beta [Bash: go test ./widget]", got[3].rendered)
	assert.NotContains(t, got[3].rendered, "hidden_thought_block")

	// Verify FTS5 integrity after insert.
	_, err = d.getWriter().ExecContext(ctx, "INSERT INTO messages_fts(messages_fts, rank) VALUES('integrity-check', 1)")
	require.NoError(t, err)
	requireSubstringIndexIntact(t, d)

	// Clean dialogue terms ARE searchable via messages_fts and d.Search.
	for _, q := range []string{"plain dialogue needle", "clean assistant reply", "legacy visible reply", "go test"} {
		page, err := d.Search(ctx, SearchFilter{Query: q})
		require.NoError(t, err, q)
		require.Len(t, page.Results, 1, q)
	}
	// Thinking blocks and base64 signatures are NEVER indexed in messages_fts or message_trigram_fts.
	for _, forbidden := range []string{"private reasoning", "legacy_raw_json_blob", "hidden_thought_block", sig} {
		var ftsCount int
		require.NoError(t, d.getReader().QueryRowContext(ctx,
			"SELECT count(*) FROM messages_fts WHERE messages_fts MATCH ?",
			PrepareFTSQuery(forbidden),
		).Scan(&ftsCount))
		assert.Zero(t, ftsCount, "messages_fts must not index %q", forbidden)

		trigQuery, ok := substringIndexQuery(forbidden)
		require.True(t, ok)
		var trigCount int
		require.NoError(t, d.getReader().QueryRowContext(ctx,
			"SELECT count(*) FROM message_trigram_fts WHERE message_trigram_fts MATCH ?",
			trigQuery,
		).Scan(&trigCount))
		assert.Zero(t, trigCount, "message_trigram_fts must not index %q", forbidden)
	}

	// Verify updates and deletes maintain FTS5 integrity cleanly.
	_, err = d.getWriter().ExecContext(ctx,
		`UPDATE messages SET content = ? WHERE session_id = 's1' AND ordinal = 2`,
		"[Thinking]\nupdated_secret\n[/Thinking]\nupdated_visible",
	)
	require.NoError(t, err)
	_, err = d.getWriter().ExecContext(ctx, "INSERT INTO messages_fts(messages_fts, rank) VALUES('integrity-check', 1)")
	require.NoError(t, err)
	requireSubstringIndexIntact(t, d)

	page, err := d.Search(ctx, SearchFilter{Query: "updated_visible"})
	require.NoError(t, err)
	require.Len(t, page.Results, 1)
	page, err = d.Search(ctx, SearchFilter{Query: "updated_secret"})
	require.NoError(t, err)
	assert.Empty(t, page.Results)

	require.NoError(t, d.DeleteSession(ctx, "s1"))
	_, err = d.getWriter().ExecContext(ctx, "INSERT INTO messages_fts(messages_fts, rank) VALUES('integrity-check', 1)")
	require.NoError(t, err)
	requireSubstringIndexIntact(t, d)
}

func TestDisableTrigramFTSConfigOption(t *testing.T) {
	ctx := t.Context()

	t.Run("fresh_archive_skips_trigram_tables_and_searches_via_scan", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "no-trigram.db")
		d, err := OpenWithProgress(ctx, path, config.ArchiveContentFull, nil, WithDisableTrigramFTS(true))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, d.Close()) })

		assert.True(t, d.TrigramFTSDisabled())
		assert.True(t, d.HasFTS(ctx))
		assert.False(t, d.hasSubstringIndex(ctx))
		assert.False(t, hasToolSubstringIndex(ctx, d.getReader()))

		seedSearchSession(t, d, "s1", "proj", nil)
		insertMessages(t, d,
			Message{SessionID: "s1", Ordinal: 0, Role: "user", Content: "check deploy-window status", DialogueText: new("check deploy-window status")},
			Message{
				SessionID: "s1", Ordinal: 1, Role: "assistant",
				Content:      "[Thinking]\ninternal zebra-plan\n[/Thinking]\ndeploy-window is green",
				ThinkingText: "internal zebra-plan",
				DialogueText: new("deploy-window is green"),
				HasThinking:  true,
				HasToolUse:   true,
				ToolCalls: []ToolCall{{
					ToolName:      "Bash",
					Category:      "Bash",
					InputJSON:     `{"command":"echo tool-input-needle"}`,
					ResultContent: "tool-result-needle",
				}},
			},
		)

		// RebuildFTS and RepairMessageFTS must not recreate trigram tables.
		require.NoError(t, d.RebuildFTS(ctx))
		require.NoError(t, d.RepairMessageFTS(ctx))
		assert.True(t, d.HasFTS(ctx))
		assert.False(t, d.hasSubstringIndex(ctx))
		assert.False(t, hasToolSubstringIndex(ctx, d.getReader()))

		// All search modes continue working cleanly.
		ftsPage, err := d.Search(ctx, SearchFilter{Query: "deploy-window"})
		require.NoError(t, err)
		require.Len(t, ftsPage.Results, 1)

		for _, tc := range []struct {
			mode, pattern string
			sources       []string
			wantLoc       string
		}{
			{"substring", "deploy-window is green", []string{"messages"}, "message"},
			{"regex", "deploy-window.*green", []string{"messages"}, "message"},
			{"fts", "deploy-window", []string{"messages"}, "message"},
			{"terms", "deploy-window green", []string{"messages"}, "message"},
			{"substring", "zebra-plan", []string{"thinking"}, "thinking"},
			{"substring", "tool-input-needle", []string{"tool_input"}, "tool_input"},
			{"substring", "tool-result-needle", []string{"tool_result"}, "tool_result"},
		} {
			got, err := d.SearchContent(ctx, ContentSearchFilter{
				Pattern: tc.pattern, Mode: tc.mode, Sources: tc.sources, Limit: 20,
			})
			require.NoError(t, err, "%s %s", tc.mode, tc.pattern)
			require.NotEmpty(t, got.Matches, "%s %s", tc.mode, tc.pattern)
			assert.Equal(t, tc.wantLoc, got.Matches[0].Location)
		}
	})

	t.Run("reopening_existing_archive_drops_trigram_tables", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "existing.db")
		d, err := Open(ctx, path)
		require.NoError(t, err)
		seedSearchSession(t, d, "s1", "proj", [][2]string{{"user", "existing searchable text"}})
		require.True(t, d.hasSubstringIndex(ctx))
		require.True(t, hasToolSubstringIndex(ctx, d.getReader()))
		require.NoError(t, d.Close())

		d, err = OpenWithProgress(ctx, path, config.ArchiveContentFull, nil, WithDisableTrigramFTS(true))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, d.Close()) })

		assert.False(t, d.hasSubstringIndex(ctx))
		assert.False(t, hasToolSubstringIndex(ctx, d.getReader()))
		var remaining int
		require.NoError(t, d.getReader().QueryRowContext(ctx, `
			SELECT count(*) FROM sqlite_master
			WHERE name IN (
				'message_trigram_fts', 'thinking_trigram_fts', 'message_trigram_source',
				'tool_input_trigram_fts', 'tool_result_trigram_fts', 'tool_event_trigram_fts'
			)`).Scan(&remaining))
		assert.Zero(t, remaining)

		// Ordinary FTS and substring scan still find existing messages.
		page, err := d.Search(ctx, SearchFilter{Query: "existing searchable"})
		require.NoError(t, err)
		require.Len(t, page.Results, 1)
		sub, err := d.SearchContent(ctx, ContentSearchFilter{Pattern: "searchable text", Mode: "substring", Limit: 10})
		require.NoError(t, err)
		require.Len(t, sub.Matches, 1)
	})
}
