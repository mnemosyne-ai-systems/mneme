package filewatcher

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mnemosyne-ai-systems/mneme/internal/service"
	"github.com/mnemosyne-ai-systems/mneme/pkg/messagebus"
	"github.com/mnemosyne-ai-systems/mneme/pkg/models"
)

func writeFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestMarkdownParser(t *testing.T) {
	dir := t.TempDir()
	p := writeFile(t, dir, "test.md", `---
session_id: sess-1
user_id: u1
role: assistant
model_name: gpt-4
total_tokens: 42
created_at: 2025-01-02T03:04:05Z
metadata:
  source: notes
---
# Hello

This is the body.`)

	msgs, err := (&MarkdownParser{}).Parse(p, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 1 {
		t.Fatalf("messages = %d", len(msgs))
	}
	m := msgs[0]
	if m.SessionID != "sess-1" || m.Role != models.RoleAssistant || m.TenantID != "tenant-a" {
		t.Errorf("message = %+v", m)
	}
	if m.ModelName != "gpt-4" || m.TotalTokens != 42 {
		t.Errorf("meta = %+v", m)
	}
	if m.CreatedAt.Year() != 2025 {
		t.Errorf("created_at = %v", m.CreatedAt)
	}
	var meta map[string]string
	_ = json.Unmarshal([]byte(m.Metadata), &meta)
	if meta["source"] != "notes" {
		t.Errorf("metadata = %s", m.Metadata)
	}
	if m.Content != "# Hello\n\nThis is the body." {
		t.Errorf("content = %q", m.Content)
	}
}

func TestMarkdownParserNoFrontmatter(t *testing.T) {
	dir := t.TempDir()
	p := writeFile(t, dir, "plain.md", "just some text")
	msgs, err := (&MarkdownParser{}).Parse(p, "t")
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 1 || msgs[0].SessionID != "plain" || msgs[0].Role != models.RoleUser {
		t.Errorf("msgs = %+v", msgs)
	}

	empty := writeFile(t, dir, "empty.md", "   \n  ")
	msgs, err = (&MarkdownParser{}).Parse(empty, "t")
	if err != nil || len(msgs) != 0 {
		t.Errorf("empty file: %v %v", msgs, err)
	}

	bad := writeFile(t, dir, "bad.md", "---\n: : :\nnot yaml\n---\nbody")
	if _, err := (&MarkdownParser{}).Parse(bad, "t"); err == nil {
		t.Error("expected frontmatter parse error")
	}
}

func TestJSONLParser(t *testing.T) {
	dir := t.TempDir()
	p := writeFile(t, dir, "conv.jsonl", `{"message_id":"m1","session_id":"s1","role":"user","content":"hi","model":"gpt-4"}
{"id":"m2","conversation_id":"s1","role":"assistant","text":"hello","total_tokens":10}

{"role":"user","content":"third"}
`)
	msgs, err := (&JSONLParser{}).Parse(p, "tenant-b")
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 3 {
		t.Fatalf("messages = %d", len(msgs))
	}
	if msgs[0].MessageID != "m1" || msgs[0].ModelName != "gpt-4" {
		t.Errorf("msg0 = %+v", msgs[0])
	}
	if msgs[1].MessageID != "m2" || msgs[1].Content != "hello" || msgs[1].SessionID != "s1" {
		t.Errorf("msg1 = %+v", msgs[1])
	}
	if msgs[2].SessionID != "conv" {
		t.Errorf("msg2 session = %s", msgs[2].SessionID)
	}
	for _, m := range msgs {
		if m.TenantID != "tenant-b" {
			t.Errorf("tenant = %s", m.TenantID)
		}
	}

	bad := writeFile(t, dir, "bad.jsonl", "{not json}")
	if _, err := (&JSONLParser{}).Parse(bad, "t"); err == nil {
		t.Error("expected parse error")
	}
}

func TestTextParser(t *testing.T) {
	dir := t.TempDir()
	p := writeFile(t, dir, "chat.txt", "user: hello\nassistant: hi there\nplain line\n\n")
	msgs, err := (&TextParser{}).Parse(p, "t")
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 3 {
		t.Fatalf("messages = %d", len(msgs))
	}
	if msgs[0].Role != models.RoleUser || msgs[0].Content != "hello" {
		t.Errorf("msg0 = %+v", msgs[0])
	}
	if msgs[1].Role != models.RoleAssistant || msgs[1].Content != "hi there" {
		t.Errorf("msg1 = %+v", msgs[1])
	}
	if msgs[2].Content != "plain line" {
		t.Errorf("msg2 = %+v", msgs[2])
	}

	empty := writeFile(t, dir, "empty.txt", "")
	msgs, err = (&TextParser{}).Parse(empty, "t")
	if err != nil || len(msgs) != 0 {
		t.Errorf("empty: %v %v", msgs, err)
	}
}

func TestRegistryDispatch(t *testing.T) {
	dir := t.TempDir()
	r := NewRegistry()
	p := writeFile(t, dir, "a.md", "content")
	msgs, err := r.Parse(p, "t")
	if err != nil || len(msgs) != 1 {
		t.Fatalf("parse: %v %v", msgs, err)
	}
	unsupported := writeFile(t, dir, "a.pdf", "x")
	if _, err := r.Parse(unsupported, "t"); err == nil {
		t.Error("expected unsupported error")
	}
	if _, ok := r.Get(".JSONL"); !ok {
		t.Error("case-insensitive lookup failed")
	}
}

func commitFullMark(t *testing.T, s *State, path string) fileMark {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	head, tail, err := fingerprintFile(path, info.Size())
	if err != nil {
		t.Fatal(err)
	}
	mark := fileMark{
		Size:     info.Size(),
		ModUnix:  info.ModTime().Unix(),
		ModNano:  info.ModTime().UnixNano(),
		Offset:   info.Size(),
		Line:     1,
		HeadHash: head,
		TailHash: tail,
	}
	s.Commit(path, mark)
	return mark
}

func TestStatePlan(t *testing.T) {
	dir := t.TempDir()
	statePath := filepath.Join(dir, "state.json")
	p := writeFile(t, dir, "a.jsonl", "one\n")

	s, err := LoadState(statePath)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := s.Plan(p, true)
	if err != nil || plan.Kind != planFull || plan.Reason != "first_run" {
		t.Fatalf("first plan = %+v, %v", plan, err)
	}
	commitFullMark(t, s, p)
	if err := s.Save(); err != nil {
		t.Fatal(err)
	}

	// 内容未变，跳过。
	s2, err := LoadState(statePath)
	if err != nil {
		t.Fatal(err)
	}
	plan, err = s2.Plan(p, true)
	if err != nil || plan.Kind != planSkip {
		t.Fatalf("unchanged plan = %+v, %v", plan, err)
	}
	if s2.Len() != 1 {
		t.Errorf("len = %d", s2.Len())
	}

	// 追加：从旧 offset 继续。
	f, err := os.OpenFile(p, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("two\n"); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	plan, err = s2.Plan(p, true)
	if err != nil || plan.Kind != planIncremental || plan.Reason != "append" {
		t.Fatalf("append plan = %+v, %v", plan, err)
	}
	if plan.Cursor.Offset != int64(len("one\n")) || plan.Cursor.Line != 1 {
		t.Errorf("cursor = %+v", plan.Cursor)
	}
	commitFullMark(t, s2, p)

	// 截断：全量。
	if err := os.WriteFile(p, []byte("x\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	plan, err = s2.Plan(p, true)
	if err != nil || plan.Kind != planFull || plan.Reason != "truncated" {
		t.Fatalf("truncate plan = %+v, %v", plan, err)
	}
	commitFullMark(t, s2, p)

	// 同大小原地改写：mtime 变化，全量。
	if err := os.WriteFile(p, []byte("y\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	future := time.Now().Add(2 * time.Second)
	if err := os.Chtimes(p, future, future); err != nil {
		t.Fatal(err)
	}
	plan, err = s2.Plan(p, true)
	if err != nil || plan.Kind != planFull || plan.Reason != "rewritten" {
		t.Fatalf("rewrite plan = %+v, %v", plan, err)
	}

	// 旧状态没有 offset：非空文件必须全量迁移。
	legacy := &State{path: statePath, marks: map[string]fileMark{
		p: {Size: 2, ModUnix: future.Unix()},
	}}
	plan, err = legacy.Plan(p, true)
	if err != nil || plan.Kind != planFull || plan.Reason != "legacy_state" {
		t.Fatalf("legacy plan = %+v, %v", plan, err)
	}

	// 指纹不匹配：回退全量。
	commitFullMark(t, s2, p)
	info, _ := os.Stat(p)
	s2.Commit(p, fileMark{
		Size:     info.Size(),
		ModUnix:  info.ModTime().Unix(),
		Offset:   info.Size(),
		Line:     1,
		HeadHash: "deadbeef",
		TailHash: "deadbeef",
	})
	f, err = os.OpenFile(p, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString("z\n")
	_ = f.Close()
	plan, err = s2.Plan(p, true)
	if err != nil || plan.Kind != planFull || plan.Reason != "rewritten" {
		t.Fatalf("fingerprint plan = %+v, %v", plan, err)
	}

	// 关闭增量后始终全量。
	plan, err = s2.Plan(p, false)
	if err != nil || plan.Kind != planFull || plan.Reason != "disabled" {
		t.Fatalf("disabled plan = %+v, %v", plan, err)
	}

	// 不存在的文件。
	if _, err := s2.Plan(filepath.Join(dir, "nope.jsonl"), true); err == nil {
		t.Error("expected stat error")
	}

	// 空路径状态。
	s3, err := LoadState("")
	if err != nil || s3.Save() != nil {
		t.Error("empty state path should be a no-op")
	}
}

func TestStatePlanTailLineRewrite(t *testing.T) {
	dir := t.TempDir()
	p := writeFile(t, dir, "tail.jsonl", "abc")
	info, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	lastHash, err := hashRange(p, 0, info.Size())
	if err != nil {
		t.Fatal(err)
	}
	head, tail, err := fingerprintFile(p, info.Size())
	if err != nil {
		t.Fatal(err)
	}
	s := &State{marks: map[string]fileMark{
		p: {
			Size:         info.Size(),
			ModUnix:      info.ModTime().Unix(),
			ModNano:      info.ModTime().UnixNano(),
			Offset:       info.Size(),
			Line:         1,
			HeadHash:     head,
			TailHash:     tail,
			TailNoNL:     true,
			LastLineAt:   0,
			LastLineHash: lastHash,
		},
	}}

	// 正常补换行：尾行内容未变，可以继续增量。
	if err := os.WriteFile(p, []byte("abc\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	plan, err := s.Plan(p, true)
	if err != nil || plan.Kind != planIncremental {
		t.Fatalf("newline append plan = %+v, %v", plan, err)
	}

	// 原地改写未换行尾行再补换行：必须回退全量。
	if err := os.WriteFile(p, []byte("abd\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	plan, err = s.Plan(p, true)
	if err != nil || plan.Kind != planFull || plan.Reason != "rewritten" {
		t.Fatalf("tail rewrite plan = %+v, %v", plan, err)
	}
}

func TestStatePlanModNanoRewrite(t *testing.T) {
	dir := t.TempDir()
	p := writeFile(t, dir, "same.jsonl", "aaaa\n")
	info, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	sec := info.ModTime().Unix()
	head, tail, err := fingerprintFile(p, info.Size())
	if err != nil {
		t.Fatal(err)
	}
	s := &State{marks: map[string]fileMark{
		p: {
			Size:     info.Size(),
			ModUnix:  sec,
			ModNano:  sec*1e9 + 111111111,
			Offset:   info.Size(),
			Line:     1,
			HeadHash: head,
			TailHash: tail,
		},
	}}

	// 同一秒内、大小不变，但纳秒 mtime 变化：视为改写。
	if err := os.WriteFile(p, []byte("bbbb\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	mt := time.Unix(sec, 222222222)
	if err := os.Chtimes(p, mt, mt); err != nil {
		t.Fatal(err)
	}
	plan, err := s.Plan(p, true)
	if err != nil || plan.Kind != planFull || plan.Reason != "rewritten" {
		t.Fatalf("nano rewrite plan = %+v, %v", plan, err)
	}
}

func TestJSONLParserTailContinuationRequiresFullParse(t *testing.T) {
	dir := t.TempDir()
	line1 := `{"role":"user","content":"one"}`
	p := writeFile(t, dir, "conv.jsonl", line1)

	parser := &JSONLParser{}
	res, err := parser.ParseFrom(p, "t", Cursor{})
	if err != nil {
		t.Fatal(err)
	}
	if !res.Next.TailNoNL {
		t.Fatalf("expected tail cursor: %+v", res.Next)
	}

	// 直接续写未换行尾行：无法安全增量，必须要求全量。
	appendTestFile(t, p, `{"role":"user","content":"two"}`)
	if _, err := parser.ParseFrom(p, "t", res.Next); !errors.Is(err, ErrFullParseRequired) {
		t.Fatalf("err = %v, want ErrFullParseRequired", err)
	}
}

func TestRegistryParseFromFallsBack(t *testing.T) {
	dir := t.TempDir()
	p := writeFile(t, dir, "conv.jsonl", `{"role":"user","content":"one"}`+"\n")

	// 游标超出文件大小：增量不可用，注册表应自动回退全量并标记 Fallback。
	res, err := NewRegistry().ParseFrom(p, "t", Cursor{Offset: 1 << 20, Line: 99})
	if err != nil {
		t.Fatal(err)
	}
	if !res.Fallback || len(res.Messages) != 1 || res.Messages[0].Content != "one" {
		t.Fatalf("fallback = %+v", res)
	}
}

func TestIncrementalAdaptersValidateMessages(t *testing.T) {
	dir := t.TempDir()

	cases := []struct {
		name string
		file string
		line string
	}{
		{"claude", "claude.jsonl", `{"type":"user","uuid":"u1","sessionId":"s1","timestamp":"2025-03-01T10:00:00Z","message":{"role":"user","content":"hi"}}`},
		{"qwen", "qwen.jsonl", `{"uuid":"u1","parentUuid":"p1","sessionId":"s1","timestamp":"2025-03-01T10:00:00Z","type":"user","message":{"role":"user","parts":[{"type":"text","text":"hi"}]}}`},
		{"kimi", "context.jsonl", "{\"role\":\"_system_prompt\",\"content\":\"sys\"}\n" + `{"role":"user","content":"hi"}`},
		{"codex", "rollout.jsonl", `{"timestamp":"2025-03-01T10:00:00Z","type":"event_msg","payload":{"type":"user_message","message":"hi"}}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := writeFile(t, dir, tc.file, tc.line+"\n")
			res, err := NewRegistry().ParseFrom(p, "", Cursor{})
			if err == nil {
				t.Fatalf("validation skipped, got %+v", res.Messages)
			}
		})
	}
}

func TestFrameworkAdaptersKeepPartialTailLine(t *testing.T) {
	dir := t.TempDir()
	line1 := `{"type":"user","uuid":"u1","sessionId":"s1","timestamp":"2025-03-01T10:00:00Z","message":{"role":"user","content":"one"}}`
	partial := `{"type":"assistant","uuid":"u2","sessionId":"s1","timestamp":"2025-03-01T10:00:01Z","message":{"role":"assistant","content":"tw`
	p := writeFile(t, dir, "claude-partial.jsonl", line1+"\n"+partial)

	// 未完成的末尾行不应被消费，否则下一次追加会触发全量回退。
	res, err := NewRegistry().ParseFrom(p, "t", Cursor{})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Messages) != 1 || res.Messages[0].Content != "one" {
		t.Fatalf("first = %+v", res.Messages)
	}
	if res.Next.TailNoNL || res.Next.Line != 1 {
		t.Fatalf("partial line consumed: %+v", res.Next)
	}
	if res.Next.Offset != int64(len(line1)+1) {
		t.Errorf("offset = %d", res.Next.Offset)
	}

	appendTestFile(t, p, `o"}}`+"\n")
	res2, err := NewRegistry().ParseFrom(p, "t", res.Next)
	if err != nil {
		t.Fatal(err)
	}
	if len(res2.Messages) != 1 || res2.Messages[0].Content != "two" {
		t.Fatalf("second = %+v", res2.Messages)
	}
	if res2.Next.Line != 2 {
		t.Errorf("line = %d", res2.Next.Line)
	}
}

func TestCodexIncrementalDedup(t *testing.T) {
	dir := t.TempDir()
	p := writeFile(t, dir, "rollout.jsonl", strings.Join([]string{
		`{"timestamp":"2025-03-02T09:00:00Z","type":"session_meta","payload":{"id":"sess-cx","cwd":"/repo"}}`,
		`{"timestamp":"2025-03-02T09:00:01Z","type":"turn_context","payload":{"model":"gpt-5-codex"}}`,
		`{"timestamp":"2025-03-02T09:00:02Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]}}`,
	}, "\n")+"\n")

	parser := &codexAdapter{}
	res, err := parser.ParseFrom(p, "t", Cursor{})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Messages) != 1 || res.Messages[0].SessionID != "sess-cx" {
		t.Fatalf("first = %+v", res.Messages)
	}

	// 下一批只包含 event_msg 副本：应被跨批次去重。
	appendTestFile(t, p, `{"timestamp":"2025-03-02T09:00:03Z","type":"event_msg","payload":{"type":"user_message","message":"hello"}}`+"\n")
	res2, err := parser.ParseFrom(p, "t", res.Next)
	if err != nil {
		t.Fatal(err)
	}
	if len(res2.Messages) != 0 {
		t.Fatalf("duplicate event published: %+v", res2.Messages)
	}

	// Resume 保留 session / model，后续消息继续使用。
	appendTestFile(t, p, `{"timestamp":"2025-03-02T09:00:04Z","type":"event_msg","payload":{"type":"agent_message","message":"reply"}}`+"\n")
	res3, err := parser.ParseFrom(p, "t", res2.Next)
	if err != nil {
		t.Fatal(err)
	}
	if len(res3.Messages) != 1 || res3.Messages[0].Content != "reply" {
		t.Fatalf("third = %+v", res3.Messages)
	}
	if res3.Messages[0].SessionID != "sess-cx" || res3.Messages[0].ModelName != "gpt-5-codex" {
		t.Errorf("resume lost: %+v", res3.Messages[0])
	}

	// 反向：event_msg 先到，后续 response_item 副本同样去重。
	p2 := writeFile(t, dir, "rollout2.jsonl", strings.Join([]string{
		`{"timestamp":"2025-03-02T10:00:00Z","type":"event_msg","payload":{"type":"user_message","message":"hi"}}`,
	}, "\n")+"\n")
	first, err := parser.ParseFrom(p2, "t", Cursor{})
	if err != nil || len(first.Messages) != 1 {
		t.Fatalf("first2 = %+v, %v", first.Messages, err)
	}
	appendTestFile(t, p2, `{"timestamp":"2025-03-02T10:00:01Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"hi"}]}}`+"\n")
	second, err := parser.ParseFrom(p2, "t", first.Next)
	if err != nil {
		t.Fatal(err)
	}
	if len(second.Messages) != 0 {
		t.Fatalf("duplicate response published: %+v", second.Messages)
	}

	// 同类型重复消息（例如用户连续发送 “again”）必须保留。
	p3 := writeFile(t, dir, "rollout3.jsonl", `{"timestamp":"2025-03-02T11:00:00Z","type":"event_msg","payload":{"type":"user_message","message":"again"}}`+"\n")
	first3, err := parser.ParseFrom(p3, "t", Cursor{})
	if err != nil || len(first3.Messages) != 1 {
		t.Fatalf("first3 = %+v, %v", first3.Messages, err)
	}
	appendTestFile(t, p3, `{"timestamp":"2025-03-02T11:00:01Z","type":"event_msg","payload":{"type":"user_message","message":"again"}}`+"\n")
	second3, err := parser.ParseFrom(p3, "t", first3.Next)
	if err != nil {
		t.Fatal(err)
	}
	if len(second3.Messages) != 1 {
		t.Fatalf("same-type repeat dropped: %+v", second3.Messages)
	}
}

func TestCodexWithinBatchPrefersResponseItem(t *testing.T) {
	dir := t.TempDir()
	// 同一批次内 event_msg 先于 response_item：与原版全量解析一致，以 response_item 为准，
	// 避免升级后全量重放产生新的消息 ID。
	p := writeFile(t, dir, "rollout-batch.jsonl",
		`{"timestamp":"2025-03-02T12:00:00Z","type":"event_msg","payload":{"type":"user_message","message":"hi"}}`+"\n"+
			`{"timestamp":"2025-03-02T12:00:01Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"hi"}]}}`+"\n")

	res, err := NewRegistry().ParseFrom(p, "t", Cursor{})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Messages) != 1 {
		t.Fatalf("messages = %+v", res.Messages)
	}
	wantID := deriveID(p, "2userhi")
	if res.Messages[0].MessageID != wantID {
		t.Errorf("id = %q, want %q (response_item must win)", res.Messages[0].MessageID, wantID)
	}

	all, err := NewRegistry().Parse(p, "t")
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 1 || all[0].MessageID != wantID {
		t.Fatalf("full parse = %+v", all)
	}
}

func newTestWatcher(t *testing.T, dir string) (*Watcher, *messagebus.MemoryBus) {
	t.Helper()
	bus := messagebus.NewMemoryBus()
	ingest := service.NewIngestService(bus, service.Topics{History: "h"})
	w, err := New(Config{
		Dirs:      []string{dir},
		Debounce:  20 * time.Millisecond,
		StateFile: filepath.Join(dir, ".state.json"),
		TenantID:  "tenant-x",
	}, ingest)
	if err != nil {
		t.Fatal(err)
	}
	return w, bus
}

func appendTestFile(t *testing.T, path, content string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(content); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestJSONLParserIncremental(t *testing.T) {
	dir := t.TempDir()
	line1 := `{"role":"user","content":"one"}`
	line2 := `{"role":"assistant","content":"two"}`
	line3 := `{"role":"user","content":"three"}`
	initial := line1 + "\n" + line2 + "\n"
	path := writeFile(t, dir, "conv.jsonl", initial)

	parser := &JSONLParser{}
	res, err := parser.ParseFrom(path, "t", Cursor{})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Messages) != 2 || res.Next.Line != 2 || res.Next.Offset != int64(len(initial)) {
		t.Fatalf("initial = %+v next=%+v", res.Messages, res.Next)
	}
	if res.BytesRead != int64(len(initial)) {
		t.Errorf("initial bytes = %d", res.BytesRead)
	}

	appendTestFile(t, path, line3+"\n")
	res2, err := parser.ParseFrom(path, "t", res.Next)
	if err != nil {
		t.Fatal(err)
	}
	if len(res2.Messages) != 1 || res2.Messages[0].Content != "three" {
		t.Fatalf("incremental = %+v", res2.Messages)
	}
	if res2.Next.Line != 3 || res2.BytesRead != int64(len(line3)+1) {
		t.Errorf("next = %+v bytes=%d", res2.Next, res2.BytesRead)
	}

	all, err := parser.Parse(path, "t")
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 3 || all[2].MessageID != res2.Messages[0].MessageID {
		t.Errorf("incremental id %q != full id %q", res2.Messages[0].MessageID, all[2].MessageID)
	}
}

func TestJSONLParserIncrementalPartialLine(t *testing.T) {
	dir := t.TempDir()
	line1 := `{"role":"user","content":"one"}`
	line2 := `{"role":"assistant","content":"two"}`
	path := writeFile(t, dir, "conv.jsonl", line1)

	parser := &JSONLParser{}
	res, err := parser.ParseFrom(path, "t", Cursor{})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Messages) != 1 || !res.Next.TailNoNL || res.Next.Line != 1 {
		t.Fatalf("first = %+v next=%+v", res.Messages, res.Next)
	}

	appendTestFile(t, path, "\n"+line2)
	res2, err := parser.ParseFrom(path, "t", res.Next)
	if err != nil {
		t.Fatal(err)
	}
	if len(res2.Messages) != 1 || res2.Messages[0].Content != "two" {
		t.Fatalf("second = %+v", res2.Messages)
	}
	if !res2.Next.TailNoNL || res2.Next.Line != 2 {
		t.Errorf("next = %+v", res2.Next)
	}

	appendTestFile(t, path, "\n")
	res3, err := parser.ParseFrom(path, "t", res2.Next)
	if err != nil {
		t.Fatal(err)
	}
	if len(res3.Messages) != 0 || res3.Next.TailNoNL || res3.Next.Line != 2 {
		t.Errorf("third = %+v next=%+v", res3.Messages, res3.Next)
	}
	if res3.BytesRead != 1 {
		t.Errorf("bytes = %d", res3.BytesRead)
	}
}

func TestJSONLParserPendingLineKeepsLineCount(t *testing.T) {
	dir := t.TempDir()
	line1 := `{"role":"user","content":"one"}`
	line2 := `{"role":"assistant","content":"two"}`
	line4 := `{"role":"assistant","content":"four"}`
	partial := `{"role":"user","content":"thr`
	initial := line1 + "\n" + line2 + "\n" + partial
	path := writeFile(t, dir, "conv.jsonl", initial)

	parser := &JSONLParser{}
	res, err := parser.ParseFrom(path, "t", Cursor{})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Messages) != 2 || res.Next.Line != 2 || res.Next.TailNoNL {
		t.Fatalf("first = %+v next=%+v", res.Messages, res.Next)
	}
	if res.Next.Offset != int64(len(line1)+1+len(line2)+1) {
		t.Errorf("offset = %d", res.Next.Offset)
	}

	appendTestFile(t, path, `ee"}`+"\n"+line4+"\n")
	res2, err := parser.ParseFrom(path, "t", res.Next)
	if err != nil {
		t.Fatal(err)
	}
	if len(res2.Messages) != 2 || res2.Messages[0].Content != "three" || res2.Messages[1].Content != "four" {
		t.Fatalf("second = %+v", res2.Messages)
	}
	if res2.Next.Line != 4 {
		t.Errorf("line = %d", res2.Next.Line)
	}

	all, err := parser.Parse(path, "t")
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 4 {
		t.Fatalf("full = %d", len(all))
	}
	incremental := append(append([]*models.HistoryMessage{}, res.Messages...), res2.Messages...)
	for i := range all {
		if all[i].MessageID != incremental[i].MessageID {
			t.Errorf("message %d id mismatch: full=%q incremental=%q", i, all[i].MessageID, incremental[i].MessageID)
		}
	}
}

func TestWatcherIncrementalJSONL(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	w, bus := newTestWatcher(t, dir)
	defer func() { _ = w.Stop() }()

	line1 := `{"role":"user","content":"one"}`
	line2 := `{"role":"assistant","content":"two"}`
	line3 := `{"role":"user","content":"three"}`
	path := writeFile(t, dir, "conv.jsonl", line1+"\n")

	if err := w.ProcessFile(ctx, path); err != nil {
		t.Fatal(err)
	}
	if got := len(bus.Messages("h")); got != 1 {
		t.Fatalf("published = %d", got)
	}

	appendTestFile(t, path, line2+"\n")
	if err := w.ProcessFile(ctx, path); err != nil {
		t.Fatal(err)
	}
	if got := len(bus.Messages("h")); got != 2 {
		t.Fatalf("published after append = %d", got)
	}

	// 未变化时跳过。
	if err := w.ProcessFile(ctx, path); err != nil {
		t.Fatal(err)
	}
	if got := len(bus.Messages("h")); got != 2 {
		t.Fatalf("unchanged republished = %d", got)
	}

	// 重启后继续从游标读取。
	if err := w.Stop(); err != nil {
		t.Fatal(err)
	}
	w2, err := New(Config{
		Dirs:      []string{dir},
		Debounce:  20 * time.Millisecond,
		StateFile: filepath.Join(dir, ".state.json"),
		TenantID:  "tenant-x",
	}, service.NewIngestService(bus, service.Topics{History: "h"}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w2.Stop() }()

	appendTestFile(t, path, line3+"\n")
	if err := w2.ProcessFile(ctx, path); err != nil {
		t.Fatal(err)
	}
	if got := len(bus.Messages("h")); got != 3 {
		t.Fatalf("published after restart = %d", got)
	}

	// 截断后回退全量。
	if err := os.WriteFile(path, []byte(line1+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := w2.ProcessFile(ctx, path); err != nil {
		t.Fatal(err)
	}
	msgs := bus.Messages("h")
	if len(msgs) != 4 {
		t.Fatalf("published after truncate = %d", len(msgs))
	}
	var last models.HistoryMessage
	if err := json.Unmarshal(msgs[len(msgs)-1].Payload, &last); err != nil {
		t.Fatal(err)
	}
	if last.Content != "one" {
		t.Errorf("last content = %q", last.Content)
	}
}

type failingSink struct {
	fail bool
	msgs []*models.HistoryMessage
}

func (s *failingSink) PublishHistoryBatch(_ context.Context, msgs []*models.HistoryMessage) error {
	if s.fail {
		return errors.New("publish failed")
	}
	s.msgs = append(s.msgs, msgs...)
	return nil
}

func TestWatcherPublishFailureDoesNotAdvance(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := writeFile(t, dir, "conv.jsonl", `{"role":"user","content":"one"}`+"\n")
	sink := &failingSink{fail: true}
	w, err := New(Config{
		Dirs:      []string{dir},
		StateFile: filepath.Join(dir, ".state.json"),
		TenantID:  "t",
	}, sink)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Stop() }()

	if err := w.ProcessFile(ctx, path); err == nil {
		t.Fatal("expected publish error")
	}
	if len(sink.msgs) != 0 {
		t.Fatalf("published after failure = %d", len(sink.msgs))
	}

	sink.fail = false
	if err := w.ProcessFile(ctx, path); err != nil {
		t.Fatal(err)
	}
	if len(sink.msgs) != 1 {
		t.Fatalf("retry published = %d", len(sink.msgs))
	}

	appendTestFile(t, path, `{"role":"assistant","content":"two"}`+"\n")
	if err := w.ProcessFile(ctx, path); err != nil {
		t.Fatal(err)
	}
	if len(sink.msgs) != 2 {
		t.Fatalf("append published = %d", len(sink.msgs))
	}
}

func TestWatcherProcessFileAndDedup(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	w, bus := newTestWatcher(t, dir)
	defer func() { _ = w.Stop() }()

	p := writeFile(t, dir, "note.md", "---\nsession_id: s1\n---\nhello world")
	if err := w.ProcessFile(ctx, p); err != nil {
		t.Fatal(err)
	}
	if len(bus.Messages("h")) != 1 {
		t.Fatalf("published = %d", len(bus.Messages("h")))
	}

	// 内容未变，不重复发送
	if err := w.ProcessFile(ctx, p); err != nil {
		t.Fatal(err)
	}
	if len(bus.Messages("h")) != 1 {
		t.Errorf("duplicate processing, published = %d", len(bus.Messages("h")))
	}

	// 内容变化后重新发送
	writeFile(t, dir, "note.md", "---\nsession_id: s1\n---\nupdated content")
	if err := w.ProcessFile(ctx, p); err != nil {
		t.Fatal(err)
	}
	if len(bus.Messages("h")) != 2 {
		t.Errorf("changed file not republished, published = %d", len(bus.Messages("h")))
	}
}

func TestWatcherLiveEvents(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	w, bus := newTestWatcher(t, dir)
	if err := w.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Stop() }()

	writeFile(t, dir, "test.md", "---\nsession_id: live\n---\nauto detected")

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if len(bus.Messages("h")) > 0 {
			var out models.HistoryMessage
			_ = json.Unmarshal(bus.Messages("h")[0].Payload, &out)
			if out.SessionID != "live" || out.TenantID != "tenant-x" {
				t.Errorf("message = %+v", out)
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("timeout waiting for file event")
}

func TestWatcherScanAllAndSupported(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	writeFile(t, dir, "a.md", "aaa")
	writeFile(t, dir, "b.jsonl", `{"role":"user","content":"bbb"}`)
	writeFile(t, dir, "c.txt", "ccc")
	writeFile(t, dir, "ignore.pdf", "xxx")
	writeFile(t, dir, ".hidden.md", "hidden")

	w, bus := newTestWatcher(t, dir)
	defer func() { _ = w.Stop() }()

	if err := w.ScanAll(ctx); err != nil {
		t.Fatal(err)
	}
	if n := len(bus.Messages("h")); n != 3 {
		t.Errorf("published = %d, want 3", n)
	}

	if w.supported(filepath.Join(dir, "x.tmp")) || w.supported(filepath.Join(dir, ".x.md")) {
		t.Error("temp/hidden files should be unsupported")
	}
	if !w.supported(filepath.Join(dir, "x.MD")) {
		t.Error("extension match should be case-insensitive")
	}
}

func TestConfigDefaults(t *testing.T) {
	c := Config{}.withDefaults()
	if len(c.Extensions) != 4 || c.Debounce != 2*time.Second || c.TenantID != "default" {
		t.Errorf("defaults = %+v", c)
	}
}

func TestHelpers(t *testing.T) {
	if firstNonEmpty("", "", "x") != "x" || firstNonEmpty() != "" {
		t.Error("firstNonEmpty wrong")
	}
	if deriveID("a", "b") == deriveID("a", "c") {
		t.Error("deriveID should differ")
	}
	if deriveID("a", "b") != deriveID("a", "b") {
		t.Error("deriveID should be stable")
	}
	if deriveSessionID("/tmp/foo/bar.md") != "bar" {
		t.Error("deriveSessionID wrong")
	}
	if got := parseTimeOrFileMtime("2025-01-02", "/nonexistent"); got.Year() != 2025 {
		t.Errorf("parseTime = %v", got)
	}
	if got := parseTimeOrFileMtime("", "/nonexistent"); got.IsZero() {
		t.Error("should fall back to now")
	}
}

func TestSplitFrontmatter(t *testing.T) {
	fm, body := splitFrontmatter("---\nkey: v\n---\nbody text")
	if fm != "key: v" || body != "body text" {
		t.Errorf("fm=%q body=%q", fm, body)
	}
	fm, body = splitFrontmatter("no frontmatter")
	if fm != "" || body != "no frontmatter" {
		t.Errorf("fm=%q body=%q", fm, body)
	}
	fm, body = splitFrontmatter("---\nunterminated")
	if fm != "" || body == "" {
		t.Errorf("fm=%q body=%q", fm, body)
	}
}
