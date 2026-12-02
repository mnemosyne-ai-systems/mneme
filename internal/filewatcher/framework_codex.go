package filewatcher

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/mnemosyne-ai-systems/mneme/pkg/models"
)

const frameworkCodex = "codex-cli"

// codexSeenLimit 限制跨批次去重窗口，避免状态文件无限增长。
const codexSeenLimit = 256

const (
	codexKindResponse = "response_item"
	codexKindEvent    = "event_msg"
)

const (
	codexSeenResponse uint8 = 1 << iota
	codexSeenEvent
)

// codexAdapter 解析 Codex CLI 的 rollout 记录（~/.codex/sessions/**/rollout-*.jsonl）。
type codexAdapter struct{}

func (a *codexAdapter) Name() string { return frameworkCodex }

func (a *codexAdapter) Match(ext string, head []byte) bool {
	if ext != ".jsonl" {
		return false
	}
	c := compactJSON(head)
	if !strings.Contains(c, `"payload":`) {
		return false
	}
	return matchesAny(c, `"session_meta"`, `"response_item"`, `"event_msg"`, `"turn_context"`)
}

type codexRecord struct {
	Timestamp string          `json:"timestamp"`
	Type      string          `json:"type"`
	Payload   json.RawMessage `json:"payload"`
}

type codexPayload struct {
	ID         string          `json:"id"`
	Type       string          `json:"type"`
	Role       string          `json:"role"`
	Model      string          `json:"model"`
	Message    string          `json:"message"`
	Content    json.RawMessage `json:"content"`
	Cwd        string          `json:"cwd"`
	Originator string          `json:"originator"`
}

// codexSeenEntry 记录一条已投递消息的内容哈希和来源类型。
// 只保存短哈希，不保存消息正文。
type codexSeenEntry struct {
	Key  string `json:"key"`
	Kind string `json:"kind"`
}

// codexResume 保存跨批次需要的会话上下文和去重窗口。
type codexResume struct {
	SessionID  string           `json:"session_id,omitempty"`
	Cwd        string           `json:"cwd,omitempty"`
	Originator string           `json:"originator,omitempty"`
	Model      string           `json:"model,omitempty"`
	Seen       []codexSeenEntry `json:"seen,omitempty"`
}

func (a *codexAdapter) Parse(path, tenantID string) ([]*models.HistoryMessage, error) {
	res, err := a.parseFrom(path, tenantID, Cursor{}, false)
	return res.Messages, err
}

func (a *codexAdapter) ParseFrom(path, tenantID string, from Cursor) (ParseResult, error) {
	return a.parseFrom(path, tenantID, from, true)
}

func (a *codexAdapter) parseFrom(path, tenantID string, from Cursor, allowIncomplete bool) (ParseResult, error) {
	var resume codexResume
	if from.Offset > 0 {
		if len(from.Resume) == 0 {
			return ParseResult{}, ErrFullParseRequired
		}
		if err := json.Unmarshal(from.Resume, &resume); err != nil {
			return ParseResult{}, ErrFullParseRequired
		}
	}

	sessionID := firstNonEmpty(resume.SessionID, deriveSessionID(path))
	cwd := resume.Cwd
	originator := resume.Originator
	model := resume.Model

	// seen 按来源类型记录内容哈希：response_item 与 event_msg 互为副本，
	// 但同类型的重复消息（例如连续两次 “continue”）必须保留。
	seen := make(map[string]uint8, len(resume.Seen)+16)
	seenOrder := make([]codexSeenEntry, 0, len(resume.Seen)+16)
	for _, e := range resume.Seen {
		var bit uint8
		switch e.Kind {
		case codexKindResponse:
			bit = codexSeenResponse
		case codexKindEvent:
			bit = codexSeenEvent
		default:
			continue
		}
		if e.Key == "" || seen[e.Key]&bit != 0 {
			continue
		}
		seen[e.Key] |= bit
		seenOrder = append(seenOrder, e)
	}

	var out []*models.HistoryMessage

	// event_msg 是 response_item 的 UI 副本。本批内先收集、扫描结束后再投递，
	// 与全量解析语义一致：response_item 优先，事件只补充没有 response 副本的内容。
	type pendingEvent struct {
		key string
		msg *models.HistoryMessage
	}
	var events []pendingEvent

	appendResponse := func(role, text string, msg *models.HistoryMessage) {
		key := codexContentKey(role, text)
		if seen[key]&codexSeenEvent != 0 {
			// 上一批已作为 event_msg 投递过同一条内容。
			return
		}
		if seen[key]&codexSeenResponse == 0 {
			seen[key] |= codexSeenResponse
			seenOrder = append(seenOrder, codexSeenEntry{Key: key, Kind: codexKindResponse})
		}
		out = append(out, msg)
	}

	cursor, stats, err := scanFileLines(path, from, allowIncomplete, func(lineNo int64, raw []byte, terminated bool) error {
		line := strings.TrimSpace(string(raw))
		if line == "" {
			return nil
		}
		var rec codexRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			// 会话文件可能正在追加：增量模式下不消费未完成的末尾行。
			if allowIncomplete && !terminated {
				return errIncompleteLine
			}
			return nil
		}
		if len(rec.Payload) == 0 {
			return nil
		}
		var payload codexPayload
		if err := json.Unmarshal(rec.Payload, &payload); err != nil {
			return nil
		}

		switch rec.Type {
		case "session_meta":
			sessionID = firstNonEmpty(payload.ID, sessionID)
			cwd = firstNonEmpty(payload.Cwd, cwd)
			originator = firstNonEmpty(payload.Originator, originator)
		case "turn_context":
			model = firstNonEmpty(payload.Model, model)
		case "response_item":
			if payload.Type != "message" {
				return nil
			}
			role := normalizeRole(payload.Role)
			text, _ := contentText(payload.Content)
			if role == "" || text == "" {
				return nil
			}
			msg, merr := codexMessage(path, tenantID, sessionID, role, text, model, cwd, originator, rec.Timestamp, lineNo)
			if merr != nil {
				return merr
			}
			appendResponse(role, text, msg)
		case "event_msg":
			role := ""
			switch payload.Type {
			case "user_message":
				role = models.RoleUser
			case "agent_message":
				role = models.RoleAssistant
			default:
				return nil
			}
			text := strings.TrimSpace(payload.Message)
			if text == "" {
				text, _ = contentText(payload.Content)
			}
			if text == "" {
				return nil
			}
			msg, merr := codexMessage(path, tenantID, sessionID, role, text, model, cwd, originator, rec.Timestamp, lineNo)
			if merr != nil {
				return merr
			}
			events = append(events, pendingEvent{key: codexContentKey(role, text), msg: msg})
		}
		return nil
	})
	if err != nil {
		return ParseResult{}, err
	}

	// 扫描完成后投递事件副本：已有 response_item 的丢弃，其余按原顺序追加。
	for _, e := range events {
		if seen[e.key]&codexSeenResponse != 0 {
			continue
		}
		if seen[e.key]&codexSeenEvent == 0 {
			seen[e.key] |= codexSeenEvent
			seenOrder = append(seenOrder, codexSeenEntry{Key: e.key, Kind: codexKindEvent})
		}
		out = append(out, e.msg)
	}

	if len(seenOrder) > codexSeenLimit {
		seenOrder = seenOrder[len(seenOrder)-codexSeenLimit:]
	}
	nextResume, err := json.Marshal(codexResume{
		SessionID:  sessionID,
		Cwd:        cwd,
		Originator: originator,
		Model:      model,
		Seen:       seenOrder,
	})
	if err != nil {
		return ParseResult{}, fmt.Errorf("filewatcher: marshal codex resume: %w", err)
	}
	cursor.Resume = nextResume

	return ParseResult{
		Messages:  out,
		Next:      cursor,
		BytesRead: stats.BytesRead,
		FileSize:  stats.FileSize,
		ModUnix:   stats.ModUnix,
		ModNano:   stats.ModNano,
		Streaming: true,
	}, nil
}

func codexContentKey(role, text string) string {
	return shortHash([]byte(role + "\x00" + text))
}

// codexMessage 构造一条 Codex 消息并补齐默认值、校验字段。
func codexMessage(path, tenantID, sessionID, role, text, model, cwd, originator, timestamp string, lineNo int64) (*models.HistoryMessage, error) {
	msg := &models.HistoryMessage{
		MessageID: deriveID(path, strconv.FormatInt(lineNo, 10)+role+text),
		TenantID:  tenantID,
		SessionID: sessionID,
		Role:      role,
		Content:   text,
		ModelName: model,
		CreatedAt: parseTimeOrFileMtime(timestamp, path),
	}
	setFrameworkMetadata(msg, frameworkCodex, map[string]interface{}{
		"cwd":        cwd,
		"originator": originator,
	})
	if err := validateFrameworkLine(path, lineNo, msg); err != nil {
		return nil, err
	}
	return msg, nil
}

var _ IncrementalParser = (*codexAdapter)(nil)
