package filewatcher

import (
	"encoding/json"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/mnemosyne-ai-systems/mneme/pkg/models"
)

const frameworkKimiCLI = "kimi-cli"

// kimiAdapter 解析 Kimi CLI 的 context.jsonl
// （~/.kimi/sessions/<work-dir-hash>/<session-id>/context.jsonl）。
// 首行为 _system_prompt，其间可能插入 _usage / _checkpoint 控制记录。
type kimiAdapter struct{}

func (a *kimiAdapter) Name() string { return frameworkKimiCLI }

func (a *kimiAdapter) Match(ext string, head []byte) bool {
	if ext != ".jsonl" {
		return false
	}
	c := compactJSON(head)
	return matchesAny(c, `"role":"_system_prompt"`, `"role":"_checkpoint"`, `"role":"_usage"`)
}

type kimiRecord struct {
	Role       string          `json:"role"`
	Content    json.RawMessage `json:"content"`
	ToolCallID string          `json:"tool_call_id"`
}

type kimiPart struct {
	Type  string `json:"type"`
	Text  string `json:"text"`
	Think string `json:"think"`
}

func (a *kimiAdapter) Parse(path, tenantID string) ([]*models.HistoryMessage, error) {
	res, err := a.parseFrom(path, tenantID, Cursor{}, false)
	return res.Messages, err
}

func (a *kimiAdapter) ParseFrom(path, tenantID string, from Cursor) (ParseResult, error) {
	return a.parseFrom(path, tenantID, from, true)
}

func (a *kimiAdapter) parseFrom(path, tenantID string, from Cursor, allowIncomplete bool) (ParseResult, error) {
	if isKimiSubagentPath(path) {
		return parseNonStreaming(path, func() ([]*models.HistoryMessage, error) {
			return nil, nil
		})
	}

	sessionID := kimiSessionID(path)
	createdAt := parseTimeOrFileMtime("", path)
	var out []*models.HistoryMessage
	cursor, stats, err := scanFileLines(path, from, allowIncomplete, func(lineNo int64, raw []byte, terminated bool) error {
		line := strings.TrimSpace(string(raw))
		if line == "" {
			return nil
		}
		var rec kimiRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			// 会话文件可能正在追加：增量模式下不消费未完成的末尾行。
			if allowIncomplete && !terminated {
				return errIncompleteLine
			}
			return nil
		}
		if rec.Role == "" || strings.HasPrefix(rec.Role, "_") {
			return nil
		}
		role := normalizeRole(rec.Role)
		if role == "" {
			return nil
		}
		text := kimiContentText(rec.Content)
		if text == "" {
			return nil
		}

		msg := &models.HistoryMessage{
			MessageID: deriveID(path, strconv.FormatInt(lineNo, 10)+role+text),
			TenantID:  tenantID,
			SessionID: sessionID,
			Role:      role,
			Content:   text,
			CreatedAt: createdAt,
		}
		setFrameworkMetadata(msg, frameworkKimiCLI, nil)
		if err := validateFrameworkLine(path, lineNo, msg); err != nil {
			return err
		}
		out = append(out, msg)
		return nil
	})
	if err != nil {
		return ParseResult{}, err
	}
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

// kimiContentText 提取 Message.content（字符串或内容块数组），跳过思维链。
func kimiContentText(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var single string
	if json.Unmarshal(raw, &single) == nil {
		return strings.TrimSpace(single)
	}
	var parts []kimiPart
	if json.Unmarshal(raw, &parts) != nil {
		return ""
	}
	var out []string
	for _, p := range parts {
		if p.Type == "think" {
			continue
		}
		if t := strings.TrimSpace(p.Text); t != "" {
			out = append(out, t)
		}
	}
	return strings.TrimSpace(strings.Join(out, "\n\n"))
}

// kimiSessionID 使用会话目录名（新版 context.jsonl）或文件名（旧版）。
func kimiSessionID(path string) string {
	if strings.EqualFold(filepath.Base(path), "context.jsonl") {
		return filepath.Base(filepath.Dir(path))
	}
	return deriveSessionID(path)
}

// isKimiSubagentPath 跳过 subagents 目录下的子代理会话，避免与主会话重复。
func isKimiSubagentPath(path string) bool {
	for _, part := range strings.Split(filepath.ToSlash(path), "/") {
		if part == "subagents" {
			return true
		}
	}
	return false
}

var _ IncrementalParser = (*kimiAdapter)(nil)
