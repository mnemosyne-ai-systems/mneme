package filewatcher

import (
	"encoding/json"
	"strconv"
	"strings"

	"github.com/mnemosyne-ai-systems/mneme/pkg/models"
)

const frameworkClaudeCode = "claude-code"

// claudeCodeAdapter 解析 Claude Code 的会话记录（~/.claude/projects/**/*.jsonl）。
type claudeCodeAdapter struct{}

func (a *claudeCodeAdapter) Name() string { return frameworkClaudeCode }

func (a *claudeCodeAdapter) Match(ext string, head []byte) bool {
	if ext != ".jsonl" {
		return false
	}
	c := compactJSON(head)
	if matchesAny(c, `"parentUuid":`, `"isSidechain":`, `"userType":`) {
		return true
	}
	return strings.Contains(c, `"sessionId":`) && strings.Contains(c, `"message":{`)
}

// claudeCodeRecord 是 Claude Code JSONL 的一行。
type claudeCodeRecord struct {
	Type        string             `json:"type"`
	UUID        string             `json:"uuid"`
	SessionID   string             `json:"sessionId"`
	Timestamp   string             `json:"timestamp"`
	Cwd         string             `json:"cwd"`
	IsSidechain bool               `json:"isSidechain"`
	Message     *claudeCodeMessage `json:"message"`
}

type claudeCodeMessage struct {
	ID      string           `json:"id"`
	Role    string           `json:"role"`
	Model   string           `json:"model"`
	Content json.RawMessage  `json:"content"`
	Usage   *claudeCodeUsage `json:"usage"`
}

type claudeCodeUsage struct {
	InputTokens  int32 `json:"input_tokens"`
	OutputTokens int32 `json:"output_tokens"`
}

func (a *claudeCodeAdapter) Parse(path, tenantID string) ([]*models.HistoryMessage, error) {
	res, err := a.parseFrom(path, tenantID, Cursor{}, false)
	return res.Messages, err
}

func (a *claudeCodeAdapter) ParseFrom(path, tenantID string, from Cursor) (ParseResult, error) {
	return a.parseFrom(path, tenantID, from, true)
}

func (a *claudeCodeAdapter) parseFrom(path, tenantID string, from Cursor, allowIncomplete bool) (ParseResult, error) {
	fallbackSession := deriveSessionID(path)
	var out []*models.HistoryMessage
	cursor, stats, err := scanFileLines(path, from, allowIncomplete, func(lineNo int64, raw []byte, terminated bool) error {
		line := strings.TrimSpace(string(raw))
		if line == "" {
			return nil
		}
		var rec claudeCodeRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			// 会话文件可能正在追加：增量模式下不消费未完成的末尾行。
			if allowIncomplete && !terminated {
				return errIncompleteLine
			}
			return nil
		}
		if rec.Message == nil || (rec.Type != "user" && rec.Type != "assistant") {
			return nil
		}
		text, hasToolResult := contentText(rec.Message.Content)
		if text == "" {
			return nil
		}
		role := normalizeRole(rec.Message.Role)
		if role == "" {
			role = normalizeRole(rec.Type)
		}
		if role == "" {
			return nil
		}
		if hasToolResult && role == models.RoleUser {
			role = models.RoleTool
		}

		msg := &models.HistoryMessage{
			MessageID: firstNonEmpty(rec.UUID, rec.Message.ID, deriveID(path, strconv.FormatInt(lineNo, 10)+text)),
			TenantID:  tenantID,
			SessionID: firstNonEmpty(rec.SessionID, fallbackSession),
			Role:      role,
			Content:   text,
			ModelName: rec.Message.Model,
			CreatedAt: parseTimeOrFileMtime(rec.Timestamp, path),
		}
		if rec.Message.Usage != nil {
			msg.PromptTokens = rec.Message.Usage.InputTokens
			msg.CompletionTokens = rec.Message.Usage.OutputTokens
		}
		setFrameworkMetadata(msg, frameworkClaudeCode, map[string]interface{}{
			"cwd":       rec.Cwd,
			"sidechain": rec.IsSidechain,
		})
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

var _ IncrementalParser = (*claudeCodeAdapter)(nil)
