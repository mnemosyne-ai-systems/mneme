package filewatcher

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

const (
	headFingerprintBytes = 64 << 10
	tailFingerprintBytes = 4 << 10
)

// fileMark 是单个文件的处理水位线。
type fileMark struct {
	Size     int64  `json:"size"`
	ModUnix  int64  `json:"mod_unix"`
	ModNano  int64  `json:"mod_nano,omitempty"`
	Checksum string `json:"checksum,omitempty"`

	// v2 增量游标：Offset 是已消费到的字节位置，Line 是已消费的完整行数。
	// 头尾指纹用于确认文件仍是同一份追加写内容；不匹配时回退全量解析。
	Offset     int64  `json:"offset,omitempty"`
	Line       int64  `json:"line,omitempty"`
	HeadHash   string `json:"head_hash,omitempty"`
	TailHash   string `json:"tail_hash,omitempty"`
	TailNoNL   bool   `json:"tail_no_newline,omitempty"`
	LastLineAt int64  `json:"last_line_start,omitempty"`
	// LastLineHash 覆盖未换行尾行的全部字节；Offset 之前的指纹无法覆盖它。
	LastLineHash string          `json:"last_line_hash,omitempty"`
	Resume       json.RawMessage `json:"resume,omitempty"`
	// NonStreaming 表示该文件格式只能全量解析；用于区分“已处理的非增量文件”
	// 与“没有 offset 的旧版状态”。
	NonStreaming bool `json:"non_streaming,omitempty"`
}

// planKind 是单个文件的处理策略。
type planKind int

const (
	planSkip planKind = iota
	planIncremental
	planFull
)

// filePlan 描述一次文件处理应从哪里开始。
type filePlan struct {
	Kind   planKind
	Reason string
	Cursor Cursor
}

// State 记录已处理文件的水位线，防止重复处理。
type State struct {
	mu     sync.Mutex
	saveMu sync.Mutex
	path   string
	marks  map[string]fileMark
}

// LoadState 从磁盘加载水位线；文件不存在时返回空状态。
func LoadState(path string) (*State, error) {
	s := &State{path: path, marks: map[string]fileMark{}}
	if path == "" {
		return s, nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return s, nil
		}
		return nil, fmt.Errorf("filewatcher: load state: %w", err)
	}
	if len(raw) == 0 {
		return s, nil
	}
	if err := json.Unmarshal(raw, &s.marks); err != nil {
		return nil, fmt.Errorf("filewatcher: parse state: %w", err)
	}
	return s, nil
}

// Save 持久化水位线。saveMu 保证多个文件的并发处理不会用旧快照覆盖新状态。
func (s *State) Save() error {
	if s.path == "" {
		return nil
	}
	s.saveMu.Lock()
	defer s.saveMu.Unlock()

	s.mu.Lock()
	raw, err := json.MarshalIndent(s.marks, "", "  ")
	s.mu.Unlock()
	if err != nil {
		return fmt.Errorf("filewatcher: marshal state: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		return fmt.Errorf("filewatcher: create state dir: %w", err)
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return fmt.Errorf("filewatcher: write state: %w", err)
	}
	if err := os.Rename(tmp, s.path); err != nil {
		return fmt.Errorf("filewatcher: commit state: %w", err)
	}
	return nil
}

// Plan 根据文件当前状态和上次水位线决定跳过、增量还是全量处理。
func (s *State) Plan(path string, incremental bool) (filePlan, error) {
	info, err := os.Stat(path)
	if err != nil {
		return filePlan{}, fmt.Errorf("filewatcher: stat %s: %w", path, err)
	}
	size := info.Size()
	modTime := info.ModTime()
	mod := modTime.Unix()
	modNano := modTime.UnixNano()

	s.mu.Lock()
	prev, ok := s.marks[path]
	s.mu.Unlock()

	var plan filePlan
	if ok && prev.Size == size && sameModTime(prev, mod, modNano) {
		// 旧版状态没有 offset：非空文件必须完整解析一次，完成 v2 迁移。
		// NonStreaming 是已处理的非增量文件，TailNoNL 是已消费的 v2 尾行游标。
		if isLegacyMark(prev) && size > 0 {
			plan.Kind = planFull
			plan.Reason = "legacy_state"
			return plan, nil
		}
		plan.Kind = planSkip
		plan.Reason = "unchanged"
		return plan, nil
	}
	if !ok {
		plan.Kind = planFull
		plan.Reason = "first_run"
		return plan, nil
	}
	if !incremental {
		plan.Kind = planFull
		plan.Reason = "disabled"
		return plan, nil
	}
	if prev.NonStreaming && size > 0 {
		plan.Kind = planFull
		plan.Reason = "unsupported"
		return plan, nil
	}
	if isLegacyMark(prev) && size > 0 {
		plan.Kind = planFull
		plan.Reason = "legacy_state"
		return plan, nil
	}
	if size < prev.Size {
		plan.Kind = planFull
		plan.Reason = "truncated"
		return plan, nil
	}
	if size == prev.Size {
		// 大小不变但 mtime 变了，视为原地改写。
		plan.Kind = planFull
		plan.Reason = "rewritten"
		return plan, nil
	}

	okFingerprint, err := verifyFingerprint(path, prev)
	if err != nil {
		return filePlan{}, err
	}
	if !okFingerprint {
		plan.Kind = planFull
		plan.Reason = "rewritten"
		return plan, nil
	}
	okTail, err := verifyTailLine(path, prev)
	if err != nil {
		return filePlan{}, err
	}
	if !okTail {
		plan.Kind = planFull
		plan.Reason = "rewritten"
		return plan, nil
	}

	plan.Kind = planIncremental
	plan.Reason = "append"
	plan.Cursor = Cursor{
		Offset:     prev.Offset,
		Line:       prev.Line,
		TailNoNL:   prev.TailNoNL,
		LastLineAt: prev.LastLineAt,
		Resume:     prev.Resume,
	}
	return plan, nil
}

// Commit 记录文件已处理。
func (s *State) Commit(path string, mark fileMark) {
	s.mu.Lock()
	s.marks[path] = mark
	s.mu.Unlock()
}

// Len 返回已记录文件数。
func (s *State) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.marks)
}

// sameModTime 优先比较纳秒时间，兼容没有 mod_nano 的旧状态。
func sameModTime(prev fileMark, mod, modNano int64) bool {
	if prev.ModNano != 0 {
		return prev.ModNano == modNano
	}
	return prev.ModUnix == mod
}

// isLegacyMark 判断是否是 v2 之前的状态：没有 offset / line / 尾行游标。
func isLegacyMark(prev fileMark) bool {
	return prev.Offset == 0 && prev.Line == 0 && !prev.TailNoNL && !prev.NonStreaming
}

// verifyTailLine 校验上次消费的未换行尾行没有被原地改写。
func verifyTailLine(path string, prev fileMark) (bool, error) {
	if !prev.TailNoNL {
		return true, nil
	}
	if prev.LastLineHash == "" || prev.LastLineAt < 0 || prev.LastLineAt > prev.Size {
		return false, nil
	}
	sum, err := hashRange(path, prev.LastLineAt, prev.Size)
	if err != nil {
		return false, err
	}
	return sum == prev.LastLineHash, nil
}

// verifyFingerprint 校验 offset 之前的头尾内容没有变化。
func verifyFingerprint(path string, prev fileMark) (bool, error) {
	if prev.Offset <= 0 {
		return true, nil
	}
	if prev.HeadHash == "" || prev.TailHash == "" {
		// 没有指纹（例如上次提交指纹失败）时无法安全增量。
		return false, nil
	}
	head, tail, err := fingerprintFile(path, prev.Offset)
	if err != nil {
		return false, err
	}
	return head == prev.HeadHash && tail == prev.TailHash, nil
}

// fingerprintFile 返回文件前 min(offset, 64KiB) 与 offset 前 4KiB 的短哈希。
func fingerprintFile(path string, offset int64) (string, string, error) {
	if offset <= 0 {
		return "", "", nil
	}
	f, err := os.Open(path)
	if err != nil {
		return "", "", fmt.Errorf("filewatcher: fingerprint %s: %w", path, err)
	}
	defer func() { _ = f.Close() }()

	headLen := min(offset, int64(headFingerprintBytes))
	head := make([]byte, headLen)
	if _, err := io.ReadFull(f, head); err != nil {
		return "", "", fmt.Errorf("filewatcher: fingerprint head %s: %w", path, err)
	}

	tailLen := min(offset, int64(tailFingerprintBytes))
	tail := make([]byte, tailLen)
	if _, err := f.ReadAt(tail, offset-tailLen); err != nil {
		return "", "", fmt.Errorf("filewatcher: fingerprint tail %s: %w", path, err)
	}
	return shortHash(head), shortHash(tail), nil
}

// hashRange 返回 [start, end) 字节的短哈希。
func hashRange(path string, start, end int64) (string, error) {
	if start < 0 || end < start {
		return "", fmt.Errorf("filewatcher: invalid hash range %d-%d for %s", start, end, path)
	}
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("filewatcher: hash %s: %w", path, err)
	}
	defer func() { _ = f.Close() }()

	h := sha256.New()
	if _, err := io.Copy(h, io.NewSectionReader(f, start, end-start)); err != nil {
		return "", fmt.Errorf("filewatcher: hash %s: %w", path, err)
	}
	return hex.EncodeToString(h.Sum(nil)[:16]), nil
}

func shortHash(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:16])
}
