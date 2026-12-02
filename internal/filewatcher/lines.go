package filewatcher

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/mnemosyne-ai-systems/mneme/pkg/models"
)

const maxJSONLineBytes = 8 << 20

// ErrFullParseRequired 表示增量游标不足以安全继续，调用方应回退全量解析。
var ErrFullParseRequired = errors.New("filewatcher: full parse required")

var errLineTooLong = errors.New("filewatcher: line too long")

// errIncompleteLine 表示末尾行尚未写完，扫描器不会消费它，等待下一次追加。
var errIncompleteLine = errors.New("filewatcher: incomplete line")

// Cursor 是 JSONL 类文件的增量读取位置。
type Cursor struct {
	Offset     int64
	Line       int64
	TailNoNL   bool
	LastLineAt int64
	Resume     json.RawMessage
}

// ParseResult 是一次解析的结果和下一次可用的游标。
type ParseResult struct {
	Messages  []*models.HistoryMessage
	Next      Cursor
	BytesRead int64
	FileSize  int64
	ModUnix   int64
	ModNano   int64
	Streaming bool
	// Fallback 表示增量游标失效，本次实际执行了全量解析。
	Fallback bool
}

// IncrementalParser 是可选接口；实现它的解析器可以从 Cursor 继续读取。
type IncrementalParser interface {
	ParseFrom(path, tenantID string, from Cursor) (ParseResult, error)
}

// lineStats 记录解析时看到的文件快照，避免解析后再次 stat 造成漏读。
type lineStats struct {
	FileSize  int64
	ModUnix   int64
	ModNano   int64
	BytesRead int64
}

// scanFileLines 从 from.Offset 开始逐行读取，并把行号继续传给回调。
// allowIncomplete 为 true 时，末尾没有换行且解析失败的行不会被消费，
// 等待下一次追加补全；解析成功的末尾行会被消费并标记 TailNoNL。
func scanFileLines(path string, from Cursor, allowIncomplete bool, fn func(lineNo int64, line []byte, terminated bool) error) (Cursor, lineStats, error) {
	f, err := os.Open(path)
	if err != nil {
		return Cursor{}, lineStats{}, fmt.Errorf("filewatcher: open %s: %w", path, err)
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return Cursor{}, lineStats{}, fmt.Errorf("filewatcher: stat %s: %w", path, err)
	}
	stats := lineStats{
		FileSize: info.Size(),
		ModUnix:  info.ModTime().Unix(),
		ModNano:  info.ModTime().UnixNano(),
	}
	if from.Offset < 0 || from.Offset > stats.FileSize {
		return Cursor{}, stats, ErrFullParseRequired
	}

	next := from
	if next.TailNoNL && next.Offset < stats.FileSize {
		// 上一次消费了没有换行结尾的末行。正常追加应先补上换行；
		// 如果直接续写该行，说明上次只是半行，必须回退全量重解析。
		prefix := make([]byte, 2)
		n, rerr := f.ReadAt(prefix, next.Offset)
		if rerr != nil && rerr != io.EOF {
			return Cursor{}, stats, fmt.Errorf("filewatcher: read tail %s: %w", path, rerr)
		}
		switch {
		case n > 0 && prefix[0] == '\n':
			next.Offset++
			next.TailNoNL = false
			next.LastLineAt = 0
		case n > 1 && prefix[0] == '\r' && prefix[1] == '\n':
			next.Offset += 2
			next.TailNoNL = false
			next.LastLineAt = 0
		default:
			return Cursor{}, stats, ErrFullParseRequired
		}
	}

	if next.Offset < stats.FileSize {
		if _, err := f.Seek(next.Offset, io.SeekStart); err != nil {
			return Cursor{}, stats, fmt.Errorf("filewatcher: seek %s: %w", path, err)
		}
		limited := io.LimitReader(f, stats.FileSize-next.Offset)
		reader := &lineCursorReader{
			r:   bufio.NewReaderSize(limited, 64*1024),
			pos: next.Offset,
		}
		currentLine := next.Line
		for {
			data, start, end, terminated, rerr := reader.readLine()
			if rerr == io.EOF {
				break
			}
			if rerr != nil {
				return Cursor{}, stats, fmt.Errorf("filewatcher: read %s: %w", path, rerr)
			}
			lineNo := currentLine + 1
			if err := fn(lineNo, data, terminated); err != nil {
				if !terminated && allowIncomplete {
					// 不消费未完成行，下一次从同一位置重试。
					// currentLine 已包含本批成功消费的完整行，必须一并保存。
					next.Offset = start
					next.Line = currentLine
					next.TailNoNL = false
					next.LastLineAt = 0
					stats.BytesRead = next.Offset - from.Offset
					return next, stats, nil
				}
				return Cursor{}, stats, err
			}
			currentLine = lineNo
			next.Offset = end
			next.TailNoNL = !terminated
			if terminated {
				next.LastLineAt = 0
			} else {
				next.LastLineAt = start
			}
		}
		next.Line = currentLine
	}

	stats.BytesRead = next.Offset - from.Offset
	return next, stats, nil
}

// lineCursorReader 按行读取并维护精确字节位置。
type lineCursorReader struct {
	r   *bufio.Reader
	pos int64
}

func (lr *lineCursorReader) readLine() (data []byte, start, end int64, terminated bool, err error) {
	start = lr.pos
	var buf []byte
	for {
		frag, rerr := lr.r.ReadSlice('\n')
		lr.pos += int64(len(frag))

		if rerr == nil {
			buf = append(buf, frag...)
			buf = bytes.TrimSuffix(buf, []byte("\n"))
			buf = bytes.TrimSuffix(buf, []byte("\r"))
			return buf, start, lr.pos, true, nil
		}
		if rerr == bufio.ErrBufferFull {
			buf = append(buf, frag...)
			if len(buf) > maxJSONLineBytes {
				return nil, start, lr.pos, false, errLineTooLong
			}
			continue
		}
		if rerr == io.EOF {
			if len(frag) == 0 && len(buf) == 0 {
				return nil, start, lr.pos, false, io.EOF
			}
			buf = append(buf, frag...)
			if len(buf) > maxJSONLineBytes {
				return nil, start, lr.pos, false, errLineTooLong
			}
			return buf, start, lr.pos, false, nil
		}
		return nil, start, lr.pos, false, rerr
	}
}
