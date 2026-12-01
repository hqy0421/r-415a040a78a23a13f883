package forward

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// JournalRecovery describes the prefix recovered from a damaged JSONL journal.
type JournalRecovery struct {
	Lines          int    `json:"lines"`
	Recovered      int    `json:"recovered"`
	CorruptLine    int    `json:"corrupt_line,omitempty"`
	CorruptReason  string `json:"corrupt_reason,omitempty"`
	TruncatedBytes int64  `json:"truncated_bytes,omitempty"`
	Repaired       bool   `json:"repaired"`
}

// Recover reads the append-only JSONL journal and returns the receipts from
// the provably complete prefix. A torn or corrupt tail line terminates the
// scan; the file is truncated at the start of that line so the last complete
// receipts are preserved and later appends continue from a clean boundary.
// Unlike ReadAll, a damaged tail never makes recovery fail.
func (j *Journal) Recover() ([]Receipt, *JournalRecovery, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return recoverReceiptJournal(j.path)
}

func recoverReceiptJournal(path string) ([]Receipt, *JournalRecovery, error) {
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, &JournalRecovery{}, nil
	}
	if err != nil {
		return nil, nil, err
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return nil, nil, err
	}
	size := info.Size()
	reader := bufio.NewReader(file)
	recovery := &JournalRecovery{}
	receipts := make([]Receipt, 0)
	var offset int64
	lineNo := 0
	for {
		line, readErr := reader.ReadBytes('\n')
		lineNo++
		lineStart := offset
		offset += int64(len(line))
		recovery.Lines = lineNo

		trimmed := bytes.TrimSuffix(line, []byte{'\n'})
		trimmed = bytes.TrimSuffix(trimmed, []byte{'\r'})
		if len(bytes.TrimSpace(trimmed)) > 0 {
			var receipt Receipt
			if jsonErr := json.Unmarshal(trimmed, &receipt); jsonErr != nil {
				recovery.CorruptLine = lineNo
				recovery.CorruptReason = jsonErr.Error()
				recovery.TruncatedBytes = size - lineStart
				if truncErr := truncateJournalTail(path, lineStart); truncErr != nil {
					return receipts, recovery, truncErr
				}
				recovery.Repaired = true
				return receipts, recovery, nil
			}
			receipts = append(receipts, receipt)
			recovery.Recovered++
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				return receipts, recovery, nil
			}
			return receipts, recovery, readErr
		}
	}
}

func truncateJournalTail(path string, offset int64) error {
	file, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer file.Close()
	if err := file.Truncate(offset); err != nil {
		return err
	}
	return file.Sync()
}

// Rotate renames the active journal to the next numbered sibling
// (<path>.001, <path>.002, ...) and returns the rotated path. The next Append
// creates a fresh active file. Rotation is serialized with appends.
func (j *Journal) Rotate() (string, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if _, err := os.Stat(j.path); errors.Is(err, os.ErrNotExist) {
		return "", nil
	} else if err != nil {
		return "", err
	}
	dir := filepath.Dir(j.path)
	base := filepath.Base(j.path)
	for index := 1; ; index++ {
		candidate := filepath.Join(dir, fmt.Sprintf("%s.%03d", base, index))
		if _, err := os.Stat(candidate); err == nil {
			continue
		} else if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		if err := os.Rename(j.path, candidate); err != nil {
			return "", err
		}
		return candidate, nil
	}
}

// ReadSegment reads one rotated journal file (a sibling produced by Rotate).
// It is a small helper for generation-aware sweeps over journal generations.
func ReadJournalSegment(path string) ([]Receipt, error) {
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
	var receipts []Receipt
	line := 0
	for scanner.Scan() {
		line++
		var receipt Receipt
		if err := json.Unmarshal(scanner.Bytes(), &receipt); err != nil {
			return nil, fmt.Errorf("receipt journal segment %s line %d: %w", path, line, err)
		}
		receipts = append(receipts, receipt)
	}
	return receipts, scanner.Err()
}
