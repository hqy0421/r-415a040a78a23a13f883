package monitor

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
)

// The reconciliation archive is a directory of immutable segment files. Each
// segment is a sequence of self-delimiting frames: a fixed header carrying the
// payload length and a CRC-32 of the payload, followed by the JSON payload.
//
// A torn write or a corrupted tail frame is detectable without trusting the
// surrounding bytes: the reader stops at the first invalid frame and repairs
// the segment by truncating at that boundary, so every frame before it is a
// provably complete record and the last complete conclusion survives.
const (
	frameMagic      = "GFAR" // GroupFerry Archive Record
	frameVersion    = byte(1)
	frameHeaderLen  = 16
	maxFramePayload = 64 << 20

	segmentPrefix = "seg-"
	segmentSuffix = ".log"
	segmentFormat = segmentPrefix + "%06d" + segmentSuffix
)

// Frame kinds tag the JSON payload carried by a frame.
const (
	frameConclusion byte = 1 // storedConclusion: one reconciled datagram conclusion
	frameScopeEnd   byte = 2 // scopeEndFrame: a reconciliation range was closed
	frameHold       byte = 3 // holdFrame: an active investigation pins a datagram
	frameRelease    byte = 4 // releaseFrame: investigation hold released
	frameTombstone  byte = 5 // tombstoneFrame: evidence was actively purged
)

type scannedFrame struct {
	kind    byte
	payload []byte
}

func encodeFrame(kind byte, payload []byte) ([]byte, error) {
	if len(payload) > maxFramePayload {
		return nil, fmt.Errorf("archive frame payload %d exceeds limit %d", len(payload), maxFramePayload)
	}
	frame := make([]byte, frameHeaderLen+len(payload))
	copy(frame[0:4], frameMagic)
	frame[4] = frameVersion
	frame[5] = kind
	// frame[6:8] flags, reserved.
	binary.BigEndian.PutUint32(frame[8:12], uint32(len(payload)))
	binary.BigEndian.PutUint32(frame[12:16], crc32.ChecksumIEEE(payload))
	copy(frame[frameHeaderLen:], payload)
	return frame, nil
}

// tailTruncation describes the unrecoverable suffix of a segment.
type tailTruncation struct {
	Segment   string
	Offset    int64
	LostBytes int64
	Reason    string
}

// scanSegment reads every complete, checksum-valid frame from path. The first
// malformed or checksum-invalid frame terminates the scan; the file is
// truncated at that frame's start so the provably complete prefix becomes the
// durable log again. A clean EOF returns the frames and no truncation.
func scanSegment(path string) ([]scannedFrame, *tailTruncation, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return nil, nil, err
	}
	size := info.Size()
	name := filepath.Base(path)

	frames := make([]scannedFrame, 0, 16)
	offset := int64(0)
	for {
		header := make([]byte, frameHeaderLen)
		n, err := io.ReadFull(file, header)
		if err == io.EOF && n == 0 {
			return frames, nil, nil
		}
		if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) {
			return frames, nil, err
		}
		if err != nil {
			// Partial header: a torn tail.
			trunc := &tailTruncation{Segment: name, Offset: offset, LostBytes: size - offset, Reason: "truncated frame header"}
			if repairErr := truncateTail(path, offset); repairErr != nil {
				return frames, trunc, repairErr
			}
			return frames, trunc, nil
		}
		if string(header[0:4]) != frameMagic || header[4] != frameVersion {
			trunc := &tailTruncation{Segment: name, Offset: offset, LostBytes: size - offset, Reason: "bad frame magic or version"}
			if repairErr := truncateTail(path, offset); repairErr != nil {
				return frames, trunc, repairErr
			}
			return frames, trunc, nil
		}
		kind := header[5]
		length := binary.BigEndian.Uint32(header[8:12])
		wantCRC := binary.BigEndian.Uint32(header[12:16])
		if length > maxFramePayload {
			trunc := &tailTruncation{Segment: name, Offset: offset, LostBytes: size - offset, Reason: fmt.Sprintf("frame length %d exceeds limit", length)}
			if repairErr := truncateTail(path, offset); repairErr != nil {
				return frames, trunc, repairErr
			}
			return frames, trunc, nil
		}
		payload := make([]byte, length)
		pn, err := io.ReadFull(file, payload)
		if err != nil {
			trunc := &tailTruncation{Segment: name, Offset: offset, LostBytes: size - offset, Reason: fmt.Sprintf("truncated frame payload (%d of %d bytes)", pn, length)}
			if repairErr := truncateTail(path, offset); repairErr != nil {
				return frames, trunc, repairErr
			}
			return frames, trunc, nil
		}
		if crc32.ChecksumIEEE(payload) != wantCRC {
			trunc := &tailTruncation{Segment: name, Offset: offset, LostBytes: size - offset, Reason: "frame checksum mismatch"}
			if repairErr := truncateTail(path, offset); repairErr != nil {
				return frames, trunc, repairErr
			}
			return frames, trunc, nil
		}
		frames = append(frames, scannedFrame{kind: kind, payload: payload})
		offset += frameHeaderLen + int64(length)
	}
}

// truncateTail removes everything at and after offset and persists the
// truncation so a repaired segment is ready for new appends.
func truncateTail(path string, offset int64) error {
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

func syncDirectory(dir string) error {
	handle, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer handle.Close()
	return handle.Sync()
}

func segmentIndex(name string) (int, bool) {
	var index int
	if _, err := fmt.Sscanf(name, segmentPrefix+"%d"+segmentSuffix, &index); err != nil {
		return 0, false
	}
	return index, true
}
