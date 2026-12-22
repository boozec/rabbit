// Package protocol defines the wire format shared by the runner and the worker.
//
// A request is a 4-byte big-endian length followed by a JSON document.
// The response is a stream of frames, each made of a 1-byte type, a 4-byte
// big-endian payload length and the payload. The stream always ends with an
// Exit or an Error frame; the worker closes the connection afterwards.
package protocol

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
)

// Types of the frames sent by a worker
const (
	FrameStdout byte = 1 // payload: raw bytes
	FrameStderr byte = 2 // payload: raw bytes
	FrameExit   byte = 3 // payload: int32 exit code, big-endian
	FrameError  byte = 4 // payload: UTF-8 message (worker-side failure)
)

// Size limits, in bytes, for requests and frames
const (
	MaxRequestSize = 1 << 20  // 1 MiB
	MaxFrameSize   = 1 << 16  // 64 KiB
	ChunkSize      = 32 << 10 // size of the stdout/stderr chunks sent by workers
)

// `Request` is what a runner sends to a worker: the command line to execute
// and the optional shared secret
type Request struct {
	Args  []string `json:"args"`
	Token string   `json:"token,omitempty"`
}

// Write a request as a length-prefixed JSON document
func WriteRequest(w io.Writer, req Request) error {
	body, err := json.Marshal(req)
	if err != nil {
		return err
	}
	if len(body) > MaxRequestSize {
		return fmt.Errorf("command too large (%d bytes, max %d)", len(body), MaxRequestSize)
	}
	buf := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(buf, uint32(len(body)))
	copy(buf[4:], body)
	_, err = w.Write(buf) // single write: no partial header/body interleaving
	return err
}

// Read a request, refusing the ones bigger than `MaxRequestSize`
func ReadRequest(r io.Reader) (Request, error) {
	var req Request
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return req, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n == 0 || n > MaxRequestSize {
		return req, fmt.Errorf("invalid request size %d", n)
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		return req, err
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return req, fmt.Errorf("invalid request: %w", err)
	}
	return req, nil
}

// Write a single frame of the given type
func WriteFrame(w io.Writer, typ byte, payload []byte) error {
	if len(payload) > MaxFrameSize {
		return errors.New("frame too large")
	}
	buf := make([]byte, 5+len(payload))
	buf[0] = typ
	binary.BigEndian.PutUint32(buf[1:], uint32(len(payload)))
	copy(buf[5:], payload)
	_, err := w.Write(buf)
	return err
}

// Write the exit frame, the last one of a command that ran
func WriteExit(w io.Writer, code int32) error {
	var p [4]byte
	binary.BigEndian.PutUint32(p[:], uint32(code))
	return WriteFrame(w, FrameExit, p[:])
}

// Read a single frame, refusing the ones bigger than `MaxFrameSize`
func ReadFrame(r io.Reader) (byte, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	n := binary.BigEndian.Uint32(hdr[1:])
	if n > MaxFrameSize {
		return 0, nil, fmt.Errorf("invalid frame size %d", n)
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(r, payload); err != nil {
		return 0, nil, err
	}
	return hdr[0], payload, nil
}

// Get the exit code from the payload of an exit frame
func ExitCode(payload []byte) (int32, error) {
	if len(payload) != 4 {
		return 0, errors.New("malformed exit frame")
	}
	return int32(binary.BigEndian.Uint32(payload)), nil
}

// Split a command line into arguments honouring single quotes, double quotes
// and backslash escapes. Like a minimal POSIX shell, but without any expansion.
func SplitCommand(s string) ([]string, error) {
	var args []string
	var cur strings.Builder
	inArg := false
	var quote rune
	escaped := false

	for _, r := range s {
		switch {
		case escaped:
			cur.WriteRune(r)
			escaped = false
		case quote == '\'':
			if r == '\'' {
				quote = 0
			} else {
				cur.WriteRune(r)
			}
		case quote == '"':
			switch r {
			case '"':
				quote = 0
			case '\\':
				escaped = true
			default:
				cur.WriteRune(r)
			}
		case r == '\\':
			escaped, inArg = true, true
		case r == '\'' || r == '"':
			quote, inArg = r, true
		case r == ' ' || r == '\t' || r == '\n' || r == '\r':
			if inArg {
				args = append(args, cur.String())
				cur.Reset()
				inArg = false
			}
		default:
			cur.WriteRune(r)
			inArg = true
		}
	}
	if escaped {
		return nil, errors.New("trailing backslash in command")
	}
	if quote != 0 {
		return nil, errors.New("unterminated quote in command")
	}
	if inArg {
		args = append(args, cur.String())
	}
	return args, nil
}
