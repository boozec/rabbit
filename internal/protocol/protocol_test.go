package protocol

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestSplitCommand tests if a command line is split honouring quotes.
func TestSplitCommand(t *testing.T) {
	cases := map[string][]string{
		`ls -l  /tmp`:              {"ls", "-l", "/tmp"},
		`echo "hello world" 'a b'`: {"echo", "hello world", "a b"},
		`sh -c "echo \"x\" && ls"`: {"sh", "-c", `echo "x" && ls`},
		`echo a\ b ""`:             {"echo", "a b", ""},
		"  ls\n":                   {"ls"},
		``:                         nil,
	}

	for in, want := range cases {
		got, err := SplitCommand(in)
		assert.NoError(t, err, in)
		assert.Equal(t, want, got, in)
	}
}

// TestSplitCommand_Invalid tests if an unterminated quote or escape is an error.
func TestSplitCommand_Invalid(t *testing.T) {
	for _, in := range []string{`echo "x`, `echo 'x`, `echo \`} {
		_, err := SplitCommand(in)
		assert.Error(t, err, in)
	}
}

// TestRequest tests if a request survives a write and a read.
func TestRequest(t *testing.T) {
	var b bytes.Buffer

	assert.NoError(t, WriteRequest(&b, Request{Args: []string{"a", "b c"}, Token: "t"}))

	req, err := ReadRequest(&b)
	assert.NoError(t, err)
	assert.Equal(t, []string{"a", "b c"}, req.Args)
	assert.Equal(t, "t", req.Token)
}

// TestRequest_TooLarge tests if a request header with a huge size is refused.
func TestRequest_TooLarge(t *testing.T) {
	_, err := ReadRequest(bytes.NewReader([]byte{0xff, 0xff, 0xff, 0xff}))
	assert.Error(t, err)
}

// TestFrames tests if the frames survive a write and a read.
func TestFrames(t *testing.T) {
	var b bytes.Buffer

	assert.NoError(t, WriteFrame(&b, FrameStdout, []byte("hi")))
	assert.NoError(t, WriteExit(&b, 7))

	typ, payload, err := ReadFrame(&b)
	assert.NoError(t, err)
	assert.Equal(t, FrameStdout, typ)
	assert.Equal(t, "hi", string(payload))

	typ, payload, err = ReadFrame(&b)
	assert.NoError(t, err)
	assert.Equal(t, FrameExit, typ)

	code, err := ExitCode(payload)
	assert.NoError(t, err)
	assert.Equal(t, int32(7), code)
}
