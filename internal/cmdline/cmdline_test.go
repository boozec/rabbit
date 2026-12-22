package cmdline

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestSplit tests if a command line is split honouring quotes.
func TestSplit(t *testing.T) {
	cases := map[string][]string{
		`ls -l  /tmp`:              {"ls", "-l", "/tmp"},
		`echo "hello world" 'a b'`: {"echo", "hello world", "a b"},
		`sh -c "echo \"x\" && ls"`: {"sh", "-c", `echo "x" && ls`},
		`echo a\ b ""`:             {"echo", "a b", ""},
		"  ls\n":                   {"ls"},
		``:                         nil,
	}

	for in, want := range cases {
		got, err := Split(in)
		assert.NoError(t, err, in)
		assert.Equal(t, want, got, in)
	}
}

// TestSplit_Invalid tests if an unterminated quote or escape is an error.
func TestSplit_Invalid(t *testing.T) {
	for _, in := range []string{`echo "x`, `echo 'x`, `echo \`} {
		_, err := Split(in)
		assert.Error(t, err, in)
	}
}
