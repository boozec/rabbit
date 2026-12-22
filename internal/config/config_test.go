package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
)

// Write a TOML file in a temporary directory and return its path
func writeConfig(t *testing.T, body string) string {
	path := filepath.Join(t.TempDir(), "rabbit.toml")
	assert.NoError(t, os.WriteFile(path, []byte(body), 0o600))
	return path
}

// TestLoad tests if defaults, `env:` tokens, `args` and workers are resolved.
func TestLoad(t *testing.T) {
	t.Setenv("TOK", "abc")

	cfg, err := Load(writeConfig(t, `
workers = ["a:1"]
token = "env:TOK"

[[job]]
name = "x"
command = "echo"
args = ["a b", "c"]

[[job]]
command = "ls -l 'my dir'"
workers = ["b:2"]
times = 3
`))
	if !assert.NoError(t, err) {
		return
	}

	assert.Equal(t, "abc", cfg.Token)
	assert.Equal(t, 1, cfg.Jobs[0].Times)
	assert.Equal(t, 1, cfg.Jobs[0].Parallel)
	assert.Equal(t, 3, cfg.Jobs[1].Times)

	argv, err := cfg.Jobs[0].Argv()
	assert.NoError(t, err)
	assert.Equal(t, []string{"echo", "a b", "c"}, argv)

	argv, err = cfg.Jobs[1].Argv()
	assert.NoError(t, err)
	assert.Equal(t, []string{"ls", "-l", "my dir"}, argv)

	assert.Equal(t, []string{"a:1"}, cfg.WorkersFor(cfg.Jobs[0]))
	assert.Equal(t, []string{"b:2"}, cfg.WorkersFor(cfg.Jobs[1]))
}

// TestLoad_Invalid tests if wrong files are refused.
func TestLoad_Invalid(t *testing.T) {
	cases := map[string]string{
		"unknown key": "workers=[\"a:1\"]\n[[job]]\ncommand=\"x\"\ntimez=2",
		"no jobs":     "workers=[\"a:1\"]",
		"no command":  "workers=[\"a:1\"]\n[[job]]\nname=\"n\"",
		"no workers":  "[[job]]\ncommand=\"x\"",
		"negative":    "workers=[\"a:1\"]\n[[job]]\ncommand=\"x\"\ntimes=-1",
		"dup name":    "workers=[\"a:1\"]\n[[job]]\nname=\"n\"\ncommand=\"x\"\n[[job]]\nname=\"n\"\ncommand=\"y\"",
		"bad quote":   "workers=[\"a:1\"]\n[[job]]\ncommand=\"echo 'x\"",
		"empty env":   "token=\"env:RABBIT_TEST_UNSET\"\nworkers=[\"a:1\"]\n[[job]]\ncommand=\"x\"",
	}

	for name, body := range cases {
		_, err := Load(writeConfig(t, body))
		assert.Error(t, err, name)
	}
}

// TestLoad_LiteralToken tests if a literal token in a readable file is a warning.
func TestLoad_LiteralToken(t *testing.T) {
	path := writeConfig(t, "token=\"s\"\nworkers=[\"a:1\"]\n[[job]]\ncommand=\"x\"")
	assert.NoError(t, os.Chmod(path, 0o644))

	cfg, err := Load(path)
	assert.NoError(t, err)
	assert.Len(t, cfg.Warnings, 1)
}
