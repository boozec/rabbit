package cmd

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/boozec/rabbit/internal/config"
	"github.com/boozec/rabbit/internal/server"
	"github.com/stretchr/testify/assert"
	"go.uber.org/zap"
)

// Start a worker that is stopped at the end of the test
func startWorker(t *testing.T) string {
	s := server.NewServer("127.0.0.1:0")
	s.Logger = zap.NewNop()

	go s.Start()
	t.Cleanup(func() { s.Stop() })

	for i := 0; i < 100; i++ {
		if addr := s.Addr(); addr != "" {
			return addr
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("worker did not start")
	return ""
}

// Parse a TOML body as a job file
func loadConfig(t *testing.T, body string) *config.Config {
	path := filepath.Join(t.TempDir(), "rabbit.toml")
	assert.NoError(t, os.WriteFile(path, []byte(body), 0o600))

	cfg, err := config.Load(path)
	assert.NoError(t, err)
	return cfg
}

// Read a file, or an empty string if it does not exist
func readFile(path string) string {
	data, _ := os.ReadFile(path)
	return string(data)
}

// TestRunJobs_Redirect tests if every run writes on its own file, and if
// stdout and stderr on the same path are merged.
func TestRunJobs_Redirect(t *testing.T) {
	addr := startWorker(t)
	dir := t.TempDir()

	cfg := loadConfig(t, `
workers = ["`+addr+`"]

[[job]]
name = "per-run"
command = "echo"
args = ["run"]
times = 3
parallel = 2
stdout = "`+dir+`/sub/out-{n}.log"

[[job]]
name = "shared"
command = "sh -c 'echo o; echo e >&2'"
times = 2
stdout = "`+dir+`/all.log"
stderr = "`+dir+`/all.log"
`)

	assert.NoError(t, runJobs(context.Background(), cfg, "", "", 5))

	for _, n := range []string{"1", "2", "3"} {
		assert.Equal(t, "run\n", readFile(filepath.Join(dir, "sub", "out-"+n+".log")))
	}

	merged := readFile(filepath.Join(dir, "all.log"))
	assert.Contains(t, merged, "o\n")
	assert.Contains(t, merged, "e\n")
	assert.Len(t, merged, 8)
}

// TestRunJobs_Append tests if `append` keeps the old content, and if the
// default truncates it.
func TestRunJobs_Append(t *testing.T) {
	addr := startWorker(t)
	path := filepath.Join(t.TempDir(), "out.log")
	assert.NoError(t, os.WriteFile(path, []byte("old\n"), 0o644))

	body := func(appendMode string) string {
		return `
workers = ["` + addr + `"]

[[job]]
command = "echo new"
append = ` + appendMode + `
stdout = "` + path + `"
`
	}

	assert.NoError(t, runJobs(context.Background(), loadConfig(t, body("true")), "", "", 5))
	assert.Equal(t, "old\nnew\n", readFile(path))

	assert.NoError(t, runJobs(context.Background(), loadConfig(t, body("false")), "", "", 5))
	assert.Equal(t, "new\n", readFile(path))
}

// TestRunJobs_Failure tests if a failure stops the next jobs, unless
// `continue_on_error` is set, and if the remote exit code is returned.
func TestRunJobs_Failure(t *testing.T) {
	addr := startWorker(t)
	dir := t.TempDir()

	body := func(continueOnError string) string {
		return `
workers = ["` + addr + `"]

[[job]]
command = "sh -c 'exit 7'"
continue_on_error = ` + continueOnError + `

[[job]]
name = "second"
command = "echo second"
stdout = "` + dir + `/second-` + continueOnError + `.log"
`
	}

	var exitErr *ExitError

	err := runJobs(context.Background(), loadConfig(t, body("false")), "", "", 5)
	assert.ErrorAs(t, err, &exitErr)
	assert.Equal(t, 7, exitErr.Code)
	assert.Empty(t, readFile(filepath.Join(dir, "second-false.log")))

	err = runJobs(context.Background(), loadConfig(t, body("true")), "", "", 5)
	assert.ErrorAs(t, err, &exitErr)
	assert.Equal(t, 7, exitErr.Code)
	assert.Equal(t, "second\n", readFile(filepath.Join(dir, "second-true.log")))
}

// TestRunJobs_Only tests if only the job with the given name is run.
func TestRunJobs_Only(t *testing.T) {
	addr := startWorker(t)

	cfg := loadConfig(t, `
workers = ["`+addr+`"]

[[job]]
name = "a"
command = "true"
`)

	assert.Error(t, runJobs(context.Background(), cfg, "unknown", "", 5))
	assert.NoError(t, runJobs(context.Background(), cfg, "a", "", 5))
}
