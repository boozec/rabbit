package cmd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/boozec/rabbit/internal/config"
)

// Serialize writes, so parallel runs don't interleave inside a chunk
type syncFile struct {
	mu sync.Mutex
	w  io.Writer
}

func (s *syncFile) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Write(p)
}

// Output files of a whole invocation. A path is truncated (unless `append` is
// set) only the first time it is opened, and two streams with the same path
// share one writer, so they are merged.
type sinks struct {
	mu    sync.Mutex
	files map[string]*syncFile
	all   []*os.File
}

func newSinks() *sinks { return &sinks{files: map[string]*syncFile{}} }

var (
	stdoutSink = &syncFile{w: os.Stdout}
	stderrSink = &syncFile{w: os.Stderr}
)

func (s *sinks) open(path string, appendMode bool) (*syncFile, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if f, ok := s.files[path]; ok {
		return f, nil
	}
	if dir := filepath.Dir(path); dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
	}
	flags := os.O_WRONLY | os.O_CREATE
	if appendMode {
		flags |= os.O_APPEND
	} else {
		flags |= os.O_TRUNC
	}
	f, err := os.OpenFile(path, flags, 0o644)
	if err != nil {
		return nil, err
	}
	sf := &syncFile{w: f}
	s.files[path] = sf
	s.all = append(s.all, f)
	return sf, nil
}

func (s *sinks) closeAll() {
	for _, f := range s.all {
		f.Close()
	}
}

// Get the stdout and stderr destinations of a job for one run
func (s *sinks) writers(j config.Job, n int, worker string) (io.Writer, io.Writer, error) {
	resolve := func(tmpl string, def *syncFile) (io.Writer, error) {
		if tmpl == "" {
			return def, nil
		}
		r := strings.NewReplacer("{n}", strconv.Itoa(n), "{worker}", sanitize(worker))
		return s.open(r.Replace(tmpl), j.Append)
	}
	out, err := resolve(j.Stdout, stdoutSink)
	if err != nil {
		return nil, nil, err
	}
	errOut, err := resolve(j.Stderr, stderrSink)
	if err != nil {
		return nil, nil, err
	}
	return out, errOut, nil
}

func sanitize(s string) string {
	return strings.NewReplacer(":", "_", "/", "_", "\\", "_").Replace(s)
}

func runJobs(ctx context.Context, cfg *config.Config, only string, token string, timeout uint16) error {
	jobs := cfg.Jobs
	if only != "" {
		jobs = nil
		for _, j := range cfg.Jobs {
			if j.Name == only {
				jobs = append(jobs, j)
			}
		}
		if len(jobs) == 0 {
			return fmt.Errorf("no job named %q in %s", only, configFile)
		}
	}

	sk := newSinks()
	defer sk.closeAll()

	var firstErr error
	note := func(err error) {
		if err == nil || firstErr != nil {
			return
		}
		firstErr = err
	}

	for i, j := range jobs {
		name := j.Name
		if name == "" {
			name = fmt.Sprintf("#%d", i+1)
		}
		errs := runJob(ctx, cfg, j, name, sk, token, timeout)
		failed := false
		for _, err := range errs { // in run order, so the reported code is deterministic
			if err != nil {
				failed = true
				note(err)
			}
		}
		if failed && !j.ContinueOnError {
			break
		}
	}
	return firstErr
}

// Execute the `times` runs of a job, with at most `parallel` at once. Return
// an error for each run, in run order.
func runJob(ctx context.Context, cfg *config.Config, j config.Job, name string, sk *sinks, token string, timeout uint16) []error {
	argv, _ := j.Argv() // validated at load time
	addrs := cfg.WorkersFor(j)

	errs := make([]error, j.Times)
	var (
		wg      sync.WaitGroup
		sem     = make(chan struct{}, j.Parallel)
		mu      sync.Mutex
		stopped bool
	)

	for n := 1; n <= j.Times; n++ {
		sem <- struct{}{}
		mu.Lock()
		if stopped {
			mu.Unlock()
			<-sem
			continue // skipped after an earlier failure; the failure itself is reported
		}
		mu.Unlock()

		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			defer func() { <-sem }()

			start := time.Now()
			var worker string
			err := func() error {
				c, err := connect(ctx, addrs, token, timeout)
				if err != nil {
					return err
				}
				defer c.Close()

				worker = c.Addr()
				out, errOut, err := sk.writers(j, n, worker)
				if err != nil {
					return fmt.Errorf("failed to open output: %w", err)
				}
				return execOn(ctx, c, argv, out, errOut)
			}()

			errs[n-1] = err
			if err != nil && !j.ContinueOnError {
				mu.Lock()
				stopped = true
				mu.Unlock()
			}
			report(name, n, j.Times, worker, time.Since(start), err)
		}(n)
	}
	wg.Wait()
	return errs
}

func report(job string, n, total int, worker string, d time.Duration, err error) {
	status := "ok"
	var ee *ExitError
	switch {
	case errors.As(err, &ee):
		status = fmt.Sprintf("exit %d", ee.Code)
	case err != nil:
		status = "error: " + err.Error()
	}
	if worker == "" {
		worker = "-"
	}
	line := fmt.Sprintf("[%s run %d/%d @%s] %s (%s)\n", job, n, total, worker, status, d.Round(time.Millisecond))
	stderrSink.Write([]byte(line))
}
