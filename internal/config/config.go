// Package config loads and validates the TOML job file used by `rabbit run -f`.
package config

import (
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/BurntSushi/toml"
	"github.com/boozec/rabbit/internal/protocol"
)

// `Config` is the content of a TOML job file
type Config struct {
	Workers []string `toml:"workers"`
	Token   string   `toml:"token"`
	Timeout *uint16  `toml:"timeout"`
	Jobs    []Job    `toml:"job"`

	// Warnings holds non-fatal problems found while loading.
	Warnings []string `toml:"-"`
}

// `Job` is a command to run `Times` times on the workers
type Job struct {
	Name            string   `toml:"name"`
	Command         string   `toml:"command"`
	Args            []string `toml:"args"`
	Times           int      `toml:"times"`
	Parallel        int      `toml:"parallel"`
	Workers         []string `toml:"workers"`
	Stdout          string   `toml:"stdout"`
	Stderr          string   `toml:"stderr"`
	Append          bool     `toml:"append"`
	ContinueOnError bool     `toml:"continue_on_error"`
}

// Get the command and its arguments. When `args` is not set, `command` is
// split like a shell command line.
func (j Job) Argv() ([]string, error) {
	if j.Args != nil {
		return append([]string{j.Command}, j.Args...), nil
	}
	return protocol.SplitCommand(j.Command)
}

// Load a TOML job file, refusing unknown keys and invalid jobs
func Load(path string) (*Config, error) {
	var c Config
	md, err := toml.DecodeFile(path, &c)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if un := md.Undecoded(); len(un) > 0 {
		keys := make([]string, len(un))
		for i, k := range un {
			keys[i] = k.String()
		}
		return nil, fmt.Errorf("%s: unknown keys: %s", path, strings.Join(keys, ", "))
	}

	if strings.HasPrefix(c.Token, "env:") {
		name := strings.TrimPrefix(c.Token, "env:")
		c.Token = os.Getenv(name)
		if c.Token == "" {
			return nil, fmt.Errorf("%s: token: environment variable %q is empty", path, name)
		}
	} else if c.Token != "" {
		if st, err := os.Stat(path); err == nil && st.Mode().Perm()&0o044 != 0 {
			c.Warnings = append(c.Warnings, fmt.Sprintf("%s holds a literal token and is readable by others; use token = \"env:VAR\" or chmod 600", path))
		}
	}

	if err := c.validate(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return &c, nil
}

func (c *Config) validate() error {
	if len(c.Jobs) == 0 {
		return errors.New("no [[job]] defined")
	}
	seen := map[string]bool{}
	for i := range c.Jobs {
		j := &c.Jobs[i]
		label := j.Name
		if label == "" {
			label = fmt.Sprintf("#%d", i+1)
		}
		if j.Name != "" {
			if seen[j.Name] {
				return fmt.Errorf("job %s: duplicate name", label)
			}
			seen[j.Name] = true
		}
		if strings.TrimSpace(j.Command) == "" {
			return fmt.Errorf("job %s: command is required", label)
		}
		if _, err := j.Argv(); err != nil {
			return fmt.Errorf("job %s: %w", label, err)
		}
		if j.Times < 0 || j.Parallel < 0 {
			return fmt.Errorf("job %s: times and parallel must not be negative", label)
		}
		if j.Times == 0 {
			j.Times = 1
		}
		if j.Parallel == 0 {
			j.Parallel = 1
		}
		if len(j.Workers) == 0 && len(c.Workers) == 0 {
			return fmt.Errorf("job %s: no workers (set top-level or per-job workers)", label)
		}
	}
	return nil
}

// Get the workers of a job, falling back to the global ones
func (c *Config) WorkersFor(j Job) []string {
	if len(j.Workers) > 0 {
		return j.Workers
	}
	return c.Workers
}
