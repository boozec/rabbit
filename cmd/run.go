package cmd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"time"

	"github.com/boozec/rabbit/internal/cmdline"
	"github.com/boozec/rabbit/internal/config"
	"github.com/boozec/rabbit/pkg/client"
	"github.com/spf13/cobra"
	"google.golang.org/grpc/status"
)

var (
	workers    []string
	command    string
	timeout    uint16
	token      string
	configFile string
	onlyJob    string
)

// Exit code of a remote command that failed
type ExitError struct{ Code int }

func (e *ExitError) Error() string { return fmt.Sprintf("remote command exited with code %d", e.Code) }

var runCmd = &cobra.Command{
	Use:   "run",
	Short: "Run a new process",
	Example: `  rabbit run -w 10.0.0.1:9001 -c 'ls -l /tmp'
  rabbit run -f rabbit.toml [--job backup]`,
	SilenceUsage:  true,
	SilenceErrors: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		if configFile != "" {
			if command != "" {
				return errors.New("--command can't be used together with --file")
			}
			return runFile(cmd)
		}
		if onlyJob != "" {
			return errors.New("--job requires --file")
		}
		if len(workers) == 0 {
			return errors.New("you must define which workers to use first")
		}
		argv, err := cmdline.Split(command)
		if err != nil {
			return err
		}
		if len(argv) == 0 {
			return errors.New("empty command")
		}
		_, err = runProcess(cmd.Context(), workers, argv, token, timeout, os.Stdout, os.Stderr)
		return err
	},
}

// Load the TOML file and run its jobs. Flags passed explicitly win over the
// file for `--timeout`, `--token` and `--workers`.
func runFile(cmd *cobra.Command) error {
	cfg, err := config.Load(configFile)
	if err != nil {
		return err
	}
	for _, w := range cfg.Warnings {
		fmt.Fprintln(os.Stderr, "warning:", w)
	}
	if cmd.Flags().Changed("workers") {
		cfg.Workers = workers
	}
	tok, to := token, timeout
	if cfg.Token != "" && !cmd.Flags().Changed("token") {
		tok = cfg.Token
	}
	if cfg.Timeout != nil && !cmd.Flags().Changed("timeout") {
		to = *cfg.Timeout
	}
	return runJobs(cmd.Context(), cfg, onlyJob, tok, to)
}

// Dial the workers in random order and return a client connected to the first
// that answers
func connect(ctx context.Context, addrs []string, token string, timeout uint16) (*client.Client, error) {
	var errs []error
	for _, i := range rand.Perm(len(addrs)) {
		c, err := client.New(addrs[i], client.WithToken(token), client.WithIdleTimeout(time.Duration(timeout)*time.Second))
		if err != nil {
			errs = append(errs, err)
			continue
		}

		if err := c.Connect(ctx); err != nil {
			c.Close()
			errs = append(errs, err)
			continue
		}
		return c, nil
	}
	return nil, errors.Join(errs...)
}

// Run a command on one of the workers and return the one used
func runProcess(ctx context.Context, addrs, argv []string, token string, timeout uint16, out, errOut io.Writer) (string, error) {
	c, err := connect(ctx, addrs, token, timeout)
	if err != nil {
		return "", err
	}
	defer c.Close()

	return c.Addr(), execOn(ctx, c, argv, out, errOut)
}

// Run a command on a connected worker. A non-zero exit code of the command is
// returned as an `ExitError`.
func execOn(ctx context.Context, c *client.Client, argv []string, out, errOut io.Writer) error {
	code, err := c.Exec(ctx, argv, out, errOut)
	if err != nil && ctx.Err() != nil {
		return errors.New("interrupted")
	}
	if errors.Is(err, client.ErrIdleTimeout) {
		return fmt.Errorf("%w (use --timeout to wait longer)", err)
	}
	if st, ok := status.FromError(err); ok && err != nil {
		return fmt.Errorf("worker error: %s", st.Message())
	}
	if err != nil {
		return err
	}

	if code != 0 {
		return &ExitError{Code: code}
	}
	return nil
}

func init() {
	runCmd.Flags().StringSliceVarP(&workers, "workers", "w", []string{}, "comma-separated list of worker URLs")
	runCmd.Flags().StringVarP(&command, "command", "c", "", "command to execute (quotes are supported)")
	runCmd.Flags().Uint16Var(&timeout, "timeout", 10, "seconds of silence from the worker before giving up (0 = wait forever)")
	runCmd.Flags().StringVar(&token, "token", os.Getenv("RABBIT_TOKEN"), "shared secret expected by the workers (default $RABBIT_TOKEN)")
	runCmd.Flags().StringVarP(&configFile, "file", "f", "", "TOML file describing the jobs to run")
	runCmd.Flags().StringVar(&onlyJob, "job", "", "with --file, run only the job with this name")
}
