package cmd

import (
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"time"

	"github.com/boozec/rabbit/internal/config"
	"github.com/boozec/rabbit/internal/protocol"
	"github.com/spf13/cobra"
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
		argv, err := protocol.SplitCommand(command)
		if err != nil {
			return err
		}
		if len(argv) == 0 {
			return errors.New("empty command")
		}
		_, err = runProcess(workers, argv, token, timeout, os.Stdout, os.Stderr)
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
	return runJobs(cfg, onlyJob, tok, to)
}

// Dial the workers in random order and return the first that answers
func connect(addrs []string, timeout uint16) (net.Conn, string, error) {
	var errs []error
	for _, i := range rand.Perm(len(addrs)) {
		d := net.Dialer{}
		if timeout > 0 {
			d.Timeout = time.Duration(timeout) * time.Second
		}
		conn, err := d.Dial("tcp", addrs[i])
		if err == nil {
			return conn, addrs[i], nil
		}
		errs = append(errs, fmt.Errorf("worker '%s': %w", addrs[i], err))
	}
	return nil, "", errors.Join(errs...)
}

// Run a command on one of the workers and return the one used
func runProcess(addrs, argv []string, token string, timeout uint16, out, errOut io.Writer) (string, error) {
	conn, addr, err := connect(addrs, timeout)
	if err != nil {
		return "", err
	}
	defer conn.Close()
	return addr, execOn(conn, argv, token, timeout, out, errOut)
}

func execOn(conn net.Conn, argv []string, token string, timeout uint16, out, errOut io.Writer) error {
	if timeout > 0 {
		conn.SetWriteDeadline(time.Now().Add(time.Duration(timeout) * time.Second))
	}
	if err := protocol.WriteRequest(conn, protocol.Request{Args: argv, Token: token}); err != nil {
		return fmt.Errorf("failed to send command to '%s': %w", conn.RemoteAddr(), err)
	}
	return streamOutput(conn, timeout, out, errOut)
}

// Copy the worker frames to `out` and `errOut` until the last one. The timeout
// is the silence between two frames, not the duration of the whole run.
func streamOutput(conn net.Conn, timeout uint16, out, errOut io.Writer) error {
	for {
		if timeout > 0 {
			if err := conn.SetReadDeadline(time.Now().Add(time.Duration(timeout) * time.Second)); err != nil {
				return err
			}
		}

		typ, payload, err := protocol.ReadFrame(conn)
		if err != nil {
			var ne net.Error
			switch {
			case errors.As(err, &ne) && ne.Timeout():
				return fmt.Errorf("no data from worker for %ds (use --timeout to wait longer)", timeout)
			case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
				return errors.New("worker closed the connection before the command finished")
			}
			return fmt.Errorf("failed to read message: %w", err)
		}

		switch typ {
		case protocol.FrameStdout:
			_, err = out.Write(payload)
		case protocol.FrameStderr:
			_, err = errOut.Write(payload)
		case protocol.FrameExit:
			code, cerr := protocol.ExitCode(payload)
			if cerr != nil {
				return cerr
			}
			if code != 0 {
				return &ExitError{Code: int(code)}
			}
			return nil
		case protocol.FrameError:
			return fmt.Errorf("worker error: %s", payload)
		default:
			return fmt.Errorf("unknown frame type %d from worker", typ)
		}
		if err != nil {
			return err
		}
	}
}

func init() {
	runCmd.Flags().StringSliceVarP(&workers, "workers", "w", []string{}, "comma-separated list of worker URLs")
	runCmd.Flags().StringVarP(&command, "command", "c", "", "command to execute (quotes are supported)")
	runCmd.Flags().Uint16Var(&timeout, "timeout", 10, "seconds of silence from the worker before giving up (0 = wait forever)")
	runCmd.Flags().StringVar(&token, "token", os.Getenv("RABBIT_TOKEN"), "shared secret expected by the workers (default $RABBIT_TOKEN)")
	runCmd.Flags().StringVarP(&configFile, "file", "f", "", "TOML file describing the jobs to run")
	runCmd.Flags().StringVar(&onlyJob, "job", "", "with --file, run only the job with this name")
}
