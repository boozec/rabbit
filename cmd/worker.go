package cmd

import (
	"fmt"
	"net"
	"os"
	"time"

	"github.com/boozec/rabbit/internal/server"
	"github.com/spf13/cobra"
)

var url string
var maxRuntime time.Duration
var workerToken string

var workerCmd = &cobra.Command{
	Use:   "worker",
	Short: "Manager Rabbit workers",
	RunE: func(cmd *cobra.Command, args []string) error {
		if workerToken == "" {
			if host, _, err := net.SplitHostPort(url); err != nil || !isLoopback(host) {
				fmt.Fprintln(os.Stderr, "warning: listening on a non-loopback address without --token: anyone who can reach this port can run commands")
			}
		}
		s := server.NewServer(url)
		s.Token = workerToken
		s.MaxRuntime = maxRuntime

		// Ctrl-C stops the worker, killing the commands still running
		go func() {
			<-cmd.Context().Done()
			s.Stop()
		}()

		return s.Start()
	},
}

func isLoopback(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func init() {
	workerCmd.Flags().StringVarP(&url, "url", "u", "127.0.0.1:9001", "worker URL")
	workerCmd.Flags().DurationVar(&maxRuntime, "max-runtime", 5*time.Minute, "kill commands running longer than this (0 = no limit)")
	workerCmd.Flags().StringVar(&workerToken, "token", os.Getenv("RABBIT_TOKEN"), "shared secret runners must send (default $RABBIT_TOKEN)")
}
