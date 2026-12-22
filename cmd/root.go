package cmd

import (
	"errors"
	"fmt"
	"os"

	"github.com/boozec/rabbit/internal/logging"
	"github.com/spf13/cobra"
)

// rootCmd represents the base command when called without any subcommands
var rootCmd = &cobra.Command{
	Use:           "rabbit",
	Short:         "Run processes in a distributed cluster",
	Long:          "Run processes in a distributed cluster",
	SilenceErrors: true,
}

// This is called by main.main(). It only needs to happen once to the rootCmd.
func Execute() {
	err := rootCmd.Execute()
	if err != nil {
		var ee *ExitError
		if errors.As(err, &ee) {
			os.Exit(ee.Code)
		}
		fmt.Fprintln(os.Stderr, "Error:", err)
		os.Exit(1)
	}
}

func init() {
	logging.InitLogger("rabbit.log", false)
	rootCmd.CompletionOptions.DisableDefaultCmd = true
	rootCmd.SetHelpCommand(&cobra.Command{Hidden: true})
	rootCmd.AddCommand(runCmd, workerCmd)
}
