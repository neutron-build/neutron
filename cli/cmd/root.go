package cmd

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/neutron-build/neutron/cli/internal/ui"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
)

var (
	version = "dev"
	commit  = "none"
	date    = "unknown"
)

var cfgFile string

var rootCmd = &cobra.Command{
	Use:   "neutron",
	Short: "The universal CLI for the Neutron ecosystem",
	Long: `Neutron CLI — one tool for every language in the Neutron ecosystem.

Manage your Nucleus database, scaffold projects in any supported language,
run migrations, launch Studio, and more.`,
	SilenceUsage:  true,
	SilenceErrors: true,
}

func Execute() error {
	// Flag-parse failures (an unknown flag, a missing flag value) never
	// reach a command's RunE, and SilenceErrors swallows cobra's own
	// report — surface them here so a wrong flag is not a silent exit 1
	// (reportRunE keeps printing every error that does reach a RunE;
	// FlagErrorFunc fires only on flag parsing, so nothing double-prints).
	rootCmd.SetFlagErrorFunc(func(c *cobra.Command, err error) error {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		return reportedError{err}
	})
	err := rootCmd.Execute()
	// Every other failure is printed here exactly once: a command whose RunE
	// returns an error without reporting it (studio's listen failure, say)
	// used to exit 1 with no message at all. It goes to stderr: stdout may
	// carry a command's machine-readable output (--json).
	var reported reportedError
	if err != nil && !errors.As(err, &reported) {
		fmt.Fprintf(os.Stderr, "%s %v\n", ui.CrossMark, err)
	}
	return err
}

// reportedError marks an error that was already printed (reportRunE, flag
// parsing), so Execute does not print it a second time.
type reportedError struct{ error }

func (e reportedError) Unwrap() error { return e.error }

// failSpinner stops the spinner with the failure message and returns err
// marked as reported: the spinner line is the report.
func failSpinner(s *ui.Spinner, message string, err error) error {
	s.StopWithMessage(ui.CrossMark, message)
	return reportedError{err}
}

func init() {
	rootCmd.Version = version
	cobra.OnInitialize(initConfig)

	rootCmd.PersistentFlags().StringVar(&cfgFile, "config", "", "config file (default: neutron.toml)")
	rootCmd.PersistentFlags().String("url", "", "database URL (overrides config and DATABASE_URL)")
	rootCmd.PersistentFlags().Bool("verbose", false, "enable debug logging")
	rootCmd.PersistentFlags().Bool("no-color", false, "disable colored output")

	_ = viper.BindPFlag("database.url", rootCmd.PersistentFlags().Lookup("url"))
	_ = viper.BindPFlag("verbose", rootCmd.PersistentFlags().Lookup("verbose"))
	_ = viper.BindPFlag("no_color", rootCmd.PersistentFlags().Lookup("no-color"))
}

func initConfig() {
	if cfgFile != "" {
		viper.SetConfigFile(cfgFile)
	} else {
		// Walk up from cwd looking for neutron.toml
		dir, err := os.Getwd()
		if err == nil {
			for {
				candidate := filepath.Join(dir, "neutron.toml")
				if _, err := os.Stat(candidate); err == nil {
					viper.SetConfigFile(candidate)
					break
				}
				parent := filepath.Dir(dir)
				if parent == dir {
					break
				}
				dir = parent
			}
		}
	}

	// User-level config as fallback
	home, err := os.UserHomeDir()
	if err == nil {
		userCfg := filepath.Join(home, ".neutron", "config.toml")
		if _, err := os.Stat(userCfg); err == nil && cfgFile == "" {
			if viper.ConfigFileUsed() == "" {
				viper.SetConfigFile(userCfg)
			}
		}
	}

	viper.SetConfigType("toml")

	// Environment variable bindings
	viper.SetEnvPrefix("")
	_ = viper.BindEnv("database.url", "DATABASE_URL", "NUCLEUS_URL")
	_ = viper.BindEnv("project.lang", "NEUTRON_LANG")
	_ = viper.BindEnv("no_color", "NO_COLOR")

	// Defaults
	viper.SetDefault("database.url", "postgres://localhost:5432/neutron")
	viper.SetDefault("studio.port", 4983)
	viper.SetDefault("nucleus.version", "latest")
	viper.SetDefault("nucleus.port", 5432)
	viper.SetDefault("nucleus.data_dir", "nucleus_data")
	viper.SetDefault("migrations.dir", "migrations")
	viper.SetDefault("migrations.snapshots", false)
	viper.SetDefault("migrations.schema", "neutron.schema.json")
	viper.SetDefault("migrations.module", "export-schema.mjs")

	if err := viper.ReadInConfig(); err != nil {
		// Config file not found is fine
		if _, ok := err.(viper.ConfigFileNotFoundError); !ok {
			if viper.ConfigFileUsed() != "" {
				fmt.Fprintf(os.Stderr, "Warning: error reading config %s: %v\n", viper.ConfigFileUsed(), err)
			}
		}
	}
}
