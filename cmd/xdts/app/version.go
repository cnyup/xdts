package app

import "github.com/spf13/cobra"

// version is the default CLI and service version. Release builds override it with make
// VERSION=1.2.3.
var version = "0.1.0"

func (a *Application) newVersionCommand() *cobra.Command {
	return &cobra.Command{
		Use: "version", Short: "Print the application version", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cmd.Println(version)
			return nil
		},
	}
}
