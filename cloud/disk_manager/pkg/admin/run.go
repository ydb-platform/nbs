package admin

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"

	client_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/client/config"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/util"
)

////////////////////////////////////////////////////////////////////////////////

const skipClientConfigParsingAnnotation = "skip-client-config-parsing"
const skipServerConfigParsingAnnotation = "skip-server-config-parsing"
const exportCommandAnnotation = "export-command"

func isAsyncExportCommand(cmd *cobra.Command) bool {
	if !hasCommandAnnotation(cmd, exportCommandAnnotation) {
		return false
	}
	async, _ := cmd.Flags().GetBool("async")
	return async
}

func needsClientConfig(cmd *cobra.Command) bool {
	return !hasCommandAnnotation(cmd, skipClientConfigParsingAnnotation) ||
		isAsyncExportCommand(cmd)
}

func needsServerConfig(cmd *cobra.Command) bool {
	return !hasCommandAnnotation(cmd, skipServerConfigParsingAnnotation) &&
		!isAsyncExportCommand(cmd)
}

func isHelperCommand(cmd *cobra.Command) bool {
	// cmd.Name() would be the name of the most specific subcommand
	// for "disk-manager-admin completion bash" it would be "bash".
	// So, we need to go up the tree to find the root command's child
	// e.g. "completion".
	root := cmd.Root()
	for ; cmd.Parent() != root && cmd != root; cmd = cmd.Parent() {
	}

	helperCommands := map[string]struct{}{
		"__complete": {},
		"completion": {},
	}

	_, ok := helperCommands[cmd.Name()]
	return ok
}

func hasCommandAnnotation(cmd *cobra.Command, annotation string) bool {
	for cmd != nil {
		if cmd.Annotations != nil {
			if _, ok := cmd.Annotations[annotation]; ok {
				return true
			}
		}
		cmd = cmd.Parent()
	}

	return false
}

////////////////////////////////////////////////////////////////////////////////

func Run(
	use string,
	defaultClientConfigFilePath string,
	defaultServerConfigFilePath string,
) {

	var clientConfigFilePath, serverConfigFilePath string
	clientConfig := &client_config.ClientConfig{}
	serverConfig := &server_config.ServerConfig{}
	idExtracted := false

	rootCmd := &cobra.Command{
		Use:   use,
		Short: "Admin console for Disk Manager service",
		PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
			if isHelperCommand(cmd) {
				return nil
			}

			if needsClientConfig(cmd) {
				err := util.ParseProto(clientConfigFilePath, clientConfig)
				if err != nil {
					return err
				}
			}

			if idExtracted {
				return nil
			}
			idExtracted = true

			flag := cmd.Flags().Lookup("id")
			if flag == nil {
				return nil
			}

			if flag.Changed {
				if len(args) == 0 {
					return nil
				}
				return fmt.Errorf("'--id' can't be passed as both positional and keyword arguments")
			}

			if len(args) < 1 {
				return fmt.Errorf("'--id' must be passed as a positional argument")
			}
			return cmd.Flags().Set("id", args[0])
		},
		CompletionOptions: cobra.CompletionOptions{
			DisableDescriptions: true,
			HiddenDefaultCmd:    true,
		},
	}

	rootCmd.PersistentFlags().StringVar(
		&clientConfigFilePath,
		"config",
		defaultClientConfigFilePath,
		"Path to the client config file",
	)

	rootCmd.PersistentFlags().StringVar(
		&serverConfigFilePath,
		"server-config",
		defaultServerConfigFilePath,
		"Path to the server config file",
	)

	rootCmd.AddCommand(
		newOperationsCmd(clientConfig),
		newFilesystemSnapshotsCmd(clientConfig),
	)

	commandsWhichRequireServerConfig := []*cobra.Command{
		newPrivateCmd(clientConfig, serverConfig),
		newDisksCmd(clientConfig, serverConfig),
		newTasksCmd(clientConfig, serverConfig),
		newImagesCmd(clientConfig, serverConfig),
		newSnapshotsCmd(clientConfig, serverConfig),
		newFilesystemCmd(clientConfig, serverConfig),
		newPlacementGroupCmd(clientConfig, serverConfig),
		newPoolsCmd(clientConfig, serverConfig),
		newScrubCmd(clientConfig, serverConfig),
	}

	parseClientAndServerConfig := func(cmd *cobra.Command, args []string) error {
		err := rootCmd.PersistentPreRunE(cmd, args)
		if err != nil {
			return err
		}

		if !needsServerConfig(cmd) {
			return nil
		}

		return util.ParseProto(serverConfigFilePath, serverConfig)
	}

	for _, cmd := range commandsWhichRequireServerConfig {
		cmd.PersistentPreRunE = parseClientAndServerConfig
		rootCmd.AddCommand(cmd)
	}

	if err := rootCmd.Execute(); err != nil {
		os.Exit(1)
	}
}
