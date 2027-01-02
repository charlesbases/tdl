package cmd

import (
	"path/filepath"

	"github.com/spf13/cobra"

	"github.com/iyear/tdl/pkg/consts"
)

// command groups
var (
	groupAccount = &cobra.Group{
		ID:    "account",
		Title: "Account related",
	}
	groupTools = &cobra.Group{
		ID:    "tools",
		Title: "Tools",
	}
)

func New() *cobra.Command {
	cobra.EnableTraverseRunHooks = true
	rt := newRuntime()

	cmd := &cobra.Command{
		Use:           "tdl",
		Short:         "Telegram Downloader, but more than a downloader",
		SilenceErrors: true,
		SilenceUsage:  true,
		PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
			return applyEnvDefaults(cmd)
		},
		PersistentPostRunE: func(cmd *cobra.Command, args []string) error {
			return rt.Close()
		},
	}

	cmd.AddGroup(groupAccount, groupTools)

	cmd.AddCommand(
		NewVersion(),
		NewLogin(rt),
		NewWhoami(rt),
		NewDownload(rt),
		NewScan(rt),
		NewForward(rt),
		NewChat(rt),
		NewUpload(rt),
		NewBackup(rt),
		NewRecover(rt),
		NewMigrate(rt),
		NewGen(),
		NewUpdate(rt),
	)

	rt.bindFlags(cmd)

	_ = cmd.RegisterFlagCompletionFunc(consts.FlagNamespace, func(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		stg, err := rt.OpenStorage(false)
		if err != nil {
			return nil, cobra.ShellCompDirectiveNoFileComp
		}
		ns, err := stg.Namespaces()
		if err != nil {
			return nil, cobra.ShellCompDirectiveNoFileComp
		}
		return ns, cobra.ShellCompDirectiveNoFileComp
	})

	return cmd
}

type completeFunc func(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective)

func completeExtFiles(ext ...string) completeFunc {
	return func(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		files := make([]string, 0)
		for _, e := range ext {
			f, err := filepath.Glob(toComplete + "*." + e)
			if err != nil {
				return nil, cobra.ShellCompDirectiveDefault
			}
			files = append(files, f...)
		}

		return files, cobra.ShellCompDirectiveFilterDirs
	}
}
