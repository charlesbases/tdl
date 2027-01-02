package cmd

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/gotd/td/telegram"
	"github.com/spf13/cobra"

	"github.com/iyear/tdl/app/chat"
	"github.com/iyear/tdl/app/scan"
	"github.com/iyear/tdl/core/storage"
)

func NewScan(rt *Runtime) *cobra.Command {
	cmd := &cobra.Command{
		Use:     "scan",
		Short:   "Stream raw Telegram dialogs or messages as NDJSON",
		GroupID: groupTools.ID,
	}

	cmd.AddCommand(NewScanDialogs(rt), NewScanMessages(rt))
	return cmd
}

func NewScanDialogs(rt *Runtime) *cobra.Command {
	return &cobra.Command{
		Use:   "dialogs",
		Short: "Stream dialogs as NDJSON lines",
		RunE: func(cmd *cobra.Command, args []string) error {
			return rt.RunClient(cmd.Context(), "scan.dialogs", func(ctx context.Context, c *telegram.Client, kvd storage.Storage) error {
				return scan.Dialogs(ctx, c, kvd, os.Stdout)
			}, limiter)
		},
	}
}

func NewScanMessages(rt *Runtime) *cobra.Command {
	var opts scan.MessagesOptions

	cmd := &cobra.Command{
		Use:   "messages",
		Short: "Stream chat messages and media metadata as NDJSON lines",
		RunE: func(cmd *cobra.Command, args []string) error {
			input, err := normalizeRangeInput(opts.Type, opts.Input)
			if err != nil {
				return err
			}
			opts.Input = input
			opts.Output = os.Stdout

			return rt.RunClient(cmd.Context(), "scan.messages", func(ctx context.Context, c *telegram.Client, kvd storage.Storage) error {
				return scan.Messages(ctx, c, kvd, opts)
			}, limiter)
		},
	}

	cmd.Flags().VarP(&opts.Type, "type", "T", fmt.Sprintf("scan type: [%s]", strings.Join(chat.ExportTypeNames(), ", ")))
	cmd.Flags().StringVarP(&opts.Chat, "chat", "c", "", "chat id or domain. If not specified, 'Saved Messages' will be used")
	cmd.Flags().IntVar(&opts.Thread, "topic", 0, "specify topic id")
	cmd.Flags().IntVar(&opts.Thread, "reply", 0, "specify channel post id")
	cmd.Flags().IntSliceVarP(&opts.Input, "input", "i", []int{}, "input range, depends on scan type")
	cmd.Flags().BoolVar(&opts.All, "all", false, "include non-media messages")
	cmd.Flags().BoolVar(&opts.Raw, "raw", false, "include raw Telegram MTProto message struct")

	return cmd
}
