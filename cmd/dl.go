package cmd

import (
	"context"
	"fmt"

	"github.com/gotd/td/telegram"
	"github.com/spf13/cobra"

	"github.com/iyear/tdl/app/dl"
	"github.com/iyear/tdl/core/storage"
	"github.com/iyear/tdl/pkg/consts"
)

func NewDownload(rt *Runtime) *cobra.Command {
	var opts dl.Options

	cmd := &cobra.Command{
		Use:     "download",
		Aliases: []string{"dl"},
		Short:   "Download files from Telegram chats",
		GroupID: groupTools.ID,
		RunE: func(cmd *cobra.Command, args []string) error {
			if len(opts.URLs) == 0 && len(opts.Files) == 0 {
				return fmt.Errorf("no urls or files provided")
			}

			opts.PoolSize = rt.cfg.PoolSize
			opts.FilePoolSize = rt.cfg.FilePoolSize
			opts.Threads = rt.cfg.Threads
			opts.Limit = rt.cfg.Limit
			opts.Delay = rt.cfg.Delay
			opts.ReconnectTimeout = rt.cfg.ReconnectTimeout
			opts.DisableProgressPS = rt.cfg.DisableProgressPS

			return rt.RunClient(cmd.Context(), "dl", func(ctx context.Context, c *telegram.Client, kvd storage.Storage) error {
				return dl.Run(ctx, c, kvd, opts)
			})
		},
	}

	const (
		file      = "file"
		dir       = "dir"
		include   = "include"
		exclude   = "exclude"
		_continue = "continue"
		restart   = "restart"
	)

	cmd.Flags().StringSliceVarP(&opts.URLs, "url", "u", []string{}, "telegram message links")
	cmd.Flags().StringSliceVarP(&opts.Files, file, "f", []string{}, "official client exported files")

	cmd.Flags().StringVar(&opts.Template, consts.FlagDlTemplate, `{{ .DialogID }}_{{ .MessageID }}_{{ filenamify .FileName }}`, "download file name template")

	cmd.Flags().StringSliceVarP(&opts.Include, include, "i", []string{}, "include files by extension (case-insensitive, based on file name). Example: -i mp4,mp3")
	cmd.Flags().StringSliceVarP(&opts.Exclude, exclude, "e", []string{}, "exclude files by extension (case-insensitive, based on file name). Example: -e png,jpg")

	cmd.Flags().StringVarP(&opts.Dir, dir, "d", "downloads", "specify the download directory. If the directory does not exist, it will be created automatically")
	cmd.Flags().BoolVar(&opts.RewriteExt, "rewrite-ext", false, "rewrite file extension according to file header MIME")
	cmd.Flags().BoolVar(&opts.SkipSame, "skip-same", false, "skip files with the same name(without extension) and size")

	cmd.Flags().BoolVar(&opts.Desc, "desc", false, "download files from the newest to the oldest ones (may affect resume download)")
	cmd.Flags().BoolVar(&opts.Takeout, "takeout", false, "takeout sessions let you export data from your account with lower flood wait limits.")
	cmd.Flags().BoolVar(&opts.Group, "group", false, "auto detect grouped message and download all of them")

	cmd.Flags().Var(&opts.VideoQuality, "video-quality", "preferred video resolution for dl (e.g. 720p)")
	cmd.Flags().StringVar(&opts.Format, consts.FlagFormat, dl.FormatText, "output format: [text, json]")
	cmd.Flags().BoolVar(&opts.Preallocate, consts.FlagPreallocate, false, "preallocate temp file to full target size on creation")

	// resume flags, if both false then ask user (auto-continue in json format)
	cmd.Flags().BoolVar(&opts.Continue, _continue, false, "continue the last download directly")
	cmd.Flags().BoolVar(&opts.Restart, restart, false, "restart the last download directly")

	// completion and validation
	_ = cmd.RegisterFlagCompletionFunc(file, completeExtFiles("json"))
	_ = cmd.MarkFlagDirname(dir)
	cmd.MarkFlagsMutuallyExclusive(include, exclude)
	cmd.MarkFlagsMutuallyExclusive(_continue, restart)

	return cmd
}
