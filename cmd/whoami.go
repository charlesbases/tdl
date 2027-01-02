package cmd

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/iyear/tdl/app/login"
)

func NewWhoami(rt *Runtime) *cobra.Command {
	var asJSON bool

	cmd := &cobra.Command{
		Use:     "whoami",
		Short:   "Show current logged-in Telegram account",
		GroupID: groupAccount.ID,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()
			if rt.cfg.Debug {
				var err error
				ctx, err = rt.WithLogger(ctx, "whoami")
				if err != nil {
					return err
				}
			}

			stg, err := rt.OpenStorage(false)
			if err != nil {
				return err
			}

			res, err := login.Whoami(ctx, stg, login.WhoamiOptions{
				Namespace: rt.cfg.Namespace,
				Proxy:     rt.cfg.Proxy,
				NTP:       rt.cfg.NTP,
			})
			if err != nil {
				return err
			}
			if asJSON {
				return json.NewEncoder(os.Stdout).Encode(res)
			}
			fmt.Println(formatWhoamiLine(res))
			return nil
		},
	}

	cmd.Flags().BoolVar(&asJSON, "json", false, "output login status as JSON")
	return cmd
}

func formatWhoamiLine(res login.WhoamiResult) string {
	if !res.LoggedIn {
		if res.Error != "" {
			return fmt.Sprintf("Not logged in (check failed: %s)", res.Error)
		}
		return "Not logged in"
	}

	identity := fmt.Sprintf("ID: %d", res.ID)
	if res.Username != "" {
		identity = fmt.Sprintf("@%s (%d)", res.Username, res.ID)
	} else if res.Name != "" {
		identity = fmt.Sprintf("%s (%d)", res.Name, res.ID)
	}

	var suffix []string
	switch strings.ToLower(res.LoginType) {
	case "qr":
		suffix = append(suffix, "QR")
	case "desktop":
		suffix = append(suffix, "Desktop")
	case "code":
		suffix = append(suffix, "Code")
	default:
		if res.LoginType != "" {
			suffix = append(suffix, res.LoginType)
		}
	}
	if !res.Verified {
		suffix = append(suffix, "offline")
	}
	if len(suffix) == 0 {
		return "Logged in: " + identity
	}
	return fmt.Sprintf("Logged in: %s [%s]", identity, strings.Join(suffix, ", "))
}
