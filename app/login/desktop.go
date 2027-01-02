package login

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	"github.com/AlecAivazis/survey/v2"
	"github.com/fatih/color"
	"github.com/go-faster/errors"
	"github.com/gotd/td/session"
	tdtdesktop "github.com/gotd/td/session/tdesktop"

	"github.com/iyear/tdl/core/storage"
	"github.com/iyear/tdl/core/util/fsutil"
	"github.com/iyear/tdl/pkg/key"
	"github.com/iyear/tdl/pkg/kv"
	"github.com/iyear/tdl/pkg/tclient"
	"github.com/iyear/tdl/pkg/tdesktop"
	"github.com/iyear/tdl/pkg/tpath"
)

const tdata = "tdata"

func Desktop(ctx context.Context, stg kv.Storage, opts Options) error {
	kvd, err := stg.Open(opts.Namespace)
	if err != nil {
		return errors.Wrap(err, "open kv")
	}

	desktop, err := findDesktop(opts.Desktop, opts.HomeDir)
	if err != nil {
		return err
	}

	color.Blue("Importing session from desktop client: %s", desktop)

	accounts, err := tdtdesktop.Read(appendTData(desktop), []byte(opts.Passcode))
	if err != nil {
		return err
	}

	infos := make([]string, 0, len(accounts))
	infoMap := make(map[string]tdtdesktop.Account)
	for _, acc := range accounts {
		id := strconv.FormatUint(acc.Authorization.UserID, 10)
		infos = append(infos, id)
		infoMap[id] = acc
	}

	fmt.Println()
	sel, acc := &survey.Select{
		Message: "Choose a user id:",
		Options: infos,
		Help:    "You can get user id from @userinfobot",
	}, ""
	if err = survey.AskOne(sel, &acc); err != nil {
		return err
	}

	data, err := session.TDesktopSession(infoMap[acc])
	if err != nil {
		return err
	}

	_ = kvd.Delete(ctx, key.Account())
	loader := &session.Loader{Storage: storage.NewSession(kvd, true)}
	if err = loader.Save(ctx, data); err != nil {
		return err
	}

	if err = kvd.Set(ctx, key.App(), []byte(tclient.AppDesktop)); err != nil {
		return err
	}
	saveAccount(ctx, kvd, AccountInfo{
		ID:        int64(infoMap[acc].Authorization.UserID),
		LoginType: TypeDesktop.String(),
	})

	color.Green("Import %s successfully to '%s' namespace!", acc, opts.Namespace)

	// logout
	confirm, logout := &survey.Confirm{
		Message: "Do you want to logout existing desktop session?",
		Default: false,
		Help: "Logout existing desktop session to separate from imported session, which can prevent session conflict." +
			"\n NB: Ensure that you can re-login to desktop client",
	}, false
	if err = survey.AskOne(confirm, &logout); err != nil {
		return err
	}

	if logout {
		if err = forceLogout(infoMap[acc].IDx, desktop); err != nil {
			return err
		}
		color.Green("Logout desktop session of %d successfully! Please re-launch Telegram Desktop client",
			infoMap[acc].Authorization.UserID)
	}

	return nil
}

func findDesktop(desktop, homeDir string) (string, error) {
	if desktop == "" { // auto detect
		if homeDir == "" {
			homeDir, _ = os.UserHomeDir()
		}
		if desktop = detectAppData(homeDir); desktop == "" {
			return "", fmt.Errorf("no data found in possible paths, please specify path to Telegram Desktop directory with `-d` flag")
		}
		return desktop, nil
	}

	// specified path
	stat, err := os.Stat(desktop)
	if err != nil {
		return "", err
	}
	if !stat.IsDir() { // process path that points to Telegram executable file
		desktop = filepath.Dir(desktop)
	}

	return desktop, nil
}

func detectAppData(homeDir string) string {
	for _, p := range tpath.Desktop.AppData(homeDir) {
		if path := appendTData(p); fsutil.PathExists(path) {
			return path
		}
	}

	return ""
}

func appendTData(path string) string {
	if filepath.Base(path) != tdata {
		path = filepath.Join(path, tdata)
	}

	return path
}

// forceLogout currently only remove session file
func forceLogout(idx uint32, desktop string) error {
	dir := "data"
	if idx > 0 {
		dir = fmt.Sprintf("data#%d", idx+1)
	}

	return os.RemoveAll(filepath.Join(appendTData(desktop), tdesktop.FileKey(dir)))
}
