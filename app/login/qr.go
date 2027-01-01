package login

import (
	"context"
	"fmt"
	"strings"
	"sync"

	"github.com/AlecAivazis/survey/v2"
	"github.com/fatih/color"
	"github.com/go-faster/errors"
	"github.com/gotd/td/telegram/auth/qrlogin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/jedib0t/go-pretty/v6/text"
	"github.com/skip2/go-qrcode"
	"github.com/spf13/viper"

	"github.com/iyear/tdl/pkg/consts"
	"github.com/iyear/tdl/pkg/key"
	"github.com/iyear/tdl/pkg/kv"
	"github.com/iyear/tdl/pkg/tclient"
)

func QR(ctx context.Context) error {
	kvd, err := kv.From(ctx).Open(viper.GetString(consts.FlagNamespace))
	if err != nil {
		return errors.Wrap(err, "open kv")
	}

	if err = kvd.Set(ctx, key.App(), []byte(tclient.AppDesktop)); err != nil {
		return errors.Wrap(err, "set app")
	}
	// 开始新登录会覆盖旧会话，先清除旧账号缓存避免中途失败留下过期假登录态。
	_ = kvd.Delete(ctx, key.Account())

	d := tg.NewUpdateDispatcher()

	c, err := tclient.New(ctx, tclient.Options{
		KV:               kvd,
		Proxy:            viper.GetString(consts.FlagProxy),
		NTP:              viper.GetString(consts.FlagNTP),
		ReconnectTimeout: viper.GetDuration(consts.FlagReconnectTimeout),
		UpdateHandler:    d,
	}, true)
	if err != nil {
		return errors.Wrap(err, "create client")
	}

	return c.Run(ctx, func(ctx context.Context) error {
		color.Blue("Scan QR code with your Telegram app...")

		var (
			uiMu  sync.Mutex
			lines int
		)
		clearDisplayedQR := func() {
			uiMu.Lock()
			n := lines
			lines = 0
			clearQRLines(n)
			uiMu.Unlock()
		}

		// 手机扫码确认后立即收到 UpdateLoginToken，立刻清掉二维码并提示正在完成跨 DC 迁移登录。
		loggedIn := onLoginToken(d, func() {
			uiMu.Lock()
			n := lines
			lines = 0
			if n > 0 {
				clearQRLines(n)
				color.Cyan("QR code scanned, completing login...")
			}
			uiMu.Unlock()
		})

		err = runQRAuthLoop(ctx, loggedIn, func() error {
			_, authErr := c.QR().Auth(ctx, loggedIn, func(ctx context.Context, token qrlogin.Token) error {
				qr, err := qrcode.New(token.URL(), qrcode.Medium)
				if err != nil {
					return errors.Wrap(err, "create qr")
				}
				code := qr.ToSmallString(false)
				qrLines := strings.Count(code, "\n")

				uiMu.Lock()
				lines = qrLines
				fmt.Print(code)
				fmt.Print(strings.Repeat(text.CursorUp.Sprint(), qrLines))
				uiMu.Unlock()
				return nil
			})
			clearDisplayedQR()
			return authErr
		}, func() {
			color.Yellow("QR code expired, refreshing...")
		})
		if err != nil {
			// https://core.telegram.org/api/auth#2fa
			if !tgerr.Is(err, "SESSION_PASSWORD_NEEDED") {
				return errors.Wrap(err, "qr auth")
			}

			pwd := ""
			prompt := &survey.Password{
				Message: "Enter 2FA Password:",
			}

			if err = survey.AskOne(prompt, &pwd, survey.WithValidator(survey.Required)); err != nil {
				return errors.Wrap(err, "2fa password")
			}

			if _, err = c.Auth().Password(ctx, pwd); err != nil {
				return errors.Wrap(err, "2fa auth")
			}
		}

		user, err := c.Self(ctx)
		if err != nil {
			return errors.Wrap(err, "get self")
		}
		saveAccount(ctx, kvd, accountFromUser(user, TypeQr.String()))

		fmt.Print(text.EraseLine.Sprint())
		color.Green("Login successfully! ID: %d, Username: %s", user.ID, user.Username)
		return nil
	})
}

func onLoginToken(d interface {
	OnLoginToken(tg.LoginTokenHandler)
}, onScanned func(),
) qrlogin.LoggedIn {
	loggedIn := make(chan struct{}, 1)
	d.OnLoginToken(func(ctx context.Context, e tg.Entities, update *tg.UpdateLoginToken) error {
		if onScanned != nil {
			onScanned()
		}
		select {
		case loggedIn <- struct{}{}:
		default:
		}
		return nil
	})
	return loggedIn
}

func runQRAuthLoop(ctx context.Context, loggedIn qrlogin.LoggedIn, attempt func() error, onExpired func()) error {
	for {
		err := attempt()
		if err != nil && tgerr.Is(err, "AUTH_TOKEN_EXPIRED") && ctx.Err() == nil {
			// 客户端已完成跨 DC 迁移，排空旧信号后直接在新 DC 重新生成二维码。
			select {
			case <-loggedIn:
			default:
			}
			if onExpired != nil {
				onExpired()
			}
			continue
		}
		return err
	}
}

func clearQRLines(lines int) {
	if lines <= 0 {
		return
	}
	out := &strings.Builder{}
	for i := 0; i < lines; i++ {
		out.WriteString(text.EraseLine.Sprint())
		out.WriteString(text.CursorDown.Sprint())
	}
	out.WriteString(text.CursorUp.Sprintn(lines))
	fmt.Print(out.String())
}
