package cmd

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/go-faster/errors"
	"github.com/gotd/td/telegram"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"go.uber.org/multierr"
	"go.uber.org/zap"

	"github.com/iyear/tdl/core/logctx"
	"github.com/iyear/tdl/core/storage"
	tclientcore "github.com/iyear/tdl/core/tclient"
	"github.com/iyear/tdl/core/util/fsutil"
	"github.com/iyear/tdl/core/util/logutil"
	"github.com/iyear/tdl/pkg/consts"
	"github.com/iyear/tdl/pkg/kv"
	"github.com/iyear/tdl/pkg/tclient"
)

// RuntimeConfig holds all global CLI/env configuration parsed once at the cmd boundary.
type RuntimeConfig struct {
	Storage           map[string]string
	Namespace         string
	Proxy             string
	NTP               string
	Debug             bool
	Threads           int
	Limit             int
	PoolSize          int
	FilePoolSize      int
	Delay             time.Duration
	ReconnectTimeout  time.Duration
	DisableProgressPS bool
}

// Runtime manages lazy initialization and deterministic teardown of logger and KV storage
// so stateless or read-only commands never create ~/.tdl directories or contend on bbolt locks.
type Runtime struct {
	cfg    RuntimeConfig
	logger *zap.Logger
	stg    kv.Storage
}

func newRuntime() *Runtime {
	return &Runtime{}
}

func (r *Runtime) bindFlags(cmd *cobra.Command) {
	pf := cmd.PersistentFlags()
	pf.StringToStringVar(&r.cfg.Storage, consts.FlagStorage, nil,
		fmt.Sprintf("storage options, format: type=driver,key1=value1,key2=value2. Available drivers: [%s] (default type=bolt,path=~/.tdl/data)",
			strings.Join(kv.DriverNames(), ",")))
	pf.StringVar(&r.cfg.Proxy, consts.FlagProxy, "", "proxy address, format: protocol://username:password@host:port")
	pf.StringVarP(&r.cfg.Namespace, consts.FlagNamespace, "n", "default", "namespace for Telegram session")
	pf.BoolVar(&r.cfg.Debug, consts.FlagDebug, false, "enable debug mode")
	pf.IntVarP(&r.cfg.Threads, consts.FlagThreads, "t", 4, "max threads for transfer one item")
	pf.IntVarP(&r.cfg.Limit, consts.FlagLimit, "l", 2, "max number of concurrent tasks")
	pf.IntVar(&r.cfg.PoolSize, consts.FlagPoolSize, 8, "specify the size of the DC pool, zero means infinity")
	pf.IntVar(&r.cfg.FilePoolSize, consts.FlagFilePoolSize, 4, "specify the size of the file DC pool, zero falls back to --pool")
	pf.DurationVar(&r.cfg.Delay, consts.FlagDelay, 0, "delay between each task, zero means no delay")
	pf.StringVar(&r.cfg.NTP, consts.FlagNTP, "", "ntp server host, if not set, use system time")
	pf.DurationVar(&r.cfg.ReconnectTimeout, consts.FlagReconnectTimeout, 0, "Telegram client reconnection backoff timeout, infinite if set to 0")
	pf.BoolVar(&r.cfg.DisableProgressPS, consts.FlagDisableProgressPS, false, "disable progress ps, which may cause display issues in some terminals")
}

// applyEnvDefaults fills unset CLI flags from TDL_* environment variables with strict precedence:
// explicit CLI flag > TDL_<UPPER_SNAKE_FLAG> > flag default.
func applyEnvDefaults(cmd *cobra.Command) error {
	var firstErr error
	visited := make(map[string]struct{})
	applySet := func(fs *pflag.FlagSet) {
		if fs == nil {
			return
		}
		fs.VisitAll(func(f *pflag.Flag) {
			if firstErr != nil {
				return
			}
			if _, seen := visited[f.Name]; seen {
				return
			}
			visited[f.Name] = struct{}{}
			if f.Changed {
				return
			}
			envKey := "TDL_" + strings.ToUpper(strings.ReplaceAll(f.Name, "-", "_"))
			val, ok := os.LookupEnv(envKey)
			if !ok || val == "" {
				return
			}
			if err := f.Value.Set(val); err != nil {
				firstErr = errors.Wrapf(err, "invalid env %s=%q", envKey, val)
				return
			}
			f.Changed = true
		})
	}
	applySet(cmd.Flags())
	applySet(cmd.InheritedFlags())
	return firstErr
}

// WithLogger lazily initializes the file logger on demand and attaches it to ctx.
func (r *Runtime) WithLogger(ctx context.Context, name string) (context.Context, error) {
	if r.logger == nil {
		paths, err := consts.DefaultPaths()
		if err != nil {
			return ctx, errors.Wrap(err, "resolve default paths")
		}
		if err := os.MkdirAll(paths.LogPath, 0o755); err != nil {
			return ctx, errors.Wrap(err, "create log dir")
		}
		level := zap.InfoLevel
		if r.cfg.Debug {
			level = zap.DebugLevel
		}
		r.logger = logutil.New(level, filepath.Join(paths.LogPath, "latest.log"))
		if r.cfg.Namespace != "" {
			r.logger.Info("Namespace", zap.String("namespace", r.cfg.Namespace))
		}
	}
	ctx = logctx.With(ctx, r.logger)
	if name != "" {
		ctx = logctx.Named(ctx, name)
	}
	return ctx, nil
}

// OpenStorage lazily constructs the KV backend. When migrateLegacy is true and default bolt storage
// is selected, an existing legacy data.kv file is migrated automatically without creating one if absent.
func (r *Runtime) OpenStorage(migrateLegacy bool) (kv.Storage, error) {
	if r.stg != nil {
		return r.stg, nil
	}

	storageOpts := r.cfg.Storage
	storageSpecified := len(storageOpts) > 0
	if !storageSpecified {
		paths, err := consts.DefaultPaths()
		if err != nil {
			return nil, errors.Wrap(err, "resolve default paths")
		}
		boltPath := filepath.Join(paths.DataDir, "data")
		legacyPath := filepath.Join(paths.DataDir, "data.kv")
		if migrateLegacy && !fsutil.PathExists(boltPath) && fsutil.PathExists(legacyPath) {
			if err := migrateLegacyToBolt(legacyPath, boltPath); err != nil {
				return nil, errors.Wrap(err, "migrate legacy to bolt")
			}
		}
		storageOpts = map[string]string{
			kv.DriverTypeKey: kv.DriverBolt.String(),
			"path":           boltPath,
		}
	}

	stg, err := kv.NewWithMap(storageOpts)
	if err != nil {
		return nil, errors.Wrap(err, "create kv storage")
	}
	r.stg = stg
	return stg, nil
}

// RunClient initializes logger, opens the configured namespace, connects Telegram with auth, and invokes fn.
func (r *Runtime) RunClient(
	ctx context.Context,
	name string,
	fn func(ctx context.Context, c *telegram.Client, kvd storage.Storage) error,
	middlewares ...telegram.Middleware,
) error {
	ctx, err := r.WithLogger(ctx, name)
	if err != nil {
		return err
	}

	stg, err := r.OpenStorage(true)
	if err != nil {
		return err
	}

	kvd, err := stg.Open(r.cfg.Namespace)
	if err != nil {
		return errors.Wrap(err, "open kv storage")
	}

	client, err := tclient.New(ctx, tclient.Options{
		KV:               kvd,
		Proxy:            r.cfg.Proxy,
		NTP:              r.cfg.NTP,
		ReconnectTimeout: r.cfg.ReconnectTimeout,
	}, false, middlewares...)
	if err != nil {
		return errors.Wrap(err, "create client")
	}

	return tclientcore.RunWithAuth(ctx, client, func(ctx context.Context) error {
		return fn(ctx, client, kvd)
	})
}

func (r *Runtime) Close() error {
	var err error
	if r.stg != nil {
		err = multierr.Append(err, r.stg.Close())
		r.stg = nil
	}
	if r.logger != nil {
		_ = r.logger.Sync()
		r.logger = nil
	}
	return err
}

func migrateLegacyToBolt(legacyPath, boltPath string) (rerr error) {
	legacy, err := kv.NewWithMap(map[string]string{
		kv.DriverTypeKey: kv.DriverLegacy.String(),
		"path":           legacyPath,
	})
	if err != nil {
		return errors.Wrap(err, "create legacy kv storage")
	}
	defer multierr.AppendInvoke(&rerr, multierr.Close(legacy))

	boltStg, err := kv.NewWithMap(map[string]string{
		kv.DriverTypeKey: kv.DriverBolt.String(),
		"path":           boltPath,
	})
	if err != nil {
		return errors.Wrap(err, "create bolt kv storage")
	}
	defer multierr.AppendInvoke(&rerr, multierr.Close(boltStg))

	meta, err := legacy.MigrateTo()
	if err != nil {
		return errors.Wrap(err, "migrate legacy to bolt")
	}

	return boltStg.MigrateFrom(meta)
}
