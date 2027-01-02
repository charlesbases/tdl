package migrate

import (
	"context"

	"github.com/AlecAivazis/survey/v2"
	"github.com/fatih/color"
	"github.com/go-faster/errors"
	"go.uber.org/multierr"

	"github.com/iyear/tdl/pkg/kv"
)

func Migrate(_ context.Context, src kv.Storage, to map[string]string) (rerr error) {
	var confirm bool
	if err := survey.AskOne(&survey.Confirm{
		Message: "It will overwrite the namespace data in the destination storage, continue?",
		Default: false,
	}, &confirm); err != nil {
		return errors.Wrap(err, "confirm")
	}
	if !confirm {
		return nil
	}

	meta, err := src.MigrateTo()
	if err != nil {
		return errors.Wrap(err, "read data")
	}

	dest, err := kv.NewWithMap(to)
	if err != nil {
		return errors.Wrap(err, "create dest storage")
	}
	defer multierr.AppendInvoke(&rerr, multierr.Close(dest))

	if err = dest.MigrateFrom(meta); err != nil {
		return errors.Wrap(err, "migrate from")
	}

	color.Green("Migrate successfully.")
	for ns := range meta {
		color.Green(" - %s", ns)
	}
	return nil
}
