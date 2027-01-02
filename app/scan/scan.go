package scan

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"

	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/peers"
	"github.com/gotd/td/telegram/query"
	"github.com/gotd/td/telegram/query/messages"
	"github.com/gotd/td/tg"

	"github.com/iyear/tdl/app/chat"
	"github.com/iyear/tdl/core/storage"
	"github.com/iyear/tdl/core/tmedia"
	"github.com/iyear/tdl/core/util/tutil"
)

type MessagesOptions struct {
	Type   chat.ExportType
	Chat   string
	Thread int
	Input  []int
	All    bool
	Raw    bool
	Output io.Writer
}

type ScannedMessage struct {
	DialogID  int64       `json:"dialog_id"`
	ID        int         `json:"id"`
	Date      int         `json:"date"`
	GroupedID int64       `json:"grouped_id,omitempty"`
	HasMedia  bool        `json:"has_media"`
	File      string      `json:"file,omitempty"`
	Size      int64       `json:"size,omitempty"`
	DC        int         `json:"dc,omitempty"`
	Text      string      `json:"text,omitempty"`
	Raw       *tg.Message `json:"raw,omitempty"`
}

// Dialogs streams non-blocked dialogs as NDJSON lines directly to out without buffering all pages.
func Dialogs(ctx context.Context, c *telegram.Client, kvd storage.Storage, out io.Writer) error {
	if out == nil {
		out = os.Stdout
	}
	enc := json.NewEncoder(out)
	return chat.StreamDialogs(ctx, c.API(), kvd, func(d *chat.Dialog) error {
		return enc.Encode(d)
	})
}

// Messages streams message/media metadata as NDJSON lines directly to opts.Output.
func Messages(ctx context.Context, c *telegram.Client, kvd storage.Storage, opts MessagesOptions) error {
	manager := peers.Options{Storage: storage.NewPeers(kvd)}.Build(c.API())

	var (
		peer peers.Peer
		err  error
	)
	if opts.Chat == "" {
		peer, err = manager.Self(ctx)
	} else {
		peer, err = tutil.GetInputPeer(ctx, manager, opts.Chat)
	}
	if err != nil {
		return fmt.Errorf("failed to get peer: %w", err)
	}

	dialogID := peer.ID()
	if p, ok := peer.(peers.Channel); opts.Thread != 0 && ok && p.IsBroadcast() {
		bc, _ := p.ToBroadcast()
		raw, err := bc.FullRaw(ctx)
		if err != nil {
			return fmt.Errorf("failed to get broadcast full raw: %w", err)
		}
		if dialogID, ok = raw.GetLinkedChatID(); !ok {
			return fmt.Errorf("no linked group")
		}
	}

	var q messages.Query
	if opts.Thread != 0 {
		q = query.NewQuery(c.API()).Messages().GetReplies(peer.InputPeer()).MsgID(opts.Thread)
	} else {
		q = query.NewQuery(c.API()).Messages().GetHistory(peer.InputPeer())
	}

	return streamMessages(ctx, q, dialogID, opts)
}

func streamMessages(ctx context.Context, q messages.Query, dialogID int64, opts MessagesOptions) error {
	out := opts.Output
	if out == nil {
		out = os.Stdout
	}
	enc := json.NewEncoder(out)

	var count int64
	for msg, err := range chat.IterHistory(ctx, q, opts.Type, opts.Input) {
		if err != nil {
			return err
		}
		switch opts.Type {
		case chat.ExportTypeTime:
			if msg.GetDate() < opts.Input[0] {
				return nil
			}
			if msg.GetDate() > opts.Input[1] {
				continue
			}
		case chat.ExportTypeId:
			if msg.GetID() < opts.Input[0] {
				return nil
			}
		case chat.ExportTypeLast:
			if count >= int64(opts.Input[0]) {
				return nil
			}
		}

		m, ok := msg.(*tg.Message)
		if !ok {
			continue
		}

		media, hasMedia := tmedia.GetMedia(m)
		if !hasMedia && !opts.All {
			continue
		}

		rec := ScannedMessage{
			DialogID: dialogID,
			ID:       m.ID,
			Date:     m.Date,
			HasMedia: hasMedia,
			Text:     m.Message,
		}
		if gid, ok := m.GetGroupedID(); ok {
			rec.GroupedID = gid
		}
		if media != nil {
			rec.File = media.Name
			rec.Size = media.Size
			rec.DC = media.DC
		}
		if opts.Raw {
			rec.Raw = m
		}

		if err := enc.Encode(rec); err != nil {
			return err
		}
		count++
	}
	return nil
}
