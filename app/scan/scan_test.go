package scan

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/gotd/td/telegram/query/messages"
	"github.com/gotd/td/tg"
	"github.com/stretchr/testify/require"

	"github.com/iyear/tdl/app/chat"
)

func TestScanMessagesStreamsNDJSON(t *testing.T) {
	m103 := &tg.Message{ID: 103, Date: 1700000300, Message: "video caption"}
	m103.SetGroupedID(9001)
	m103.SetMedia(&tg.MessageMediaDocument{Document: &tg.Document{
		ID: 1, Size: 2048, DCID: 5,
		Attributes: []tg.DocumentAttributeClass{
			&tg.DocumentAttributeFilename{FileName: "clip.mp4"},
		},
	}})

	m102 := &tg.Message{ID: 102, Date: 1700000200, Message: "plain text"}

	m101 := &tg.Message{ID: 101, Date: 1700000100}
	m101.SetMedia(&tg.MessageMediaDocument{Document: &tg.Document{
		ID: 2, Size: 512, DCID: 4,
		Attributes: []tg.DocumentAttributeClass{
			&tg.DocumentAttributeFilename{FileName: "doc.pdf"},
		},
	}})

	pages := []tg.MessagesMessagesClass{
		&tg.MessagesMessagesSlice{Messages: []tg.MessageClass{m103, m102, m101}},
		&tg.MessagesMessagesSlice{},
	}

	makeQuery := func() messages.Query {
		var idx int
		return messages.QueryFunc(func(_ context.Context, _ messages.Request) (tg.MessagesMessagesClass, error) {
			p := pages[idx]
			idx++
			return p, nil
		})
	}

	// 1) 默认仅输出媒体消息（跳过纯文本 102），逐行合法 NDJSON。
	var mediaOut bytes.Buffer
	err := streamMessages(context.Background(), makeQuery(), 555, MessagesOptions{
		Type:   chat.ExportTypeId,
		Input:  []int{100, 200},
		Output: &mediaOut,
	})
	require.NoError(t, err)

	mediaLines := strings.Split(strings.TrimSpace(mediaOut.String()), "\n")
	require.Len(t, mediaLines, 2)

	var first ScannedMessage
	require.NoError(t, json.Unmarshal([]byte(mediaLines[0]), &first))
	require.Equal(t, int64(555), first.DialogID)
	require.Equal(t, 103, first.ID)
	require.Equal(t, int64(9001), first.GroupedID)
	require.True(t, first.HasMedia)
	require.Equal(t, "clip.mp4", first.File)
	require.Equal(t, int64(2048), first.Size)
	require.Equal(t, 5, first.DC)
	require.Equal(t, "video caption", first.Text)

	// 2) 开启 All 时包含纯文本消息。
	var allOut bytes.Buffer
	err = streamMessages(context.Background(), makeQuery(), 555, MessagesOptions{
		Type:   chat.ExportTypeId,
		Input:  []int{100, 200},
		All:    true,
		Output: &allOut,
	})
	require.NoError(t, err)
	require.Len(t, strings.Split(strings.TrimSpace(allOut.String()), "\n"), 3)
}
