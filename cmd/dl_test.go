package cmd

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/fatih/color"
	"github.com/stretchr/testify/require"
)

func TestDownloadQualityHelp(t *testing.T) {
	previousNoColor := color.NoColor
	color.NoColor = true
	t.Cleanup(func() { color.NoColor = previousNoColor })

	root := New()
	var output bytes.Buffer
	root.SetOut(&output)
	for _, args := range [][]string{{}, {"--help"}} {
		output.Reset()
		root.SetArgs(args)
		require.NoError(t, root.Execute())
		require.NotContains(t, output.String(), "--video-quality")
	}
	require.Nil(t, root.Flags().Lookup("video-quality"))
	require.Nil(t, root.PersistentFlags().Lookup("video-quality"))
	require.Equal(t, "0s", root.PersistentFlags().Lookup("reconnect-timeout").DefValue)

	for _, args := range [][]string{{"dl", "--help"}, {"dl", "-h"}} {
		output.Reset()
		root.SetArgs(args)
		require.NoError(t, root.Execute())
		_, flags, found := strings.Cut(output.String(), "\nFlags:\n")
		require.True(t, found, "local Flags section missing")
		flags, global, found := strings.Cut(flags, "\nGlobal Flags:")
		require.True(t, found, "Global Flags section missing")
		require.Contains(t, flags, "--video-quality")
		require.Contains(t, flags, "default original")
		require.NotContains(t, global, "--video-quality")
		require.Equal(t, 1, strings.Count(output.String(), "--video-quality"))
	}

	output.Reset()
	root.SetArgs([]string{"upload", "--help"})
	require.NoError(t, root.Execute())
	require.NotContains(t, output.String(), "--video-quality")
}

func TestEnvDefaultsPrecedenceAndStatelessCommands(t *testing.T) {
	tmpHome := t.TempDir()
	t.Setenv("USERPROFILE", tmpHome)
	t.Setenv("HOME", tmpHome)

	// 1) 无状态命令（version）和未登录只读 whoami 不应创建 ~/.tdl 目录。
	root := New()
	var buf bytes.Buffer
	root.SetOut(&buf)
	root.SetArgs([]string{"version"})
	require.NoError(t, root.Execute())
	_, err := os.Stat(filepath.Join(tmpHome, ".tdl"))
	require.True(t, os.IsNotExist(err), "version must not create ~/.tdl")

	// 2) TDL_* 环境变量填充未显式传入的 flag，但显式 CLI flag 始终优先。
	t.Setenv("TDL_PROXY", "http://127.0.0.1:7890")
	t.Setenv("TDL_FILE_POOL", "8")
	t.Setenv("TDL_TEMPLATE", "{{ .MessageID }}")
	t.Setenv("TDL_FORMAT", "json")
	t.Setenv("TDL_PREALLOCATE", "true")

	root2 := New()
	dlCmd, _, err := root2.Find([]string{"dl"})
	require.NoError(t, err)
	require.NoError(t, dlCmd.ParseFlags([]string{"--proxy", "socks5://127.0.0.1:1080"}))
	require.NoError(t, applyEnvDefaults(dlCmd))

	require.Equal(t, "socks5://127.0.0.1:1080", root2.PersistentFlags().Lookup("proxy").Value.String())
	require.Equal(t, "8", root2.PersistentFlags().Lookup("file-pool").Value.String())
	require.Equal(t, "{{ .MessageID }}", dlCmd.Flags().Lookup("template").Value.String())
	require.Equal(t, "json", dlCmd.Flags().Lookup("format").Value.String())
	require.Equal(t, "true", dlCmd.Flags().Lookup("preallocate").Value.String())

	// 3) 确认 scan 子命令已正确注册且已移除旧 extension / serve flag。
	scanCmd, _, err := root2.Find([]string{"scan", "messages"})
	require.NoError(t, err)
	require.Equal(t, "messages", scanCmd.Name())
	require.Nil(t, dlCmd.Flags().Lookup("serve"))
	extCmd, _, _ := root2.Find([]string{"extension"})
	require.Equal(t, "tdl", extCmd.Name())
}
