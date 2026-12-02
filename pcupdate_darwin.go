//go:build darwin

package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

const (
	macUpdateManifest = "https://github.com/Arpheis9527/dreambot-dev/releases/latest/download/mac-version.json"
	macUpdateCode     = 56
)

type macAsset struct {
	URL    string `json:"url"`
	SHA256 string `json:"sha256"`
}

type macManifest struct {
	VersionCode int      `json:"versionCode"`
	VersionName string   `json:"versionName"`
	Notes       string   `json:"notes"`
	Intel       macAsset `json:"intel"`
	Arm         macAsset `json:"arm"`
}

// maybeCheckPCUpdate 在 macOS 上同样检查更新：下载 → 校验 → 询问 → 替换并重启。
func maybeCheckPCUpdate() {
	time.Sleep(6 * time.Second)
	m, err := fetchMacManifest()
	if err != nil || m.VersionCode <= macUpdateCode {
		return
	}
	asset := m.Intel
	if runtime.GOARCH == "arm64" {
		asset = m.Arm
	}
	if asset.URL == "" || asset.SHA256 == "" {
		return
	}
	log.Printf("发现 macOS 新版本 %s，开始下载…", m.VersionName)
	tmp := filepath.Join(os.TempDir(), fmt.Sprintf("dreambot-mac-%d", m.VersionCode))
	if err := downloadMac(asset.URL, asset.SHA256, tmp); err != nil {
		log.Printf("macOS 更新下载失败：%v", err)
		return
	}
	if !macConfirm(fmt.Sprintf("DreamBot 新版本 %s 已下载。\n\n%s\n\n现在重启更新吗？", m.VersionName, m.Notes)) {
		_ = os.Remove(tmp)
		return
	}
	exe, err := os.Executable()
	if err != nil {
		log.Printf("macOS 更新失败：%v", err)
		return
	}
	old := exe + ".old"
	_ = os.Remove(old)
	if err := os.Rename(exe, old); err != nil {
		log.Printf("macOS 更新替换失败：%v", err)
		return
	}
	if err := copyFile(tmp, exe); err != nil {
		_ = os.Rename(old, exe)
		log.Printf("macOS 更新写入失败：%v", err)
		return
	}
	_ = os.Chmod(exe, 0o755)
	_ = os.Remove(tmp)
	_ = os.Remove(old)
	cmd := exec.Command(exe, os.Args[1:]...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	_ = cmd.Start()
	os.Exit(0)
}

func fetchMacManifest() (*macManifest, error) {
	c := &http.Client{Timeout: 15 * time.Second}
	resp, err := c.Get(macUpdateManifest)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	var m macManifest
	if err := json.NewDecoder(resp.Body).Decode(&m); err != nil {
		return nil, err
	}
	return &m, nil
}

func downloadMac(url, want, dst string) error {
	c := &http.Client{Timeout: 10 * time.Minute}
	resp, err := c.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	f, err := os.Create(dst)
	if err != nil {
		return err
	}
	h := sha256.New()
	if _, err := io.Copy(io.MultiWriter(f, h), resp.Body); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	got := hex.EncodeToString(h.Sum(nil))
	if !strings.EqualFold(got, want) {
		return fmt.Errorf("sha256 不一致：got %s want %s", got, want)
	}
	return nil
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	tmp := dst + ".new"
	out, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, dst)
}

func macConfirm(text string) bool {
	script := fmt.Sprintf(`display dialog %q buttons {"稍后", "现在更新"} default button "现在更新" with title "DreamBot 更新"`, text)
	out, err := exec.Command("osascript", "-e", script).Output()
	if err != nil {
		return false
	}
	return strings.Contains(string(out), "现在更新")
}

// checkPCUpdate 查询 macOS 最新版本（按 Intel/Apple 芯片选对应包）。
func checkPCUpdate(ctx context.Context) (*UpdateInfo, error) {
	m, err := fetchMacManifest()
	if err != nil {
		return nil, err
	}
	asset := m.Intel
	if runtime.GOARCH == "arm64" {
		asset = m.Arm
	}
	info := &UpdateInfo{
		Current:     appVersion,
		Latest:      m.VersionName,
		Notes:       m.Notes,
		DownloadURL: asset.URL,
		CanApply:    true,
	}
	info.Available = m.VersionCode > macUpdateCode && asset.URL != ""
	if !info.Available {
		info.Latest = appVersion
	}
	return info, nil
}

// applyPCUpdate 下载新二进制，替换当前 .app 内的可执行文件；调用方随后退出。
func applyPCUpdate(ctx context.Context) error {
	m, err := fetchMacManifest()
	if err != nil {
		return err
	}
	asset := m.Intel
	if runtime.GOARCH == "arm64" {
		asset = m.Arm
	}
	if asset.URL == "" || asset.SHA256 == "" {
		return fmt.Errorf("更新清单里没有当前芯片的安装包")
	}
	tmp := filepath.Join(os.TempDir(), fmt.Sprintf("dreambot-mac-%d", m.VersionCode))
	if err := downloadMac(asset.URL, asset.SHA256, tmp); err != nil {
		return err
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	old := exe + ".old"
	_ = os.Remove(old)
	if err := os.Rename(exe, old); err != nil {
		return err
	}
	if err := copyFile(tmp, exe); err != nil {
		_ = os.Rename(old, exe)
		return err
	}
	_ = os.Chmod(exe, 0o755)
	_ = os.Remove(tmp)
	_ = os.Remove(old)
	return nil
}
