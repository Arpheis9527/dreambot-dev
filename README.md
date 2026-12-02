# DreamBot

DramaChain 影帝评选机器人：Windows 桌面版、macOS（Intel / Apple 芯片）、Linux 服务器全自动版。

## 下载

到 [Releases](https://github.com/Arpheis9527/dreambot-dev/releases/latest) 下载：

| 平台 | 文件 |
|---|---|
| Windows | `DreamBot-Windows.zip` |
| macOS Intel | `DreamBot-macOS-intel.zip` |
| macOS Apple 芯片（M1/M2/M3/M4） | `DreamBot-macOS-arm.zip` |
| Linux 服务器 | `DreamBot-Linux-server.tar.gz` |

三端功能一致：导入主号/子号、派生、部署合约、委托、名册、绑定星探+授权、批量打局、归集、冠军轮换、中奖号保活。

## 服务器（全自动）

```bash
scp DreamBot-Linux-amd64 root@服务器:/root/
scp -r data root@服务器:/var/lib/dreambot/
sudo ./install-server.sh /root/DreamBot-Linux-amd64
```

- systemd 守护，崩溃自动重启；
- 每天 01:00（北京时间）自动解锁、开跑；
- 自动更新：`update-server.sh`（建议 cron 每天检查，sha256 校验后替换并重启）；
- 详见 `docs/教程-服务器.md`。

## macOS

浏览器界面、功能与 Windows 版一致；第一次打开需要右键 → 打开（未做苹果签名）。
详见 `docs/教程-macOS.md`。

## 自动更新

Windows / macOS 启动后自动检查 GitHub Releases（`pc-version.json` / `mac-version.json`），
下载 → sha256 校验 → 替换 → 自动重启。

## 开发 / 发布

```bash
go build -trimpath -ldflags "-s -w -H windowsgui" -o DreamBot.exe .
```

推送 `v*` 标签会触发 CI 自动构建三平台并生成更新清单（`.github/workflows/release.yml`）。
