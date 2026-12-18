# moss

MOSS-Live 实时语音交互客户端：通过 WebSocket 连接 `moss-live-1.0` 模型，实现麦克风采集、摄像头/屏幕画面上传、下行语音实时播放与逐块播放确认的完整对话闭环。

## 功能特性

- **实时语音对话**：麦克风 16kHz 单声道 PCM 上行，48kHz 单声道 PCM 下行播放
- **视觉输入（可选）**：摄像头或屏幕共享，JPEG 帧按 5 FPS 上传
- **二进制 tagged-v1 协议**：`0x00` 音频 / `0x01` 摄像头帧 / `0x02` 屏幕帧
- **播放状态回传**：逐块 `playback.chunk.completed` 确认，打断时回传 `playback.stopped`（含已播时长），整轮播完发送 `playback.completed`
- **人设配置**：通过 `session.update` 设置助手名称、别名与系统提示词

## 项目结构

| 文件 | 说明 |
| --- | --- |
| `os1.py` | 完整客户端：会话引导、音视频采集、下行播放与事件处理 |
| `os2.py` | 最小连接测试：握手 + `attach_session`，验证 API Key 与网络 |
| `__init__.py` | 包标记文件 |
| `.env` | 本地环境变量（API Key），**不入库** |

## 快速开始

### 1. 环境要求

- Python 3.9+
- 可用的麦克风与扬声器（`sounddevice` 依赖系统音频设备）
- 摄像头（可选，使用 `MOSS_VISION=camera` 时）

### 2. 安装依赖

```bash
pip install numpy sounddevice websockets python-dotenv

# 可选：画面采集
pip install opencv-python        # 摄像头
pip install mss                  # 屏幕共享
```

### 3. 配置 API Key

在项目根目录创建 `.env`（可参考 `.env.example`）：

```dotenv
MOSS_API_KEY=你的APIKey
# 画面来源：camera（默认）/ screen / none
MOSS_VISION=camera
```

> `.env` 已被 `.gitignore` 排除，请勿将真实 Key 提交到仓库。

### 4. 运行

```bash
# 先验证连通性
python os2.py

# 启动完整客户端，Ctrl+C 结束会话
python os1.py
```

## 协议要点

- **端点**：`wss://api.mosi.cn/v1/realtime?model=moss-live-1.0`
- **鉴权**：握手时携带 `Authorization: Bearer <API Key>`
- **会话流程**：`attach_session` → `session.update`（人设/指令）→ `mic_state` → `media.mode`（tagged-v1）→ `video.state` / `video.stream_focus`
- **上行**：二进制帧 = 1 字节 tag + 载荷（PCM S16LE 或 JPEG）
- **下行**：JSON 事件（转写、音频 context/delta/done、打断等），音频为 base64 PCM，亦兼容直接下发的二进制 PCM

## 可调参数（os1.py 顶部常量）

| 常量 | 默认值 | 说明 |
| --- | --- | --- |
| `AUDIO_IN_RATE` | 16000 | 上行采样率 |
| `AUDIO_OUT_RATE` | 48000 | 下行采样率 |
| `MIC_FRAME_MS` | 20 | 麦克风帧长（毫秒） |
| `VIDEO_FPS` | 5 | 画面上传帧率 |
| `VIDEO_QUALITY` | 80 | JPEG 压缩质量 |

## 常见问题

- **提示“请先设置环境变量 MOSS_API_KEY”**：确认 `.env` 位于运行目录，或已导出同名环境变量。
- **没有声音 / 麦克风异常**：检查系统默认输入输出设备；`sounddevice` 需要可用的音频驱动。
- **屏幕共享无画面**：需安装 `mss`（`pip install mss`）。
- **websockets 版本兼容**：客户端自动适配 `additional_headers` / `extra_headers` 两种参数名。
