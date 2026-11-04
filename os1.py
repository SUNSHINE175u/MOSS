#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
MOSS-Live 实时交互 WebSocket 客户端

协议要点（对应文档）：
  · 端点: wss://api.mosi.cn/v1/realtime?model=moss-live-1.0
  · 鉴权: 握手时 Authorization: Bearer <API Key>（只在服务端使用）
  · 二进制 tagged-v1 协议:
        0x00 + PCM S16LE   (上行音频 16kHz mono，实时速率持续发送)
        0x01 + JPEG        (摄像头帧)
        0x02 + JPEG        (屏幕帧)
  · 下行音频: 48kHz mono PCM S16LE，需按顺序播放并逐块确认
"""

import asyncio
import base64
import inspect
import json
import os
import queue
import sys
import threading
from dataclasses import dataclass
from typing import Optional

import numpy as np
import sounddevice as sd
import websockets
from dotenv import load_dotenv

try:
    import cv2
except ImportError:  # 画面可选
    cv2 = None


# ------------------------------------------------------------------ 配置
WS_URL = "wss://api.mosi.cn/v1/realtime?model=moss-live-1.0"

AUDIO_IN_RATE = 16000          # 上行采样率
AUDIO_OUT_RATE = 48000         # 下行采样率
AUDIO_CHANNELS = 1
MIC_FRAME_MS = 20
MIC_FRAME_SAMPLES = AUDIO_IN_RATE * MIC_FRAME_MS // 1000   # 320

VIDEO_FPS = 5
VIDEO_QUALITY = 80
VIDEO_SOURCE = os.environ.get("MOSS_VISION", "camera")     # camera / screen / none

TAG_AUDIO = 0x00
TAG_CAMERA = 0x01
TAG_SCREEN = 0x02

# 兼容不同版本的 websockets 库
try:
    _PARAMS = inspect.signature(websockets.connect).parameters
    _HEADER_KW = "additional_headers" if "additional_headers" in _PARAMS else "extra_headers"
except (TypeError, ValueError):
    _HEADER_KW = "extra_headers"


# ------------------------------------------------------------------ 数据结构
@dataclass
class AudioChunk:
    """一个下行音频块（已解码为 PCM）"""
    chunk_id: str
    run_id: str
    turn_id: str
    pcm: bytes

    @property
    def key(self) -> tuple:
        return (self.run_id, self.turn_id)


@dataclass
class TurnState:
    """一轮回答的播放状态"""
    run_id: str
    turn_id: str
    pending: int = 0            # 已入队但尚未播完的块数
    audio_done: bool = False    # 是否已收到 response.audio.done
    completed_sent: bool = False
    stopped: bool = False

    @property
    def key(self) -> tuple:
        return (self.run_id, self.turn_id)


# ------------------------------------------------------------------ 播放器
class AudioPlayer:
    """
    顺序播放下行 PCM，块实际播完后回调事件循环发 playback.chunk.completed。
    播放线程与 asyncio 事件循环通过 run_coroutine_threadsafe 通信。
    """

    def __init__(self, loop, on_chunk_played, on_stopped,
                 sample_rate: int = AUDIO_OUT_RATE):
        self._loop = loop
        self._on_chunk_played = on_chunk_played   # async def (chunk)
        self._on_stopped = on_stopped             # async def (chunk, played_ms)
        self._sample_rate = sample_rate

        self._q: "queue.Queue[Optional[AudioChunk]]" = queue.Queue()
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._playing: Optional[AudioChunk] = None
        self._played_frames = 0
        self._skip_key: Optional[tuple] = None

        self._thread = threading.Thread(target=self._run, daemon=True, name="moss-player")

    # --------------------------- 对外接口
    def start(self) -> None:
        self._thread.start()

    def enqueue(self, chunk: AudioChunk) -> None:
        self._q.put(chunk)

    def stop_turn(self, run_id: str, turn_id: str) -> None:
        """收到 response.audio.stop / response.interrupted"""
        self._skip_key = (run_id, turn_id)
        self._stop.set()

    def shutdown(self) -> None:
        self._stop.set()
        self._q.put(None)

    # --------------------------- 播放线程
    def _run(self) -> None:
        sub = max(1, self._sample_rate // 100)   # 10ms 粒度，便于中途停止
        try:
            with sd.OutputStream(samplerate=self._sample_rate,
                                 channels=1, dtype="int16",
                                 latency="low") as stream:
                while True:
                    chunk = self._q.get()
                    if chunk is None:
                        break
                    # 已被 stop 的轮次：直接丢弃后续块
                    if self._skip_key is not None and chunk.key == self._skip_key:
                        continue

                    self._stop.clear()
                    samples = np.frombuffer(chunk.pcm, dtype=np.int16)
                    pos = 0
                    interrupted = False

                    with self._lock:
                        self._playing = chunk
                        self._played_frames = 0

                    while pos < len(samples):
                        if self._stop.is_set():
                            interrupted = True
                            break
                        n = min(sub, len(samples) - pos)
                        stream.write(samples[pos:pos + n])
                        pos += n
                        with self._lock:
                            self._played_frames = pos

                    with self._lock:
                        self._playing = None

                    if interrupted:
                        played_ms = int(pos * 1000 / self._sample_rate)
                        asyncio.run_coroutine_threadsafe(
                            self._on_stopped(chunk, played_ms), self._loop)
                    else:
                        asyncio.run_coroutine_threadsafe(
                            self._on_chunk_played(chunk), self._loop)
        except Exception as exc:  # 播放设备异常不应拖垮整个会话
            print(f"[err] 播放线程异常: {exc}", file=sys.stderr)


# ------------------------------------------------------------------ 客户端
class MossLiveClient:

    def __init__(self, api_key: str, url: str = WS_URL):
        self._pending_audio_contexts = []

        self._api_key = api_key
        self._url = url

        self._ws = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._session_id: Optional[str] = None

        self._session_ready = asyncio.Event()
        self._session_updated = asyncio.Event()
        self._closing = asyncio.Event()

        self._turns: dict = {}
        self._audio_context: dict = {}
        self._player: Optional[AudioPlayer] = None
        self._tasks: list = []
        self._mic_q: "queue.Queue[Optional[bytes]]" = queue.Queue(maxsize=100)

    # ---------------------------------------------------------------- 生命周期
    async def run(self) -> None:
        self._loop = asyncio.get_running_loop()

        self._ws = await websockets.connect(
            self._url,
            **{_HEADER_KW: {"Authorization": f"Bearer {self._api_key}"},
               "max_size": None},
        )
        print("[ok] WebSocket 已连接")

        self._player = AudioPlayer(
            self._loop, self._on_chunk_played, self._on_playback_stopped)
        self._player.start()

        recv_task = asyncio.create_task(self._receive_loop())

        try:
            await self._bootstrap()
            print("[ok] 对话已开始，按 Ctrl+C 结束")
            await self._closing.wait()
        except asyncio.CancelledError:
            pass
        finally:
            await self._shutdown(recv_task)

    async def _shutdown(self, recv_task: asyncio.Task) -> None:
        self._closing.set()

        for t in self._tasks:
            t.cancel()
        self._mic_q.put_nowait(None)

        # 停止媒体
        try:
            await self._send({"action": "video.state",
                              "source": VIDEO_SOURCE, "enabled": False})
            await self._send({"action": "mic_state", "enabled": False})
        except Exception:
            pass

        if self._player:
            self._player.shutdown()

        if self._ws:
            await self._ws.close()

        recv_task.cancel()
        print("[ok] 会话已结束")

    # ---------------------------------------------------------------- 启动流程
    async def _bootstrap(self) -> None:
        # ① 附加会话
        await self._send({"action": "attach_session"})
        await asyncio.wait_for(self._session_ready.wait(), timeout=15)

        # ② 配置人设与业务规则
        await self._send({
            "action": "session.update",
            "session": {
                "persona": {
                    "name": "小安",
                    "aliases": ["安安"],
                    "prompt": "你是友好的助手小安，语气温和、简洁。",
                },
                "instructions": "请用一句简短的中文回答。",
            },
        })
        await asyncio.wait_for(self._session_updated.wait(), timeout=15)

        # ③ 启用输入（顺序与文档一致）
        await self._send({"action": "mic_state", "enabled": True})
        await self._send({"action": "media.mode", "binary_protocol": "tagged-v1"})
        if VIDEO_SOURCE != "none":
            await self._send({"action": "video.state",
                              "source": VIDEO_SOURCE, "enabled": True})
            await self._send({"action": "video.stream_focus",
                              "source": VIDEO_SOURCE})

        # ④ 启动采集
        self._tasks.append(asyncio.create_task(self._mic_loop()))
        if VIDEO_SOURCE != "none":
            self._tasks.append(asyncio.create_task(self._video_loop()))

    # ---------------------------------------------------------------- 发送
    async def _send(self, payload: dict) -> None:
        ws = self._ws
        if ws is None:
            return
        try:
            await ws.send(json.dumps(payload, ensure_ascii=False))
        except websockets.ConnectionClosed:
            self._closing.set()

    async def _send_binary(self, payload: bytes) -> None:
        ws = self._ws
        if ws is None:
            return
        try:
            await ws.send(payload)
        except websockets.ConnectionClosed:
            self._closing.set()

    # ---------------------------------------------------------------- 麦克风
    async def _mic_loop(self) -> None:
        loop = asyncio.get_running_loop()

        def callback(indata, frames, time_info, status):
            if status:
                print(f"[mic] {status}", file=sys.stderr)
            try:
                self._mic_q.put_nowait(bytes(indata))
            except queue.Full:
                pass  # 丢弃，保持实时性

        try:
            with sd.RawInputStream(
                samplerate=AUDIO_IN_RATE,
                channels=AUDIO_CHANNELS,
                dtype="int16",
                blocksize=MIC_FRAME_SAMPLES,
                callback=callback,
            ):
                while not self._closing.is_set():
                    data = await loop.run_in_executor(None, self._mic_q.get)
                    if data is None:
                        break
                    # 每条音频前加 0x00
                    await self._send_binary(bytes([TAG_AUDIO]) + data)
        except Exception as exc:
            print(f"[err] 麦克风采集异常: {exc}", file=sys.stderr)

    # ---------------------------------------------------------------- 视频
    async def _video_loop(self) -> None:
        if cv2 is None:
            print("[warn] 未安装 opencv-python，跳过画面采集", file=sys.stderr)
            return

        tag = TAG_CAMERA if VIDEO_SOURCE == "camera" else TAG_SCREEN
        cap = self._open_video()
        if cap is None:
            return

        interval = 1.0 / VIDEO_FPS
        loop = asyncio.get_running_loop()
        try:
            while not self._closing.is_set():
                ok, frame = await loop.run_in_executor(None, cap.read)
                if not ok or frame is None:
                    await asyncio.sleep(0.05)
                    continue

                ok, buf = cv2.imencode(
                    ".jpg", frame,
                    [int(cv2.IMWRITE_JPEG_QUALITY), VIDEO_QUALITY])
                if ok:
                    await self._send_binary(bytes([tag]) + buf.tobytes())
                await asyncio.sleep(interval)
        finally:
            cap.release()

    def _open_video(self):
        """返回带 read()/release() 的对象；摄像头用 cv2，屏幕用 mss。"""
        if VIDEO_SOURCE == "camera":
            cap = cv2.VideoCapture(0)
            if not cap.isOpened():
                print("[err] 无法打开摄像头", file=sys.stderr)
                return None
            return cap

        # 屏幕共享
        try:
            import mss
        except ImportError:
            print("[warn] 屏幕共享需要 mss：pip install mss", file=sys.stderr)
            return None

        class _ScreenGrabber:
            def __init__(self):
                self._sct = mss.mss()
                self._mon = self._sct.monitors[1]

            def read(self):
                img = np.array(self._sct.grab(self._mon))          # BGRA
                return True, cv2.cvtColor(img, cv2.COLOR_BGRA2BGR)

            def release(self):
                self._sct.close()

        return _ScreenGrabber()

    # ---------------------------------------------------------------- 接收
    async def _receive_loop(self) -> None:
        try:
            async for message in self._ws:
                if isinstance(message, bytes):
                    # 目前音频以 JSON 事件下发；二进制保留给未来扩展
                    if self._pending_audio_contexts:
                        meta = self._pending_audio_contexts.pop(0)
                        await self._handle_binary_audio(meta, message)
                    else:
                        print(f"[warn] 收到未匹配的二进制帧 {len(message)}B", file=sys.stderr)
                    continue
                try:
                    event = json.loads(message)
                except json.JSONDecodeError:
                    print(f"[warn] 无法解析: {message[:200]}", file=sys.stderr)
                    continue
                await self._handle_event(event)
        except websockets.ConnectionClosed:
            print("[info] 连接已关闭")
        except asyncio.CancelledError:
            pass
        finally:
            self._closing.set()

    async def _handle_event(self, event: dict) -> None:
        print(f"[recv] {json.dumps(event, ensure_ascii=False)}")
        etype = event.get("type") or event.get("event") or event.get("action") or ""
        data = event.get("data") or {}

        if etype == "session_attached":
            self._session_id = data.get("session_id") or event.get("session_id")
            print(f"[ok] session_attached  session_id={self._session_id}")
            self._session_ready.set()

        elif etype == "session.updated":
            err = data.get("error") or ""
            if err:
                print(f"[err] session.update 失败: {err}", file=sys.stderr)
                self._closing.set()
                return
            print("[ok] session.updated（配置成功）")
            self._session_updated.set()

        elif etype == "input.transcript.done":
            print(f"[用户] {self._text_of(data)}")

        elif etype == "output.transcript.done":
            print(f"[助手] {self._text_of(data)}")

        elif etype == "response.audio.context":
            self._audio_context = data
            self._pending_audio_contexts.append(data)

        elif etype in ("response.audio.delta", "response.audio.chunk"):
            await self._handle_audio(data)

        elif etype == "response.audio.done":
            key = self._key_of(data)
            self._turn(key).audio_done = True
            await self._maybe_complete(key)

        elif etype == "response.audio.stop":
            key = self._key_of(data)
            self._turn(key).stopped = True
            if self._player:
                self._player.stop_turn(*key)

        elif etype == "response.interrupted":
            key = self._key_of(data)
            self._turn(key).stopped = True
            if self._player:
                self._player.stop_turn(*key)

        elif etype == "response.ended":
            status = data.get("status")
            print(f"[info] 本轮结束 status={status}")

        elif etype in ("error", "session.error") or event.get("error"):
            print(f"[err] {json.dumps(event, ensure_ascii=False)}", file=sys.stderr)

    # ---------------------------------------------------------------- 音频处理
    async def _handle_audio(self, data: dict) -> None:
        raw = data.get("audio") or data.get("delta") or data.get("data")
        if not raw:
            return

        pcm = base64.b64decode(raw)
        key = self._key_of(data)
        turn = self._turn(key)
        if turn.stopped:
            return

        turn.pending += 1
        self._player.enqueue(AudioChunk(
            chunk_id=str(data.get("chunk_id", "")),
            run_id=key[0],
            turn_id=key[1],
            pcm=pcm,
        ))
    async def _handle_binary_audio(self, meta: dict, pcm: bytes) -> None:
        """处理直接下发的二进制 PCM 音频"""
        key = (str(meta.get("run_id", "")), str(meta.get("turn_id", "")))
        turn = self._turn(key)
        if turn.stopped:
            return

        turn.pending += 1
        self._player.enqueue(AudioChunk(
            chunk_id=str(meta.get("chunk_id", "")),
            run_id=key[0],
            turn_id=key[1],
            pcm=pcm,
        ))
        # print(f"[debug] 播放队列 +1: {meta.get('chunk_id')}")  # 需要调试可以解开注释



    async def _on_chunk_played(self, chunk: AudioChunk) -> None:
        """由播放线程回调：某块已实际播完"""
        await self._send({
            "action": "playback.chunk.completed",
            "chunk_id": chunk.chunk_id,
            "run_id": chunk.run_id,
            "turn_id": chunk.turn_id,
        })
        turn = self._turns.get(chunk.key)
        if turn:
            turn.pending = max(0, turn.pending - 1)
        await self._maybe_complete(chunk.key)

    async def _on_playback_stopped(self, chunk: AudioChunk, played_ms: int) -> None:
        """由播放线程回调：播放被打断，回传已播放时长"""
        turn = self._turns.get(chunk.key)
        if turn:
            turn.stopped = True
        await self._send({
            "action": "playback.stopped",
            "run_id": chunk.run_id,
            "turn_id": chunk.turn_id,
            "played_audio_ms": played_ms,
        })

    async def _maybe_complete(self, key: tuple) -> None:
        """response.audio.done 已到 且 本轮全部块播完 → playback.completed"""
        turn = self._turns.get(key)
        if not turn or turn.completed_sent or turn.stopped:
            return
        if turn.audio_done and turn.pending == 0:
            turn.completed_sent = True
            await self._send({
                "action": "playback.completed",
                "run_id": turn.run_id,
                "turn_id": turn.turn_id,
            })

    # ---------------------------------------------------------------- 工具
    def _turn(self, key: tuple) -> TurnState:
        turn = self._turns.get(key)
        if turn is None:
            turn = TurnState(run_id=key[0], turn_id=key[1])
            self._turns[key] = turn
        return turn

    def _key_of(self, data: dict) -> tuple:
        ctx = self._audio_context or {}
        run_id = str(data.get("run_id") or ctx.get("run_id") or "")
        turn_id = str(data.get("turn_id") or ctx.get("turn_id") or "")
        return run_id, turn_id

    @staticmethod
    def _text_of(data: dict) -> str:
        return str(data.get("text") or data.get("transcript") or "")


# ------------------------------------------------------------------ 入口
async def main() -> None:
    load_dotenv()
    api_key = os.environ.get("MOSS_API_KEY")
    print(f"[debug] API Key 前 8 位: {api_key[:8] if api_key else 'None'}")
    if not api_key:
        sys.exit("请先设置环境变量 MOSS_API_KEY")

    client = MossLiveClient(api_key)
    try:
        await client.run()
    except asyncio.CancelledError:
        pass


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n已退出")