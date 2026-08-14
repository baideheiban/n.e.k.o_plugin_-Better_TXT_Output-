# -*- coding: utf-8 -*-
"""更好的文本输出（Better_TXT_Output）插件。

作为"页岩核心（Shale_Core_Lib）"的第一个加工处理器：
- 向页岩核心注册动作/心理/语气分隔符剥离规则与空白防护；
- 显示层加工由页岩核心中继执行（按注册顺序）；
- 本插件保留：约定注入（启动/活动监视/首条消息）、观察统计、开关状态。

约定符号（硬编码，官方约定格式更新时改这里）：
    动作    （…）   全角圆括号
    心理    「…」   直角引号
    语气    【…】   方头括号
"""

import time
import re
import json
import asyncio
import hashlib
import urllib.parse
import urllib.request

from plugin.sdk.plugin import (
    NekoPluginBase,
    neko_plugin,
    plugin_entry,
    lifecycle,
    message,
    timer_interval,
    Ok,
    Err,
    SdkError,
)

# 页岩核心插件 ID（加工层宿主）
CORE_LIB_PLUGIN_ID = "Shale_Core_Lib"

# 自动重注入防抖：仅阻止同一瞬间的连发注入
MIN_REINJECT_SECONDS = 8

# ============================================================
# 硬编码约定（改这里 = 更新约定格式）
# ============================================================

MARK_CONVENTIONS = {
    "action": {
        "label": "动作",
        "open": "（",
        "close": "）",
        "symbol": "（…）",
        "hint": "肢体动作、神态、舞台行为",
        "example": "（她轻轻歪了歪头）",
    },
    "thought": {
        "label": "心理活动",
        "open": "「",
        "close": "」",
        "symbol": "「…」",
        "hint": "内心独白、潜台词",
        "example": "「他今天好像不太开心」",
    },
    "tone": {
        "label": "语气",
        "open": "【",
        "close": "】",
        "symbol": "【…】",
        "hint": "语气 / 语调指示",
        "example": "【轻声地】、【温柔地】",
    },
}

CONVENTION_PROMPT = (
    "【文本输出格式约定（Better_TXT_Output）】\n"
    "为让表演更生动，请在你的回复中按以下规则使用标记（系统会按约定处理这些标记）。\n"
    "\n"
    "一、标记规则：\n"
    "  1. 心理活动（内心独白、潜台词）：用直角引号「」括起 —— 每轮回复请至少包含一处！\n"
    "     示例：「他今天好像不太开心」\n"
    "  2. 动作（肢体动作、神态、舞台行为）：用全角圆括号（）括起 —— 有表演需要时使用\n"
    "     示例：（她轻轻歪了歪头）\n"
    "  3. 语气指示词：用方头括号【】括起 —— 可选，用了必须是短小指示词（2~6 个字）\n"
    "     示例：【温柔地】【低声地】\n"
    "\n"
    "二、输出节奏建议：\n"
    "  - 每轮至少用一处「」表达角色心理活动，让内心更鲜活；\n"
    "  - 动作在角色有具体行为时用（）补充；\n"
    "  - 语气词【】按需使用，可不用；不要每句都加标记。\n"
    "\n"
    "三、完整示范：\n"
    "  （她轻轻歪了歪头）「他今天好像不太开心」欢迎回来，主人。\n"
    "\n"
    "四、注意事项：\n"
    "  1. 标记必须严格成对闭合，正文与标记间不加多余空格。\n"
    "  2. 正常引用他人话语请使用 “ ” 弯引号，不要使用「」代替引号。\n"
    "  3. 单条回复的标记通常不超过 3 处。\n"
    "  4. 标记内容是表演的一部分，请放心使用来丰富演出效果。"
)

# ============================================================
# 剥离引擎（本地测试 / 兜底用；显示层加工由页岩核心执行）
# ============================================================

_MARK_PATTERNS = (
    ("action", re.compile(r"（(?:[^（）]|（[^（）]*）)*）")),
    ("thought", re.compile(r"「(?:[^「」]|「[^「」]*」)*」")),
    ("tone", re.compile(r"【(?:[^【】]|【[^【】]*】)*】")),
    ("star", re.compile(r"(?<!\*)\*([^*\n]+?)\*(?!\*)")),
)

_LONE_MARK_CHARS = re.compile(r"[（）「」【】]")


def strip_marks(text, strip_actions=True, strip_thought=True, strip_tone=True):
    """剥离标记文本，返回 {text, counts, leftover, stripped}。"""
    if not isinstance(text, str) or not text:
        return {
            "text": text if isinstance(text, str) else "",
            "counts": {kind: 0 for kind, _ in _MARK_PATTERNS},
            "leftover": 0,
            "stripped": False,
        }
    counts = {kind: 0 for kind, _ in _MARK_PATTERNS}
    stripped = text
    for kind, pattern in _MARK_PATTERNS:
        if kind == "action" and not strip_actions:
            continue
        if kind == "thought" and not strip_thought:
            continue
        if kind == "tone" and not strip_tone:
            continue
        if kind == "star" and not strip_actions:
            continue
        def _replace(match, _kind=kind):
            counts[_kind] += 1
            return ""
        stripped = pattern.sub(_replace, stripped)
    leftover = len(_LONE_MARK_CHARS.findall(stripped))
    return {
        "text": stripped,
        "counts": counts,
        "leftover": leftover,
        "stripped": stripped != text,
    }


# ============================================================
# 插件本体
# ============================================================

@neko_plugin
class BetterTxtOutputPlugin(NekoPluginBase):
    """更好的文本输出：约定注入 + 页岩核心处理器。"""

    def __init__(self, ctx):
        super().__init__(ctx)
        self._started_at = time.time()
        self._stats = {
            "observed_messages": 0,
            "observed_replies": 0,
            "marked_replies": 0,
            "injections": 0,
            "strips": 0,
        }
        self._injected_at = None
        self._injected_this_run = False
        self._last_inject_attempt = None
        self._last_user_ts = None
        self._baseline_ready = False
        self._last_activity_sig = None
        self._activity_baseline_done = False
        self._last_sig_check = None
        self._last_sample = []
        self._strip_action = True
        self._strip_thought = True
        self._strip_tone = True
        self._registered_to_core = False

    # ---- 状态持久化 ----

    def _state_file(self):
        return self.data_path("state.json")

    def _load_state(self):
        try:
            state_file = self._state_file()
            if state_file.exists():
                data = json.loads(state_file.read_text(encoding="utf-8-sig"))
                self._injected_at = data.get("injected_at")
                # 旧版本单开关 strip_actions 迁移：开启=三种全开，关闭=三种全关
                if "strip_actions" in data:
                    legacy = bool(data.get("strip_actions", True))
                    self._strip_action = self._strip_thought = self._strip_tone = legacy
                if "strip_action" in data:
                    self._strip_action = bool(data.get("strip_action", True))
                if "strip_thought" in data:
                    self._strip_thought = bool(data.get("strip_thought", True))
                if "strip_tone" in data:
                    self._strip_tone = bool(data.get("strip_tone", True))
        except Exception:
            pass

    def _save_state(self):
        try:
            state_file = self._state_file()
            state_file.parent.mkdir(parents=True, exist_ok=True)
            state_file.write_text(json.dumps({
                "injected_at": self._injected_at,
                "strip_action": self._strip_action,
                "strip_thought": self._strip_thought,
                "strip_tone": self._strip_tone,
            }, ensure_ascii=False, indent=2), encoding="utf-8")
        except Exception:
            pass

    # ---- 页岩核心注册 ----

    def _http_call_entry(self, target_plugin: str, entry_id: str, args: dict, timeout: float = 20.0):
        """通过宿主 HTTP API（/runs）调用其他插件入口。

        宿主插件进程间 ZMQ 响应通道存在顺序 bug（先启动者对后启动者的
        调用响应永远超时），HTTP 走 host→插件通道，稳定可靠。
        """
        base = "http://127.0.0.1:48916"
        req = urllib.request.Request(
            base + "/runs",
            data=json.dumps({
                "plugin_id": target_plugin,
                "entry_id": entry_id,
                "args": args or {},
            }).encode("utf-8"),
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            created = json.loads(resp.read().decode("utf-8"))
        run_id = created.get("run_id") or created.get("id")
        if not run_id:
            raise RuntimeError(f"创建任务失败: {created}")

        deadline = time.time() + timeout
        while time.time() < deadline:
            req = urllib.request.Request(
                base + f"/runs/{run_id}",
                headers={"Accept": "application/json"},
            )
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                run_record = json.loads(resp.read().decode("utf-8"))
            status = run_record.get("status")
            if status == "succeeded":
                req = urllib.request.Request(
                    base + f"/runs/{run_id}/export",
                    headers={"Accept": "application/json"},
                )
                with urllib.request.urlopen(req, timeout=timeout) as resp:
                    export = json.loads(resp.read().decode("utf-8"))
                items = export.get("items") or []
                for item in items:
                    payload = (item or {}).get("json") or {}
                    if payload.get("success") is False or payload.get("error"):
                        raise RuntimeError(str(payload.get("error") or payload.get("message") or "插件调用失败"))
                    if "data" in payload:
                        return payload.get("data")
                return {}
            if status in ("failed", "canceled", "timeout"):
                raise RuntimeError(str(run_record.get("error") or run_record.get("message") or status))
            time.sleep(0.3)
        raise TimeoutError("插件调用超时")

    def _build_rules(self):
        return [
            {"open": "（", "close": "）", "active": self._strip_action},
            {"open": "「", "close": "」", "active": self._strip_thought},
            {"open": "【", "close": "】", "active": self._strip_tone},
        ]

    async def _register_to_core(self):
        """向页岩核心注册本插件规则（幂等）。

        优先用 SDK 跨插件调用；响应超时（宿主顺序 bug）时回退到 HTTP /runs，
        再以 HTTP 轮询 list_processors 确认规则已生效。
        """
        try:
            result = await self.plugins.call_entry(
                f"{CORE_LIB_PLUGIN_ID}:register_processor",
                {
                    "plugin_id": "Better_TXT_Output",
                    "name": "更好的文本输出",
                    "strip_rules": self._build_rules(),
                    "blank_guard": True,
                },
            )
            self.logger.info(
                "注册返回: type={} value={}",
                type(result).__name__,
                repr(result)[:300],
            )
            ok = False
            if isinstance(result, Ok):
                ok = True
            elif isinstance(result, dict):
                ok = bool(result.get("success", result.get("ok", False)))
            if ok:
                if not self._registered_to_core:
                    self._registered_to_core = True
                    self.logger.info("已向页岩核心注册处理器")
                return True
            self.logger.warning("注册未被接受: type={}", type(result).__name__)
        except Exception as exc:
            self.logger.warning("向页岩核心注册失败: {} | {}", type(exc).__name__, exc)

        # 兜底 1：HTTP /runs 直接注册（绕开跨插件 ZMQ 响应通道）
        try:
            data = await asyncio.to_thread(
                self._http_call_entry,
                CORE_LIB_PLUGIN_ID,
                "register_processor",
                {
                    "plugin_id": "Better_TXT_Output",
                    "name": "更好的文本输出",
                    "strip_rules": self._build_rules(),
                    "blank_guard": True,
                },
            )
            if isinstance(data, dict) and data.get("ok"):
                if not self._registered_to_core:
                    self._registered_to_core = True
                    self.logger.info("已通过 HTTP 向页岩核心注册处理器")
                return True
        except Exception as exc:
            self.logger.warning("HTTP 注册失败: {}", exc)

        # 兜底 2：HTTP 轮询确认规则已在处理器列表
        try:
            data = await asyncio.to_thread(
                self._http_call_entry,
                CORE_LIB_PLUGIN_ID,
                "list_processors",
                {},
            )
            processors = data.get("processors") if isinstance(data, dict) else None
            if any(
                isinstance(p, dict) and p.get("plugin_id") == "Better_TXT_Output"
                for p in (processors or [])
            ):
                if not self._registered_to_core:
                    self._registered_to_core = True
                    self.logger.info("HTTP 轮询确认已注册到页岩核心")
                return True
        except Exception as exc:
            self.logger.warning("HTTP 轮询确认失败: {}", exc)
        return False

    async def _unregister_from_core(self):
        try:
            await self.plugins.call_entry(
                f"{CORE_LIB_PLUGIN_ID}:unregister_processor",
                {"plugin_id": "Better_TXT_Output"},
            )
        except Exception:
            pass

    # ---- 生命周期 ----

    async def _wait_core_ready(self, timeout: float = 15.0) -> bool:
        """阻塞等待页岩核心就绪（存在且中继运行），超时返回 False。

        低频轮询避免对未就绪目标的高频失败调用破坏跨插件路由。
        """
        deadline = time.time() + timeout
        interval = 1.0
        while time.time() < deadline:
            try:
                exists = await self.plugins.exists(CORE_LIB_PLUGIN_ID)
                if isinstance(exists, Ok) and exists.value:
                    result = await self.plugins.call_entry(
                        f"{CORE_LIB_PLUGIN_ID}:status"
                    )
                    if isinstance(result, Ok):
                        payload = result.value
                        if isinstance(payload, dict) and payload.get("relay_running"):
                            return True
            except Exception:
                pass
            await asyncio.sleep(interval)
        return False

    @lifecycle(id="startup")
    async def on_startup(self, **_):
        self.logger.info("更好的文本输出插件启动")
        self._load_state()

        # 启动时无条件注入一次：read 消息不可见且幂等
        await self._inject_conventions(force=True)

        # 阻塞等待页岩核心就绪后再注册（前置依赖启动完成）
        ready = await self._wait_core_ready(timeout=15.0)
        if ready:
            self.logger.info("页岩核心已就绪，立即注册处理器")
            await self._register_to_core()
        else:
            self.logger.info("页岩核心未就绪，交给 register_retry 定时器兜底")
            await self._register_to_core()

        self.report_status({
            "status": "ready",
            "message": "更好的文本输出已就绪",
        })
        return Ok({"status": "ready"})

    @lifecycle(id="shutdown")
    async def on_shutdown(self, **_):
        await self._unregister_from_core()
        return Ok({"status": "stopped"})

    @timer_interval(id="register_retry", seconds=20, auto_start=True)
    async def register_retry(self, **_):
        """页岩核心不可用时自动重试注册。"""
        if self._registered_to_core:
            return Ok({"handled": True})
        self.logger.info("register_retry 触发")
        await self._register_to_core()
        return Ok({"handled": True})

    @plugin_entry(id="on_core_ready", name="页岩核心就绪通知",
                  description="由页岩核心在中继就绪后调用：收到即立即注册处理器")
    async def on_core_ready(self, core_ready: bool = True, **_):
        if not core_ready:
            return Ok({"ok": True, "registered": self._registered_to_core})
        if not self._registered_to_core:
            self.logger.info("收到页岩核心就绪通知，立即注册")
            await self._register_to_core()
        return Ok({"ok": True, "registered": self._registered_to_core})

    # ---- 消息观察 ----

    @timer_interval(id="poll_user_context", seconds=5, auto_start=True)
    async def poll_user_context(self, **_):
        try:
            records = await asyncio.to_thread(
                self.bus.memory.get, bucket_id="default", limit=50, timeout=3.0
            )
        except Exception:
            return Ok({"handled": True})

        newest_ts = None
        saw_new = False
        for record in records:
            rec = record.dump() if hasattr(record, "dump") else dict(record)
            inner = rec.get("value") if isinstance(rec.get("value"), dict) else rec
            raw = inner.get("raw") if isinstance(inner.get("raw"), dict) else {}
            ts = raw.get("_ts") or inner.get("timestamp")
            content = raw.get("content") or inner.get("content")
            if not isinstance(content, str) or not content:
                continue
            try:
                ts_f = float(ts)
            except (TypeError, ValueError):
                ts_f = None
            if ts_f is not None and (newest_ts is None or ts_f > newest_ts):
                newest_ts = ts_f

            if not self._baseline_ready:
                continue
            if ts_f is not None and self._last_user_ts is not None and ts_f <= self._last_user_ts:
                continue
            saw_new = True

            self._stats["observed_messages"] += 1
            self._last_sample = (self._last_sample + [{
                "ts": ts_f or time.time(),
                "preview": content[:80],
            }])[-10:]

            if not self._injected_this_run:
                now = time.time()
                if self._last_inject_attempt is None or (now - self._last_inject_attempt) > 30:
                    self._last_inject_attempt = now
                    try:
                        result = await self._inject_conventions(force=True)
                        if isinstance(result, Ok) and result.value.get("injected"):
                            self._injected_this_run = True
                            self.logger.info("已在新会话首条消息后注入格式约定")
                    except Exception as exc:
                        self.logger.warning("首次消息注入约定失败: {}", exc)

        if not self._baseline_ready:
            self._baseline_ready = True
            if newest_ts is not None:
                self._last_user_ts = newest_ts
            else:
                self._last_user_ts = None
        elif newest_ts is not None:
            self._last_user_ts = newest_ts

        # 活动监视（懒刷新）：仅在有新消息活动时，每 30 秒比对一次会话指纹，
        # 变化则重新注入约定——避免每 15 秒无条件 HTTP 轮询
        if saw_new and self._injected_this_run:
            now = time.time()
            if self._last_sig_check is None or (now - self._last_sig_check) > 30:
                self._last_sig_check = now
                try:
                    sig = await asyncio.to_thread(self._collect_activity_signature, 3.0)
                except Exception:
                    sig = None
                if sig:
                    if not self._activity_baseline_done:
                        self._activity_baseline_done = True
                        self._last_activity_sig = sig
                    elif sig != self._last_activity_sig:
                        self._last_activity_sig = sig
                        if self._injected_at and (now - self._injected_at) >= MIN_REINJECT_SECONDS:
                            try:
                                await self._inject_conventions(force=True)
                                self.logger.info("会话指纹变化，重新注入格式约定")
                            except Exception as exc:
                                self.logger.warning("对话活动触发注入失败: {}", exc)
        return Ok({"handled": True})

    def _collect_activity_signature(self, timeout: float) -> str | None:
        try:
            req = urllib.request.Request(
                "http://127.0.0.1:48911/api/memory/recent_files",
                headers={"Accept": "application/json"},
            )
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                data = json.loads(resp.read().decode("utf-8"))
        except Exception:
            return None
        files = data.get("files") if isinstance(data, dict) else None
        if not isinstance(files, list) or not files:
            return None
        parts = []
        for name in files[:5]:
            try:
                req = urllib.request.Request(
                    "http://127.0.0.1:48911/api/memory/recent_file?filename="
                    + urllib.parse.quote(str(name)),
                    headers={"Accept": "application/json"},
                )
                with urllib.request.urlopen(req, timeout=timeout) as resp:
                    fdata = json.loads(resp.read().decode("utf-8"))
                fp = fdata.get("fingerprint") if isinstance(fdata, dict) else None
                parts.append(f"{name}={fp or ''}")
            except Exception:
                continue
        if not parts:
            return None
        digest = hashlib.md5("|".join(parts).encode("utf-8")).hexdigest()
        return f"{len(files)}:{digest}"

    @message(id="observe_chat", source="chat")
    async def observe_chat(self, text: str = "", sender: str = "", **_):
        self._stats["observed_messages"] += 1
        if not isinstance(text, str) or not text:
            return Ok({"handled": True})
        is_reply = str(sender or "").lower() in ("ai", "assistant", "gemini", "neko", "猫娘")
        if not is_reply and "role" in _:
            is_reply = str(_.get("role", "")).lower() in ("ai", "assistant", "gemini")
        if is_reply:
            self._stats["observed_replies"] += 1
            result = strip_marks(text)
            if result["stripped"] or result["leftover"]:
                self._stats["marked_replies"] += 1
        return Ok({"handled": True})

    # ---- 内部工具 ----

    async def _inject_conventions(self, force: bool = False):
        """通过 push_message(read) 注入约定（不可见、模型可读）。"""
        if not force and self._injected_at and (time.time() - self._injected_at) < MIN_REINJECT_SECONDS:
            return Ok({"injected": False, "reason": "recently_injected"})
        try:
            result = self.push_message(
                source="better_txt_output",
                visibility=[],
                ai_behavior="read",
                parts=[{"type": "text", "text": CONVENTION_PROMPT}],
                priority=1,
            )
        except Exception as exc:
            return Err(SdkError(f"push_message 调用失败: {exc}"))
        submitted = False
        reason = None
        if isinstance(result, dict):
            submitted = bool(result.get("submitted", result.get("ok", False)))
            reason = result.get("reason")
        self._stats["injections"] += 1
        if submitted:
            self._injected_at = time.time()
            self._save_state()
        return Ok({"injected": submitted, "reason": reason})

    # ---- 对外入口 ----

    @plugin_entry(id="inject_conventions", name="注入格式约定",
                  description="向当前会话注入动作/心理/语气标记约定（模型可读、界面不可见）")
    async def inject_conventions(self, force: bool = False, **_):
        result = await self._inject_conventions(force=bool(force))
        if isinstance(result, Err):
            return result
        return Ok({
            "success": result.value.get("injected", False),
            "reason": result.value.get("reason"),
            "stats": self._stats,
        })

    @plugin_entry(id="strip_text", name="剥离标记（本地测试）",
                  description="输入文本，用本地引擎返回剥离结果与统计（显示层实际由页岩核心执行）")
    async def strip_text(self, text: str = "", **_):
        self._stats["strips"] += 1
        return Ok(strip_marks(
            text,
            strip_actions=self._strip_action,
            strip_thought=self._strip_thought,
            strip_tone=self._strip_tone,
        ))

    @plugin_entry(id="preview", name="约定预览",
                  description="返回当前硬编码的标记约定与示例")
    async def preview(self, **_):
        sample = (
            "（她轻轻歪了歪头）「他今天好像不太开心」【温柔地】欢迎回来，主人。"
        )
        stripped = strip_marks(
            sample,
            strip_actions=self._strip_action,
            strip_thought=self._strip_thought,
            strip_tone=self._strip_tone,
        )
        return Ok({
            "conventions": MARK_CONVENTIONS,
            "convention_prompt": CONVENTION_PROMPT,
            "sample_raw": sample,
            "sample_stripped": stripped["text"],
            "sample_counts": stripped["counts"],
        })

    @plugin_entry(id="get_status", name="运行状态",
                  description="查看插件运行状态与页岩核心注册情况")
    async def get_status(self, **_):
        return Ok({
            "stats": self._stats,
            "started_at": self._started_at,
            "injected_at": self._injected_at,
            "strip_action": self._strip_action,
            "strip_thought": self._strip_thought,
            "strip_tone": self._strip_tone,
            "registered_to_core": self._registered_to_core,
            "min_reinject_seconds": MIN_REINJECT_SECONDS,
        })

    @plugin_entry(id="set_strip_actions", name="动作裁剪开关（兼容）",
                  description="兼容旧接口：统一控制三种标记的显示层剥离（开=裁剪，关=保留）")
    async def set_strip_actions(self, enabled: bool = True, **_):
        self._strip_action = self._strip_thought = self._strip_tone = bool(enabled)
        self._save_state()
        await self._register_to_core()
        self.logger.info("全部裁剪开关已设置：{}", bool(enabled))
        return Ok({
            "ok": True,
            "strip_action": self._strip_action,
            "strip_thought": self._strip_thought,
            "strip_tone": self._strip_tone,
            "registered_to_core": self._registered_to_core,
        })

    @plugin_entry(id="set_strip", name="裁剪开关（分项）",
                  description="分别控制动作（（…））/心理（「…」）/语气（【…】）的显示层剥离，省略的参数保持原值")
    async def set_strip(self, action: bool = None, thought: bool = None,
                        tone: bool = None, **_):
        if action is not None:
            self._strip_action = bool(action)
        if thought is not None:
            self._strip_thought = bool(thought)
        if tone is not None:
            self._strip_tone = bool(tone)
        self._save_state()
        await self._register_to_core()
        self.logger.info(
            "裁剪开关已设置：动作={} 心理={} 语气={}",
            self._strip_action, self._strip_thought, self._strip_tone,
        )
        return Ok({
            "ok": True,
            "strip_action": self._strip_action,
            "strip_thought": self._strip_thought,
            "strip_tone": self._strip_tone,
            "registered_to_core": self._registered_to_core,
        })
