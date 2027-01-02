#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TeHappy 车载盒子程序（插在车手套箱 USB 口）

职责：
1. 每 60 秒向 TeHappy 服务器上报心跳（版本、CPU 温度、剩余空间、事件数、
   星链状态、网络状态：当前 SSID/默认网关/信号强度/碟子是否可达/热点提示）。
2. 录像盘由 teslausb-lite 以 USB gadget 形式给车使用，车一直在写，盒子不能
   直接挂载录像镜像。本程序用 device-mapper 对 teslausb-lite 的
   snapshot-origin 做一个自己的只读快照（独立的 dm 名 / COW 文件 / 挂载点，
   不碰 teslausb-lite 自己的快照），扫描 TeslaCam 下的 SentryClips /
   SavedClips（新车把录像加密放在 TeslaCam/EncryptedClips/ 里面，
   2026-12-31 在 Sam 的 2027 Model Y 上实测，两个位置都扫），
   把新事件的信息 + 可读的缩略图同步到服务器，然后立刻
   释放快照再上传（缩短快照存活时间）。明文事件（MP4 文件头
   offset 4 为 ftyp）另外上传触发那 1 分钟的前摄像头片段
   （快照内先复制到 /tmp 临时文件，上限 40MB、3MB 分片、
   每轮最多 2 个事件，防占星链）；加密事件只同步信息，
   不传片段。其它摄像头/整段原片不上传。
   快照任何一步失败都只降级为心跳，绝不编造事件、绝不写录像镜像。
3. 星链碟子状态：官方接口是 gRPC，纯标准库读不了，留了
   starlink_status() / starlink_command() 两个函数，之后装 grpc 库再填。
   在填好之前如实报 unknown，绝不编造数字。
4. 手机控制换内容（v1.2.2）；本地配网+授权码（v1.3.1，tehappy_provision）：
   无可用网络或触发文件时开临时热点 TeHappy-Setup，车主在本地页
   输家里/星链/热点密码，密码只存盒子系统连接文件，不经服务器。：心跳响应带 content_tasks（车衣/车牌/
   灯光秀/Boombox/音乐/锁车提示音），可带 vehicle_parked 停车状态。
   在家（network.is_home）：下载、校验（大小/sha256/文件名/扩展名/
   上限）、写内容母版目录，再触发 teslausb-lite rescan，由它短暂
   断盘把内容同步进车载盘（v1.2.0 逻辑不变）。出外连星链
   （dish_reachable）且服务器确认车已停好（vehicle_parked.state
   为 parked 且 updated_at 在 5 分钟内）：rescan 只被 teslausb-lite
   的 home loop 拾取、星链下不会进车载盘，所以直接停
   teslausb-lite 服务、挂载对应内容盘镜像（lightshow/boombox/
   music.img，绝不碰 cam.img）写入并校验 sha256、同步母版与
   content 缓存、卸载、finally 保证服务重启。手机热点
   （hint=hotspot，网关落在热点默认网段）同样在服务器确认
   停好时走这套直接写盘路径；识别不到热点就如实排队不猜。
   行驶/停车状态未知/旧服务器无 vehicle_parked 字段一律排队
   waiting（同一任务同一原因只报一次，原因变了可再报）。下载后
   写盘前复查网络与停车状态时效，变了就停下等待。任一步失败
   恢复旧内容并回报 failed，旧内容保留。

只用 Python 标准库。快照操作需要 root（systemd 服务默认 root 运行）。
"""
import base64
import fcntl
import hashlib
import ipaddress
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

VERSION = "1.6.3"
CAMERA_NAMES = ["front", "back", "left_repeater", "right_repeater",
                "left_pillar", "right_pillar"]
MAX_THUMB_BYTES = 300 * 1024
MAX_FILE_BYTES = 8 * 1024 * 1024
# 明文事件前摄像头触发片段：单片上限 / 分片大小 / 每轮最多传几个
# 事件（防占星链；没传完的下轮补传，state 的 clips 集合防重复）
CLIP_MAX_BYTES = 40 * 1024 * 1024
CLIP_CHUNK_BYTES = 3 * 1024 * 1024
CLIP_MAX_PER_ROUND = 2
# 设备码限流 30 次/分钟（自然分钟窗口）与心跳共用：两个片段
# 分片加事件/心跳可能撞 429，撞到就等到下一分钟再重试同一片。
CLIP_RATE_LIMIT_RETRIES = 3
# 分片全发完但服务器 complete=false（KV 最终一致还没查齐）：
# 隔几秒重发最后一片触发复查，最多复查这么多次。
CLIP_COMPLETE_RECHECKS = 3
CLIP_COMPLETE_WAIT_SEC = 5
# 单轮片段上传时间预算（秒）：心跳已在独立主线程不受影响，
# 预算防一片慢传长期占满星链上行/限流名额；超预算停在本片
# 边界，剩余下轮补传（服务器按 part 覆盖，不丢已传分片语义）。
CLIP_UPLOAD_BUDGET_SEC = 240
# 片段上传失败退避：60→120→240…封顶 900 秒，不整片立刻重传。
CLIP_BACKOFF_BASE_SEC = 60
CLIP_BACKOFF_MAX_SEC = 900
SAFE_FILENAME = re.compile(r"^[A-Za-z0-9._\- ]+$")
LOOP_RE = re.compile(r"^/dev/loop\d+$")

# 本程序自己的快照名字，和 teslausb-lite 的 teslausb-lite-cam /
# teslausb-lite-snap / /run/teslausb-lite/snap 完全分开，互不干扰。
OWN_SNAP_DM = "tehappy-box-snap"

DEFAULT_CONFIG = {
    # TeHappy 服务器地址（不要改）
    "worker_url": "https://tehappy.sam-he1975.workers.dev",
    # 你的授权访问码：和 app 里填的同一个。装机时填，不要发到聊天里。
    "access_code": "在这里填授权访问码",
    # 车载星链 WiFi 名字（盒子连这个上网 + 读碟子）
    "wifi_ssid": "ModelY-Starlink 2.4G",
    # teslausb-lite 的运行目录：里面有 cam.loop（录像镜像的 loop 设备）
    "teslausb_run_dir": "/run/teslausb-lite",
    # teslausb-lite 的 snapshot-origin dm 名（车看到的录像盘）
    "origin_dm": "teslausb-lite-cam",
    # teslausb-lite 自己的快照 dm 名和挂载点：它忙的时候我们跳过本轮扫描
    "upstream_snap_dm": "teslausb-lite-snap",
    "upstream_snap_mount": "/run/teslausb-lite/snap",
    "upstream_work_mount": "/run/teslausb-lite/work",
    # 本程序自己的快照挂载点 / COW 文件 / 锁文件
    "snapshot_mount": "/run/tehappy-pi/snap",
    "snapshot_cow_file": "/var/lib/tehappy-pi/cow",
    "snapshot_cow_size_mb": 512,
    "snapshot_lock_file": "/run/tehappy-pi/scan.lock",
    # 心跳间隔（秒）
    "report_interval_sec": 60,
    # 录像扫描间隔（秒）：快照只在扫描时短暂存在
    "scan_interval_sec": 300,
    # 旧开关（整段原片上传，从未启用）：保留兼容旧 config。
    # 明文事件前摄像头触发那 1 分钟片段自动上传（见文件头），
    # 不受这个开关影响；加密事件不传片段。
    "clip_upload": False,
    # 已同步事件记录文件（防止重复上报）
    "state_file": "/var/lib/tehappy-pi/state.json",
    # 内容母版目录：teslausb-lite 的 CONTENT_REMOTE 指向这里，
    # 手机换内容（车衣/车牌/灯光秀/Boombox/音乐/锁车提示音）
    # 写进这里的子目录，再 rescan 同步到车载盘。旧 config 没有
    # 这一项时用这个默认值，不用改配置。
    "content_dir": "/home/sam/tehappy-content/content",
    # teslausb-lite 的状态目录：换内容后轮询它的 content 缓存
    # 确认同步真的发生了（读不到就如实说等待盒子完成）。
    # 出外停车应用时，内容盘镜像也在这里：
    # lightshow.img / boombox.img / music.img（绝不碰 cam.img）。
    "teslausb_state_dir": "/var/lib/teslausb-lite",
    # teslausb-lite 的 systemd 服务名：出外停车写内容镜像前
    # 先停它（车载盘断开、录像暂停几十秒），写完必重启。
    # 旧 config 没有这一项时用默认值，不用改配置。
    "teslausb_service": "teslausb-lite",
    # 出外停车应用时内容镜像的挂载点（自己的，不碰
    # teslausb-lite 的 snap/work 挂载）。
    "content_mount": "/run/tehappy-pi/content",
}


def log(msg):
    print(f"[tehappy-box] {msg}", flush=True)


def load_config(path):
    """读 config.json，缺的项用默认值补。文件不存在就生成一份模板并报错退出。"""
    p = Path(path)
    if not p.exists():
        # 新盒子不用终端：先生成模板，daemon 照常启动开配网热点，
        # 车主在配网页粘贴授权码+WiFi（v1.3.1）。
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps(DEFAULT_CONFIG, ensure_ascii=False, indent=2),
                     encoding="utf-8")
        os.chmod(p, 0o600)
        data = {}
    else:
        data = json.loads(p.read_text(encoding="utf-8"))
    cfg = dict(DEFAULT_CONFIG)
    cfg.update(data)
    if not cfg.get("access_code") or "在这里填" in str(cfg["access_code"]):
        cfg["access_code"] = ""
    cfg["_config_path"] = str(p)
    return cfg


ACCESS_CODE_RE = re.compile(r"^thd_[A-Za-z0-9_-]{43}$")


def valid_access_code(code):
    return bool(ACCESS_CODE_RE.match(str(code or "")))


# ---------- 服务器通信 ----------

def api_post(cfg, path, payload, timeout=30):
    req = urllib.request.Request(
        cfg["worker_url"].rstrip("/") + path,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json",
                 "X-Access-Code": cfg["access_code"],
                 "User-Agent": f"TeHappyBox/{VERSION}"},
        method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def api_get(cfg, path, timeout=60, max_bytes=None):
    """带设备码 GET 服务器接口，返回解析后的 JSON。

    max_bytes 给定时响应超限直接报错，不把超大响应读进内存
    （自传文件走 base64，12MB 文件约 16MB JSON）。
    """
    req = urllib.request.Request(
        cfg["worker_url"].rstrip("/") + path,
        headers={"X-Access-Code": cfg["access_code"],
                 "User-Agent": f"TeHappyBox/{VERSION}"},
        method="GET")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        if max_bytes is not None:
            raw = resp.read(max_bytes + 1)
            if len(raw) > max_bytes:
                raise ValueError("服务器响应超过大小上限")
        else:
            raw = resp.read()
        return json.loads(raw.decode("utf-8"))


# ---------- 本机状态（真实读取，读不到就是 None） ----------

def list_lightshows(cfg):
    """v1.6.0 盒子母版 LightShow 里成对的灯光秀名（.fseq+同名音频），
    按名字排序上报，app 点选。读不到回空表，不拖垮心跳。"""
    try:
        folder = Path(cfg.get("content_dir")
                      or DEFAULT_CONFIG["content_dir"]) / "LightShow"
        names = {}
        for f in folder.iterdir():
            if not f.is_file():
                continue
            ext = f.suffix.lower()
            if ext in (".fseq", ".mp3", ".wav"):
                names.setdefault(f.stem, set()).add(ext)
        shows = [n for n, exts in names.items()
                 if ".fseq" in exts and exts & {".mp3", ".wav"}]
        return sorted(shows, key=lambda n: n.lower())[:20]
    except OSError:
        return []


def cpu_temp_c():
    try:
        raw = Path("/sys/class/thermal/thermal_zone0/temp").read_text().strip()
        return round(int(raw) / 1000.0, 1)
    except (OSError, ValueError):
        return None


def disk_free_gb(path):
    try:
        return round(shutil.disk_usage(path).free / 1e9, 2)
    except OSError:
        return None


# ---------- 网络状态（真实读取，读不到就是 None/False） ----------
#
# 只上报事实，不在盒子端最终分类 home/hotspot/starlink：服务器结合
# 车主标记做分类。判断星链不靠 SSID 名字（名字能改、能撞名），靠
# 碟子 192.168.100.1:9200 是否真的可达。SSID 只随心跳上报 TeHappy
# 服务器，不发任何第三方。所有读取都有短超时，失败一律降级，
# 绝不能拖垮或长时间阻塞心跳循环。

DISH_HOST = "192.168.100.1"
DISH_PORT = 9200
# iPhone 个人热点默认网关网段 / Android 热点默认网关网段
HOTSPOT_GATEWAY_PREFIXES = ("172.20.10.", "192.168.43.")


def _empty_network():
    return {"ssid": None, "gateway": None, "dish_reachable": False,
            "signal_dbm": None, "hint": None, "is_home": False}


TESLAUSB_CONF = "/etc/teslausb-lite.conf"


def read_home_ssid(path=TESLAUSB_CONF):
    """读 teslausb-lite 配置的 HOME_SSID，只用于本地比对 is_home。

    HOME_SSID 本身不上报。文件读不到/没设/格式怪一律返回 None，
    降级为 is_home=False，绝不报错拖垮心跳。"""
    try:
        text = Path(path).read_text(encoding="utf-8", errors="ignore")
    except OSError:
        return None
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export "):].lstrip()
        key, sep, value = line.partition("=")
        if not sep or key.strip() != "HOME_SSID":
            continue
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        return value.strip() or None
    return None


def _valid_ipv4(value):
    try:
        return str(ipaddress.IPv4Address(str(value).strip()))
    except (ValueError, AttributeError):
        return None


def network_hint(gateway):
    """网关落在手机热点默认网段时给提示，其余不猜、返回 None。"""
    gw = _valid_ipv4(gateway) if gateway else None
    if gw and gw.startswith(HOTSPOT_GATEWAY_PREFIXES):
        return "hotspot"
    return None


def _parse_nmcli_ssid(text):
    """解析 `nmcli -t -f ACTIVE,SSID dev wifi`，返回当前 SSID 或 None。"""
    for line in (text or "").splitlines():
        active, sep, ssid = line.partition(":")
        if not sep or active.strip() != "yes":
            continue
        # nmcli terse 模式把 SSID 里的 : 和 \ 转义成 \: 和 \\
        ssid = ssid.replace("\\:", "\x00").replace("\\\\", "\\") \
                   .replace("\x00", ":").strip()
        return ssid or None
    return None


def _parse_iw_link(text):
    """解析 `iw dev wlan0 link`，返回 (ssid, signal_dbm)，读不到为 None。"""
    ssid, signal = None, None
    for line in (text or "").splitlines():
        line = line.strip()
        if line.startswith("SSID:"):
            ssid = line[len("SSID:"):].strip() or None
        elif line.startswith("signal:"):
            m = re.search(r"(-?\d+)\s*dBm", line)
            if m:
                value = int(m.group(1))
                if -100 <= value <= 0:
                    signal = value
    return ssid, signal


def _parse_ip_route(text):
    """解析 `ip route show default`，返回默认网关或 None。"""
    for line in (text or "").splitlines():
        parts = line.split()
        if parts[:1] == ["default"] and "via" in parts:
            gw = _valid_ipv4(parts[parts.index("via") + 1]) \
                if parts.index("via") + 1 < len(parts) else None
            if gw:
                return gw
    return None


def _gateway_from_proc():
    """从 /proc/net/route 读默认网关（ip 命令不在时的兜底）。"""
    try:
        lines = Path("/proc/net/route").read_text(
            encoding="utf-8", errors="ignore").splitlines()[1:]
    except OSError:
        return None
    for line in lines:
        parts = line.split()
        # Iface Destination Gateway Flags ...，地址是小端十六进制
        if len(parts) >= 3 and parts[1] == "00000000" \
                and parts[2] != "00000000":
            try:
                raw = bytes.fromhex(parts[2])[::-1]
                return _valid_ipv4(".".join(str(b) for b in raw))
            except ValueError:
                return None
    return None


def _signal_from_proc():
    """从 /proc/net/wireless 读信号强度 dBm（iw 不在时的兜底）。"""
    try:
        lines = Path("/proc/net/wireless").read_text(
            encoding="utf-8", errors="ignore").splitlines()
    except OSError:
        return None
    for line in lines:
        if ":" not in line:
            continue
        parts = line.split(":", 1)[1].split()
        # status link level noise ...，level 就是 dBm（带小数点）
        if len(parts) >= 3:
            try:
                value = int(float(parts[2].rstrip(".")))
            except ValueError:
                continue
            if -100 <= value < 0:
                return value
    return None


def _run_cmd(runner, argv, timeout):
    """跑一条系统命令，成功返回 stdout，任何失败返回 None。"""
    try:
        res = runner(argv, timeout)
    except Exception:  # 命令不存在/超时等，降级而不是拖垮心跳
        return None
    if getattr(res, "returncode", 1) != 0:
        return None
    return getattr(res, "stdout", "") or ""


def probe_dish(host=DISH_HOST, port=DISH_PORT, timeout=1.0):
    """TCP 短超时探测星链碟子是否可达。如实返回 True/False。"""
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def read_network(cfg=None, runner=None, dish_probe=None,
                 home_ssid_reader=None):
    """读当前网络状态，返回心跳 network 字段。

    runner(argv, timeout) / dish_probe(host, port, timeout) 可注入
    便于测试。任何一步失败都降级为 None/False，本函数不抛异常。
    SSID 只上报 TeHappy 服务器；无 WiFi 时 ssid=None。
    """
    runner = runner or _default_runner
    dish_probe = dish_probe or probe_dish
    home_ssid_reader = home_ssid_reader or read_home_ssid
    network = _empty_network()
    try:
        # SSID：Raspberry Pi OS 用 NetworkManager，nmcli 大概率在；
        # 不在/读不到再退 iw（iw 同时能给信号强度）。
        out = _run_cmd(runner, ["nmcli", "-t", "-f", "ACTIVE,SSID",
                                "dev", "wifi"], timeout=2)
        network["ssid"] = _parse_nmcli_ssid(out)
        out = _run_cmd(runner, ["iw", "dev", "wlan0", "link"], timeout=2)
        iw_ssid, signal = _parse_iw_link(out)
        if network["ssid"] is None:
            network["ssid"] = iw_ssid
        network["signal_dbm"] = signal if signal is not None \
            else _signal_from_proc()
        # 默认网关：ip route 优先，/proc 兜底
        out = _run_cmd(runner, ["ip", "route", "show", "default"],
                       timeout=2)
        network["gateway"] = _parse_ip_route(out) or _gateway_from_proc()
        network["hint"] = network_hint(network["gateway"])
        # 全自动认家里：当前 SSID 与盒子配置的 HOME_SSID 相同。
        # 只上报布尔，HOME_SSID 本身不出盒子。
        try:
            home_ssid = home_ssid_reader()
        except Exception:
            home_ssid = None
        network["is_home"] = bool(
            network["ssid"] and home_ssid
            and network["ssid"] == home_ssid)
    except Exception:  # 兜底：网络读取绝不能拖垮心跳
        pass
    try:
        network["dish_reachable"] = bool(
            dish_probe(DISH_HOST, DISH_PORT, 1.0))
    except Exception:
        network["dish_reachable"] = False
    return network


# ---------- 星链碟子（之后填 gRPC 实现） ----------

def starlink_status(cfg):
    """
    读碟子状态。碟子在 192.168.100.1:9200，接口是 gRPC
    （SpaceX.API.Device.Device/Handle，get_status 请求），
    纯标准库实现不了。之后装 grpcio 再填。
    在此之前如实报 unknown，不编数字。
    """
    return {"state": "unknown"}


def starlink_command(cfg, command):
    """执行碟子命令 reboot / stow / unstow，同样走 gRPC，待填。返回 (ok, message)。"""
    return False, "星链碟子接口还没接好（等装 gRPC 库）"


# ---------- 录像事件扫描（在只读快照挂载点上） ----------

def folder_timestamp(name):
    """事件文件夹名 2026-12-31_20-52-53 -> ISO 时间；不合格式返回 None。"""
    m = re.match(r"^(\d{4}-\d{2}-\d{2})_(\d{2})-(\d{2})-(\d{2})$", name)
    if not m:
        return None
    return f"{m.group(1)}T{m.group(2)}:{m.group(3)}:{m.group(4)}"


PLAIN_MP4_BOXES = {b"ftyp", b"styp", b"free", b"skip", b"mdat",
                   b"moov", b"wide", b"pnot"}


def _mp4_header(path):
    try:
        with open(path, "rb") as fh:
            return fh.read(16)
    except OSError:
        return b""


def mp4_encryption_state(path):
    """单个 MP4 的加密状态：True=加密容器，False=明文，未知=None。

    明文 MP4 第一个 box 类型在 offset 4（ftyp/styp/free/mdat
    等）；Tesla 加密容器是 eCryptfs 格式，offset 8 与 12 两个
    u32 异或等于 0x3C81B7F5。读不到/太短/两种都不像返回
    None（未知），不能拿单个未知文件就把整个事件判成加密——
    2027-01-02 实测：关加密后的新事件缩略图和地点都能读
    （明文），却被单文件 ftyp 判定标成加密、永远播不了。
    """
    header = _mp4_header(path)
    if len(header) >= 8 and header[4:8] in PLAIN_MP4_BOXES:
        return False
    if len(header) >= 16:
        a = int.from_bytes(header[8:12], "big")
        b = int.from_bytes(header[12:16], "big")
        if a ^ b == 0x3C81B7F5:
            return True
    return None


def mp4_is_encrypted(path):
    """兼容旧调用：只有确认明文才 False，未知按加密（不传坏文件）。"""
    return mp4_encryption_state(path) is not False


def event_is_encrypted(camera_paths, meta_plain=False, thumb_plain=False):
    """事件级判定：任一摄像头文件明文就是明文事件；全部确认
    加密容器才是加密；文件头都未知时看 event.json/thumb.png
    ——加密时这两份用车内钥匙加密、车外读不了，能读出地点/
    原因和真 PNG 就说明这代录像没加密。"""
    states = [mp4_encryption_state(path) for path in camera_paths]
    if any(state is False for state in states):
        return False
    if any(state is True for state in states):
        return True
    if meta_plain and thumb_plain:
        return False
    return True


def _clip_file_timestamp(path):
    """片段文件名 2026-12-17_21-31-00-front.mp4 -> ISO 时间；不合格式 None。"""
    stem = Path(path).stem
    if stem.endswith("-front"):
        stem = stem[:-len("-front")]
    return folder_timestamp(stem)


def select_front_clip(event_dir, event_timestamp):
    """选触发那 1 分钟的前摄像头片段，返回 Path；没有 front 片段返回 None。

    在 *-front.mp4 里选文件名时间最接近且 <= 事件时间的一片；
    全部晚于事件时间（或文件名时间都读不出）就选第一片。
    """
    fronts = sorted(Path(event_dir).glob("*-front.mp4"))
    if not fronts:
        return None
    # 触发那片文件头未知/坏掉时，退到同事件其它明文 front 片，
    # 不要因为一片就整段播不了；全都不明文才按原规则选。
    plain = [mp4 for mp4 in fronts
             if mp4_encryption_state(mp4) is False]
    pool = plain or fronts
    event_ts = str(event_timestamp or "")[:19]
    eligible = []
    for mp4 in pool:
        ts = _clip_file_timestamp(mp4)
        if ts is not None and ts <= event_ts:
            eligible.append((ts, mp4))
    if eligible:
        return max(eligible, key=lambda item: item[0])[1]
    return pool[0]


def stage_front_clip(event_dir, event_timestamp):
    """把要传的前摄像头片段复制到 /tmp 临时文件，返回暂存 dict 或 None。

    必须在快照释放前调用（释放后快照路径失效）；上传在快照外
    读临时文件。加密/没 front/为空/超过 40MB/复制失败都返回
    None（不截断、不传坏文件），下轮扫描会再试。
    """
    selected = select_front_clip(event_dir, event_timestamp)
    if selected is None:
        return None
    try:
        size = selected.stat().st_size
    except OSError:
        return None
    if size <= 0 or size > CLIP_MAX_BYTES:
        log(f"事件 {event_timestamp} 前摄像头片段 "
            f"{selected.name} 大小 {size} 不在可传范围，跳过")
        return None
    if mp4_encryption_state(selected) is not False:
        log(f"事件 {event_timestamp} 前摄像头片段 "
            f"{selected.name} 不是确认明文"
            f"（文件头 {_mp4_header(selected).hex()}），不上传")
        return None
    tmp_path = None
    try:
        with tempfile.NamedTemporaryFile(
                prefix="tehappy-clip-", suffix=".mp4",
                dir="/tmp", delete=False) as tmp:
            tmp_path = Path(tmp.name)
            with open(selected, "rb") as src:
                shutil.copyfileobj(src, tmp, 256 * 1024)
        if tmp_path.stat().st_size != size:
            raise OSError("复制后大小对不上")
    except OSError as e:
        log(f"事件 {event_timestamp} 片段暂存失败，下轮重试：{e}")
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)
        return None
    return {"timestamp": str(event_timestamp), "path": tmp_path,
            "size_bytes": size, "file": selected.name}


def _event_meta_timestamp(event_dir, fallback):
    """读 event.json 的 timestamp（没有/读坏用 fallback 文件夹时间）。"""
    meta_file = Path(event_dir) / "event.json"
    try:
        if meta_file.stat().st_size > 64 * 1024:
            return fallback
        meta = json.loads(meta_file.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return fallback
    if isinstance(meta, dict) and meta.get("timestamp"):
        return str(meta["timestamp"]).replace(" ", "T")
    return fallback


def parse_event_dir(event_dir, source="sentry"):
    """解析一个事件文件夹，返回事件信息 dict；不是事件文件夹返回 None。

    source 是 "sentry"（SentryClips）或 "saved"（SavedClips，车主手动保存）。
    来源写进 reason 的兜底值里（saved_clip / sentry）。
    encrypted 按触发那片 front MP4 的文件头分辨（没有 front
    就看第一片摄像头文件）：offset 4 为 ftyp 是明文 False，
    否则加密 True。加密事件不传片段。
    """
    event_dir = Path(event_dir)
    if not event_dir.is_dir():
        return None
    cameras, camera_paths = [], []
    for mp4 in sorted(event_dir.glob("*.mp4")):
        name = mp4.stem.rsplit("-", 1)[-1] if "-" in mp4.stem else mp4.stem
        if name in CAMERA_NAMES:
            try:
                size = mp4.stat().st_size
            except OSError:
                continue
            cameras.append({"name": name, "file": mp4.name,
                            "size_bytes": size})
            camera_paths.append(mp4)
    if not cameras:
        return None
    timestamp = folder_timestamp(event_dir.name) or event_dir.name
    info = {"timestamp": timestamp,
            "reason": "saved_clip" if source == "saved" else "sentry",
            "city": None, "street": None, "cameras": cameras}
    meta_plain = False
    meta_file = event_dir / "event.json"
    if meta_file.exists():
        try:
            meta = json.loads(meta_file.read_text(encoding="utf-8"))
            if not isinstance(meta, dict):
                meta = {}
            else:
                meta_plain = True
            if meta.get("reason"):
                info["reason"] = meta["reason"]
            info["city"] = meta.get("city")
            info["street"] = meta.get("street")
            if meta.get("timestamp"):
                info["timestamp"] = str(meta["timestamp"]).replace(" ", "T")
        except (OSError, ValueError):
            pass
    thumb_plain = False
    thumb = event_dir / "thumb.png"
    try:
        if thumb.exists() and thumb.stat().st_size <= MAX_THUMB_BYTES:
            data = thumb.read_bytes()
            # EncryptedClips 里的 thumb.png 可能也是加密的：只同步
            # 真正的 PNG，加密的宁可不发缩略图，也不发坏图。
            if data.startswith(b"\x89PNG\r\n\x1a\n"):
                thumb_plain = True
                info["thumb_base64"] = base64.b64encode(data).decode()
    except OSError:
        pass
    info["encrypted"] = event_is_encrypted(
        camera_paths, meta_plain=meta_plain, thumb_plain=thumb_plain)
    if info["encrypted"] and meta_plain and thumb_plain:
        probe = select_front_clip(event_dir, info["timestamp"]) \
            or camera_paths[0]
        log(f"事件 {info['timestamp']} 缩略图/地点可读但片段"
            f"确认加密容器（{probe.name} 文件头 "
            f"{_mp4_header(probe).hex()}），按加密处理")
    return info


def scan_event_dirs(base_dir, source, synced):
    """扫一个 clips 目录。返回 (待同步事件列表, 事件总数)。

    已同步的（按文件夹时间或事件时间命中 synced）只计数、不再解析，
    避免每轮把全部历史事件的 mp4 都 stat 一遍。
    """
    pending, total, _keys, _clips = _scan_event_dirs(
        base_dir, source, synced)
    return pending, total


def _clip_candidate(child, key, timestamp, is_new):
    """明文且还没传过片段的事件 -> 片段候选 dict；否则 None。

    只轻量探触发那片 front 的文件头（不读缩略图/不 stat 全部
    摄像头），已同步事件每轮补传检查的成本压到最低。
    """
    selected = select_front_clip(child, timestamp)
    if selected is None or mp4_encryption_state(selected) is not False:
        return None
    return {"timestamp": str(timestamp), "sync_key": key,
            "dir": child, "is_new": is_new}


def _scan_event_dirs(base_dir, source, synced, clips=None,
                     checked=None):
    """扫一个 clips 目录。

    返回 (待同步事件, 事件总数, 全部 sync key 集合, 片段候选)。
    clips 是已传片段的事件 timestamp 集合：给了才为已同步但
    还没传片段的明文事件生成补传候选（轻量探文件头，不全解析）；
    新事件明文且没传过也生成候选。加密事件永不生成候选。
    """
    base = Path(base_dir)
    pending, total, keys, candidates = [], 0, set(), []
    if not base.is_dir():
        return pending, total, keys, candidates
    for child in sorted(base.iterdir(), reverse=True):
        try:
            if not child.is_dir():
                continue
            ts = folder_timestamp(child.name)
            if ts is None:
                continue
            key = f"{source}:{child.name}"
            if ts in synced or key in synced:
                total += 1
                keys.add(key)
                if clips is not None and ts not in clips:
                    # 事件时间可能和文件夹时间差几秒（event.json），
                    # clips 集合记的是事件时间，补传前先对准。
                    timestamp = _event_meta_timestamp(child, ts)
                    if timestamp not in clips:
                        candidate = _clip_candidate(
                            child, key, timestamp, is_new=False)
                        if candidate is not None:
                            candidates.append(candidate)
                        # 旧判定可能把明文误标加密且已同步不再重报：
                        # 没用新判定核对过的已同步事件核对一次，
                        # 明文就重报纠正服务器 encrypted 标记。
                        if checked is not None and \
                                timestamp not in checked:
                            info = parse_event_dir(
                                child, source=source)
                            if info is None or info["encrypted"]:
                                checked.add(timestamp)
                            else:
                                info["_sync_key"] = key
                                pending.append(info)
                continue
            info = parse_event_dir(child, source=source)
            if info is None:
                continue
            total += 1
            keys.add(key)
            info["_sync_key"] = key
            pending.append(info)
            if clips is not None and not info["encrypted"] \
                    and info["timestamp"] not in clips:
                candidate = _clip_candidate(
                    child, key, info["timestamp"], is_new=True)
                if candidate is not None:
                    candidates.append(candidate)
        except Exception as e:  # 单个坏事件文件夹只跳过它，不拖垮整轮
            log(f"跳过坏的事件文件夹 {child.name}：{e}")
    return pending, total, keys, candidates


def scan_sentry_events(sentry_dir):
    """兼容旧接口：列出哨兵目录下全部事件（新到旧）。目录不存在返回空列表。"""
    pending, _ = scan_event_dirs(sentry_dir, "sentry", set())
    for info in pending:
        info.pop("_sync_key", None)
    return pending


# ---------- 只读快照（自己的 dm / COW / 挂载点） ----------

class SnapshotError(Exception):
    pass


def _default_runner(argv, timeout):
    return subprocess.run(argv, capture_output=True, text=True,
                          timeout=timeout)


class CamSnapshot:
    """对 teslausb-lite 的 snapshot-origin 做自己的只读快照。

    用法：
        with CamSnapshot(cfg) as mount:
            if mount is None:  # 本轮跳过（忙/已有快照/锁被占）
                ...
            else:
                扫描 mount / "TeslaCam" / ...

    安全约定（照 upstream snapshot_take/snapshot_drop 的做法）：
    - suspend origin 只包住 dmsetup create / remove 的一瞬间，
      try/finally 保证一定 resume，哪怕 create 失败；
    - 任何一步失败都走 _cleanup：卸载、拆 partition loop、删 dm、
      拆 COW loop、删 COW 文件，全部尽力而为并记日志；
    - 快照挂载只读，fsck 只动快照（写入进 COW），永不写录像镜像；
    - 自己的 dm/挂载已存在、teslausb-lite 自己的快照或 work 挂载忙、
      或扫描锁被占时，跳过本轮，绝不叠快照、绝不删别人的快照。
    """

    def __init__(self, cfg, runner=None):
        self.cfg = cfg
        self.runner = runner or _default_runner
        self.mount = Path(cfg["snapshot_mount"])
        self.cow_file = Path(cfg["snapshot_cow_file"])
        self._lock_fh = None
        self._cow_loop = None
        self._part_loop = None
        self._dm_created = False
        self._mounted = False
        self._entered = False
        self.skip_reason = None
        self.skip_code = None

    # -- 小工具 --
    def _run(self, argv, timeout=30, check=True):
        try:
            res = self.runner(argv, timeout)
        except subprocess.TimeoutExpired:
            raise SnapshotError(f"命令超时（{timeout}秒）：{' '.join(argv)}")
        except OSError as e:
            raise SnapshotError(f"命令跑不起来 {' '.join(argv)}：{e}")
        if check and res.returncode != 0:
            detail = (res.stderr or res.stdout or "").strip().splitlines()
            raise SnapshotError(
                f"命令失败 {' '.join(argv)}："
                f"{detail[-1] if detail else res.returncode}")
        return res

    def _dm_exists(self, name):
        res = self._run(["dmsetup", "info", name], timeout=15, check=False)
        return res.returncode == 0

    def _is_mounted(self, path):
        res = self._run(["mountpoint", "-q", str(path)],
                        timeout=15, check=False)
        return res.returncode == 0

    def _acquire_lock(self):
        lock_path = Path(self.cfg["snapshot_lock_file"])
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        fh = open(lock_path, "w")
        try:
            fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            fh.close()
            return False
        self._lock_fh = fh
        return True

    def _release_lock(self):
        if self._lock_fh is not None:
            try:
                fcntl.flock(self._lock_fh, fcntl.LOCK_UN)
                self._lock_fh.close()
            except OSError:
                pass
            self._lock_fh = None

    def _suspend_create(self, table):
        """suspend origin -> create 自己的快照 -> 一定 resume。"""
        origin = self.cfg["origin_dm"]
        self._run(["dmsetup", "suspend", origin], timeout=30)
        try:
            self._run(["dmsetup", "create", OWN_SNAP_DM,
                       "--table", table], timeout=30)
            self._dm_created = True
        finally:
            # 无论 create 成败都必须 resume，否则车写不进录像盘
            self._run(["dmsetup", "resume", origin], timeout=30)

    def _remove_dm(self):
        """suspend origin -> remove 自己的快照 -> 一定 resume（照 upstream）。"""
        origin = self.cfg["origin_dm"]
        suspended = False
        try:
            res = self._run(["dmsetup", "suspend", origin],
                            timeout=30, check=False)
            suspended = res.returncode == 0
            self._run(["dmsetup", "remove", "--retry", OWN_SNAP_DM],
                      timeout=60)
            self._dm_created = False
        finally:
            if suspended:
                res = self._run(["dmsetup", "resume", origin],
                                timeout=30, check=False)
                if res.returncode != 0:
                    log("警告：origin resume 失败，录像盘可能暂停写入，"
                        "请尽快检查")
        if self._dm_created:
            raise SnapshotError("自己的快照 dm 删除失败，下轮会跳过扫描")

    def _loops_for(self, backing):
        res = self._run(["losetup", "-j", str(backing)],
                        timeout=15, check=False)
        loops = []
        for line in (res.stdout or "").splitlines():
            m = re.match(r"(/dev/loop\d+):", line.strip())
            if m:
                loops.append(m.group(1))
        return loops

    def _heal_own_residual(self):
        """清理自己上次没清干净的快照残留（重启/OTA 撞上扫描时）。

        只动自己的挂载点/dm/COW，绝不碰 teslausb-lite 的。
        清干净返回 True 继续本轮扫描；清不掉返回 False 跳过
        （下轮 60 秒后再试自愈，不再永久停摆）。
        """
        try:
            if self._is_mounted(self.mount):
                self._run(["umount", str(self.mount)], timeout=60)
            for loop in self._loops_for(f"/dev/mapper/{OWN_SNAP_DM}"):
                self._run(["losetup", "-d", loop], timeout=30)
            if self._dm_exists(OWN_SNAP_DM):
                self._dm_created = True
                self._remove_dm()
            for loop in self._loops_for(self.cow_file):
                self._run(["losetup", "-d", loop], timeout=30)
            self.cow_file.unlink(missing_ok=True)
        except (SnapshotError, OSError) as e:
            log(f"自己的快照残留清理失败，跳过本轮扫描：{e}")
            return False
        if self._dm_exists(OWN_SNAP_DM) or self._is_mounted(self.mount):
            log("自己的快照残留还没清干净，跳过本轮扫描")
            return False
        log("已清理自己的快照残留，继续本轮扫描")
        return True

    # -- 主流程 --
    def __enter__(self):
        self._entered = True
        try:
            return self._take()
        except BaseException:
            self._cleanup()
            raise

    def _take(self):
        cfg = self.cfg
        if not self._acquire_lock():
            log("扫描锁被占，跳过本轮录像扫描")
            self.skip_code, self.skip_reason = "lock", "扫描锁被占"
            return None
        # 自己的残留先自愈清理再扫；别人的快照只跳过绝不删
        if self._dm_exists(OWN_SNAP_DM) or self._is_mounted(self.mount):
            if not self._heal_own_residual():
                self.skip_code = "residual"
                self.skip_reason = "自己的快照残留没清干净"
                self._release_lock()
                return None
        if self._dm_exists(cfg["upstream_snap_dm"]) or \
                self._is_mounted(cfg["upstream_snap_mount"]) or \
                self._is_mounted(cfg["upstream_work_mount"]):
            log("teslausb-lite 正在用自己的快照/工作挂载，跳过本轮扫描")
            self.skip_code = "upstream_busy"
            self.skip_reason = "盒子正在同步录像盘"
            self._release_lock()
            return None

        cam_loop_file = Path(cfg["teslausb_run_dir"]) / "cam.loop"
        try:
            base = cam_loop_file.read_text(encoding="utf-8").strip()
        except OSError:
            raise SnapshotError(
                f"读不到 {cam_loop_file}，录像盘可能还没接上")
        if not LOOP_RE.match(base):
            raise SnapshotError(f"cam.loop 内容不正常：{base!r}")

        # 自己的 COW 文件（稀疏文件，扫描期间车改写的旧块进这里）
        self.cow_file.parent.mkdir(parents=True, exist_ok=True)
        cow_bytes = int(cfg.get("snapshot_cow_size_mb", 512)) * 1024 * 1024
        with open(self.cow_file, "wb") as fh:
            fh.truncate(cow_bytes)
        res = self._run(["losetup", "-f", "--show", str(self.cow_file)],
                        timeout=30)
        self._cow_loop = res.stdout.strip()
        if not LOOP_RE.match(self._cow_loop):
            raise SnapshotError(f"COW loop 设备不正常：{self._cow_loop!r}")

        sectors = self._run(["blockdev", "--getsz", base],
                            timeout=30).stdout.strip()
        if not sectors.isdigit() or int(sectors) <= 0:
            raise SnapshotError(f"录像盘大小读不到：{sectors!r}")

        os.sync()
        self._suspend_create(
            f"0 {sectors} snapshot {base} {self._cow_loop} N 8")

        start = self._run(
            ["partx", "-g", "-o", "START", "-n", "1",
             f"/dev/mapper/{OWN_SNAP_DM}"], timeout=30).stdout.strip()
        if not start.isdigit():
            raise SnapshotError(f"快照里没有分区（partx 输出 {start!r}）")
        res = self._run(
            ["losetup", "-f", "--show", "-o", str(int(start) * 512),
             f"/dev/mapper/{OWN_SNAP_DM}"], timeout=30)
        self._part_loop = res.stdout.strip()
        if not LOOP_RE.match(self._part_loop):
            raise SnapshotError(f"分区 loop 设备不正常：{self._part_loop!r}")

        # 照 upstream：对快照分区 fsck -p。写入只进 COW，不动录像镜像。
        # rc 1 = 修好了，rc >1 记日志但继续尝试只读挂载（和 upstream 一致）。
        res = self._run(["fsck.exfat", "-p", self._part_loop],
                        timeout=180, check=False)
        if res.returncode == 1:
            log("快照 fsck：已修复（只动快照，不动录像盘）")
        elif res.returncode > 1:
            tail = (res.stdout or res.stderr or "").strip().splitlines()
            log(f"快照 fsck 退出码 {res.returncode}："
                f"{tail[-1] if tail else ''}，继续尝试只读挂载")

        self.mount.mkdir(parents=True, exist_ok=True)
        self._run(["mount", "-t", "exfat", "-o", "ro",
                   self._part_loop, str(self.mount)], timeout=60)
        self._mounted = True
        return self.mount

    def _cleanup(self):
        """尽力清理自己建的一切；每步失败记日志但继续下一步。"""
        if self._mounted:
            res = self._run(["umount", str(self.mount)],
                            timeout=60, check=False)
            if res.returncode == 0:
                self._mounted = False
            else:
                log(f"警告：快照卸载失败 {self.mount}，下轮会跳过扫描")
        if self._part_loop:
            self._run(["losetup", "-d", self._part_loop],
                      timeout=30, check=False)
            self._part_loop = None
        if self._dm_created:
            try:
                self._remove_dm()
            except SnapshotError as e:
                log(f"警告：{e}")
        if self._cow_loop:
            self._run(["losetup", "-d", self._cow_loop],
                      timeout=30, check=False)
            self._cow_loop = None
        try:
            self.cow_file.unlink(missing_ok=True)
        except OSError as e:
            log(f"警告：COW 文件删除失败：{e}")
        self._release_lock()

    def __exit__(self, exc_type, exc, tb):
        if self._entered:
            self._cleanup()
        return False


# ---------- 文件投放（锁车提示音 / 音乐）：暂未支持 ----------

def sanitize_filename(filename):
    """只允许安全字符的纯文件名，拒绝路径穿越。返回清洗后的名字或 None。"""
    name = os.path.basename(str(filename or "").strip())
    if not name or name in (".", "..") or len(name) > 120:
        return None
    if not SAFE_FILENAME.match(name):
        return None
    return name


def handle_file_command(cfg, command):
    """执行 write_lock_chime / write_music_file。返回 (ok, message)。

    teslausb-lite 下锁车提示音在 lightshow 镜像、音乐在 music 镜像，
    车正把它们当 USB 盘用着。安全写入要停 gadget 或走 content remote，
    还没做，所以如实返回未支持，绝不写不存在的 /mnt/cam 路径。
    """
    ctype = command.get("type")
    if ctype not in ("write_lock_chime", "write_music_file"):
        return False, f"不认识的命令 {ctype}"
    filename = sanitize_filename(command.get("filename"))
    if not filename:
        return False, "文件名不合法，已拒绝"
    try:
        content = base64.b64decode(command.get("content_base64") or "",
                                   validate=True)
    except (ValueError, TypeError):
        return False, "文件内容解码失败"
    if not content or len(content) > MAX_FILE_BYTES:
        return False, "文件为空或超过 8MB 上限"
    return False, ("锁车提示音/音乐投放暂未支持：它们在独立的车载盘上，"
                   "安全写入还没接好，没有写入任何文件")


# ---------- 手机控制换内容（content_tasks） ----------
#
# 契约（Worker/app 按此实现）：
# - 心跳响应 content_tasks:[{id,type,title,preset_id,
#   files:[{filename,size,sha256,url|null}],status}]，
#   status 为 queued|waiting。
# - 预置文件 url 是 https://tehappy.github.io/app/content/...
#   静态地址，直接下载；自传文件 url=null，GET
#   {worker}/api/pi/content/file?task_id=<id> 带 X-Access-Code，
#   回 {ok,filename,content_base64}。
# - 结果回报 POST /api/pi/content/result {task_id,status,message}，
#   status 为 waiting|downloaded|applied|failed。
#
# - 心跳响应可带 vehicle_parked:{state:"parked"|"moving"|
#   "unknown",shift_state,speed_kmh,updated_at,source}（服务器
#   按车真实数据给）。旧服务器没有这个字段 = unknown。
#
# 安全约定：
# - 三种连接都可应用：在家（network.is_home，写母版+rescan，
#   v1.2.0 逻辑不变）；出外星链（dish_reachable，碟子真的
#   可达才算，不靠 SSID）或手机热点（hint=hotspot，网关
#   落在热点默认网段才算，识别不到不猜），都必须
#   vehicle_parked 确认停好（state parked、updated_at 在
#   5 分钟内、车速/挡位不矛盾）。行驶/状态未知/
#   无 vehicle_parked 字段一律排队 waiting，不下载不断盘。
#   waiting 同一任务同一原因类别只报一次（防刷服务器 KV），
#   原因类别变了可再报一次。
# - 出外停车应用：rescan 只被 teslausb-lite 的 home loop
#   拾取，出外写母版+rescan 不会进车载盘，必须真写镜像：
#   停 teslausb-lite 服务（全部车载盘断开、录像暂停）→确认
#   镜像没有 loop 占用→挂载对应内容镜像（lightshow/boombox/
#   music.img 白名单，绝不碰 cam.img）→备份旧文件→写入→
#   读回校验 sha256→同步母版与 content 缓存（防回家 rescan
#   把旧母版同步回来覆盖）→卸载→finally 保证服务重启
#   （卸载失败时不重启：镜像还挂着读写就接回车会写坏盘，
#   如实回报请尽快检查）。任一步失败恢复旧文件/旧内容
#   并回报 failed。
# - 下载后写盘前复查网络+停车状态：下载大文件期间车可能
#   开走，网络仍满足且 parked updated_at 未过期（>5 分钟
#   放弃等待，下次心跳拿到新状态再来）才写盘。
# - 每文件校验 size + sha256 + 文件名白名单（拒绝路径穿越）+
#   扩展名 + 大小上限，全部通过才写母版；任一失败不写、回报
#   failed，旧内容原样保留。
# - 写母版先把旧文件备份到母版目录之外的 staging 区（备份文件
#   绝不能进同步范围），新文件先写 staging 再原子 rename；
#   写/rescan 任一步失败恢复备份。rescan 成功后短暂轮询
#   teslausb-lite 的 content 缓存校验和确认；超时也回报
#   applied，但 message 如实写同步已触发、等待盒子完成。
#
# 远程更新（v1.4.0 OTA）：车主在 app 确认后，Worker 经心跳下发
# type=ota 任务，更新文件放静态站 app/box/，sha256 校验。只在
# 家里或服务器确认停好时下载应用，行驶/未知排队。只替换程序
# 目录 tehappy_pi.py 与 tehappy_provision.py（文件名白名单），
# 备份旧版、语法检查通过才原子替换、重启服务，心跳上报新
# 版本；失败自动回滚旧版并回报原因。绝不更新 teslausb-lite
# 驱动镜像，不碰 config/授权码/配对码。

CONTENT_TYPES = {
    # type: (母版子目录, teslausb-lite 缓存盘名, 允许扩展名, 单文件上限)
    "wrap": ("Wraps", "lightshow", {".png"}, 1 * 1024 * 1024),
    "plate": ("LicensePlate", "lightshow", {".png"}, 500 * 1024),
    "lightshow": ("LightShow", "lightshow",
                  {".fseq", ".wav", ".mp3"}, 12 * 1024 * 1024),
    "boombox": ("Boombox", "boombox", {".wav", ".mp3"},
                5 * 1024 * 1024),
    "music": ("Music", "music",
              {".mp3", ".m4a", ".aac", ".flac", ".wav", ".ogg"},
              12 * 1024 * 1024),
    # 锁车提示音固定写母版根目录 LockChime.wav，上限严格小于 1MB
    "lockchime": ("", "lightshow", {".wav"}, 1 * 1024 * 1024 - 1),
}
CONTENT_MAX_FILES = 10
CONTENT_FILENAME_RE = re.compile(r"^[\w .()+\-']+$", re.UNICODE)
SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")
# 预置文件只认这个静态地址前缀，防任务被塞任意下载地址
CONTENT_URL_PREFIX = "https://tehappy.github.io/app/content/"
CONTENT_POLL_TIMEOUT_SEC = 75
CONTENT_POLL_INTERVAL_SEC = 3
# 出外停车应用只认这三个内容盘镜像，cam（录像盘）绝不碰
CONTENT_DRIVES = ("lightshow", "boombox", "music")
# vehicle_parked 的 updated_at 超过这个秒数就算过期/未知：
# 停车状态有时效，旧状态不能拿来断盘
PARKED_MAX_AGE_SEC = 300
# 服务器时钟与盒子时钟允许的未来偏差（秒）
PARKED_FUTURE_SKEW_SEC = 120

# waiting 原因类别 -> 给车主看得懂的话。状态键含类别：
# 同一任务同一类别只报一次，类别变了可再报一次。
CONTENT_WAITING_MESSAGES = {
    "away": "盒子没连上家里 Wi-Fi、星链或手机热点，"
            "连上其中一种并停好车后自动应用",
    "away_moving": "已连上星链/手机热点，但车还在行驶，"
                   "停好车后自动应用",
    "away_unknown": "已连上星链/手机热点，但还没确认车已停好，"
                    "确认停好后自动应用",
    "busy": "盒子正在忙（录像扫描/同步中），稍后自动重试",
    "ota_moving": "车还在行驶，停好车后自动更新盒子",
    "ota_unknown": "还没确认车已停好，确认停好后自动更新盒子",
}

# OTA 只认这两个程序文件与这个静态地址前缀；单文件上限 512KB。
OTA_FILES = ("tehappy_pi.py", "tehappy_provision.py")
OTA_URL_PREFIX = "https://tehappy.github.io/app/box/"
OTA_MAX_FILE_BYTES = 512 * 1024
OTA_VERSION_RE = re.compile(r"^\d+\.\d+\.\d+$")
OTA_PENDING_NAME = ".ota-pending.json"


def _version_tuple(value):
    text = str(value or "").strip()
    if not OTA_VERSION_RE.match(text):
        return None
    return tuple(int(part) for part in text.split("."))


def ota_apply_allowed(network, vehicle_parked, now):
    """OTA 可应用条件：家里，或服务器确认停好。返回 (allowed, category)。"""
    network = network if isinstance(network, dict) else {}
    if network.get("is_home"):
        return True, None
    parked = vehicle_parked_state(vehicle_parked, now)
    if parked == "parked":
        return True, None
    if parked == "moving":
        return False, "ota_moving"
    return False, "ota_unknown"


def _parse_updated_at(value):
    """vehicle_parked.updated_at -> epoch 秒；解析不了返回 None。

    认 ISO8601 字符串（带 Z/时区，无时区按 UTC）和数字
    epoch（秒或毫秒）。宁可判未知，也不拿猜的时间断盘。
    """
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        epoch = float(value)
        if epoch > 1e12:  # 毫秒
            epoch /= 1000.0
        return epoch if epoch > 0 else None
    if isinstance(value, str) and value.strip():
        text = value.strip()
        try:
            return _parse_updated_at(float(text))
        except ValueError:
            pass
        try:
            import datetime
            dt = datetime.datetime.fromisoformat(
                text.replace("Z", "+00:00").replace("z", "+00:00"))
        except ValueError:
            return None
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=datetime.timezone.utc)
        return dt.timestamp()
    return None


def vehicle_parked_state(vehicle_parked, now):
    """归一化停车状态：返回 "parked"|"moving"|"unknown"。

    无字段/格式怪/updated_at 过期（>5 分钟）或太超前一律
    unknown。state 说 parked 但车速 >1 km/h 或挡位不在 P
    视为矛盾，按 moving 处理，绝不断盘。
    """
    if not isinstance(vehicle_parked, dict):
        return "unknown"
    updated = _parse_updated_at(vehicle_parked.get("updated_at"))
    if updated is None:
        return "unknown"
    age = now - updated
    if age > PARKED_MAX_AGE_SEC or age < -PARKED_FUTURE_SKEW_SEC:
        return "unknown"
    state = str(vehicle_parked.get("state") or "").strip().lower()
    if state == "moving":
        return "moving"
    if state != "parked":
        return "unknown"
    speed = vehicle_parked.get("speed_kmh")
    if isinstance(speed, (int, float)) \
            and not isinstance(speed, bool) and speed > 1:
        return "moving"
    shift = vehicle_parked.get("shift_state")
    if shift is not None and str(shift).strip() not in (
            "", "P", "p", "park", "Park", "PARK"):
        return "moving"
    return "parked"


def content_apply_mode(network, vehicle_parked, now):
    """判断现在能不能应用内容任务。

    返回 (mode, waiting_category)：mode 为 "home"（写母版+
    rescan）、"away"（停服务写内容镜像）或 None（排队
    waiting，category 是 CONTENT_WAITING_MESSAGES 的键）。
    三种连接都可同步：在家优先（现有逻辑不变）；出外星链
    （碟子可达）或手机热点（hint=hotspot）都必须服务器确认
    停好才应用。热点识别靠网关默认网段（iPhone 172.20.10.x、
    Android 192.168.43.x），改过网段/识别不到就落到 away
    排队，如实不猜。
    """
    network = network if isinstance(network, dict) else {}
    if network.get("is_home"):
        return "home", None
    if network.get("dish_reachable") or \
            network.get("hint") == "hotspot":
        parked = vehicle_parked_state(vehicle_parked, now)
        if parked == "parked":
            return "away", None
        if parked == "moving":
            return None, "away_moving"
        return None, "away_unknown"
    return None, "away"


class ContentError(Exception):
    """换内容失败，message 直接回报给 app（车主看得懂的话）。"""


def validate_content_filename(filename, allowed_exts):
    """校验内容文件名，合法返回原名，不合法抛 ContentError。

    白名单字符（字母/数字/中文/空格/._-()+'），拒绝路径穿越
    （/、\\、..）、隐藏文件、尾随点/空格和不允许的扩展名。
    """
    name = str(filename or "")
    if not name or len(name) > 120:
        raise ContentError("文件名不合法，已拒绝")
    if "/" in name or "\\" in name or name != os.path.basename(name):
        raise ContentError("文件名带路径，已拒绝")
    if name.startswith(".") or name.endswith((".", " ")) \
            or ".." in name:
        raise ContentError("文件名不合法，已拒绝")
    if not CONTENT_FILENAME_RE.match(name):
        raise ContentError("文件名有不允许的字符，已拒绝")
    ext = os.path.splitext(name)[1].lower()
    if ext not in allowed_exts:
        raise ContentError(f"不支持的文件类型 {ext or '（无扩展名）'}，已拒绝")
    return name


class _SameHostRedirectHandler(urllib.request.HTTPRedirectHandler):
    """预置文件下载只允许同主机 https 跳转，防被带去任意地址。"""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        parsed = urllib.parse.urlparse(newurl)
        if parsed.scheme != "https" \
                or parsed.hostname != "tehappy.github.io":
            raise ContentError("下载地址跳转到了不允许的位置，已拒绝")
        return super().redirect_request(req, fp, code, msg, headers,
                                        newurl)


def download_preset_file(url, max_bytes, timeout=30,
                         url_prefix=CONTENT_URL_PREFIX):
    """下载预置静态文件，读超上限即失败。返回 bytes。"""
    if not str(url or "").startswith(url_prefix):
        raise ContentError("下载地址不合法，已拒绝")
    req = urllib.request.Request(
        url, headers={"User-Agent": f"TeHappyBox/{VERSION}"})
    opener = urllib.request.build_opener(_SameHostRedirectHandler)
    chunks, total = [], 0
    with opener.open(req, timeout=timeout) as resp:
        while True:
            chunk = resp.read(256 * 1024)
            if not chunk:
                break
            total += len(chunk)
            if total > max_bytes:
                raise ContentError("下载文件超过大小上限，已拒绝")
            chunks.append(chunk)
    return b"".join(chunks)


def fetch_uploaded_file(cfg, task_id, expected_size):
    """自传文件：GET file 接口拿 base64，解码返回 bytes。"""
    # base64 约为原文件 4/3，再留 JSON 包装余量
    max_bytes = (expected_size * 4 // 3) + 128 * 1024
    path = "/api/pi/content/file?task_id=" + \
        urllib.parse.quote(str(task_id), safe="")
    data = api_get(cfg, path, timeout=60, max_bytes=max_bytes)
    if not isinstance(data, dict) or data.get("ok") is False:
        raise ContentError("服务器没有返回文件内容")
    try:
        return base64.b64decode(data.get("content_base64") or "",
                                validate=True), data.get("filename")
    except (ValueError, TypeError):
        raise ContentError("文件内容解码失败")


def _sha256_hex(data):
    return hashlib.sha256(data).hexdigest()


def _file_sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(256 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _fsync_dir(path):
    try:
        fd = os.open(str(path), os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


# ---------- 主循环 ----------


def _now_iso():
    return datetime.now(timezone.utc).isoformat()

class PiAgent:
    def __init__(self, cfg, snapshot_factory=None, network_reader=None,
                 content_downloader=None, content_file_fetcher=None,
                 content_runner=None, sleeper=None, now_fn=None,
                 ota_downloader=None, ota_runner=None,
                 program_dir=None):
        self.cfg = cfg
        self.snapshot_factory = snapshot_factory or (
            lambda: CamSnapshot(cfg))
        # 可注入便于测试；默认读真实网络状态
        self.network_reader = network_reader or (
            lambda: read_network(cfg))
        # 换内容相关注入点（测试用）；默认走真实下载/命令
        self.content_downloader = content_downloader or (
            lambda url, max_bytes: download_preset_file(url, max_bytes))
        self.content_file_fetcher = content_file_fetcher or (
            lambda task_id, size: fetch_uploaded_file(cfg, task_id, size))
        self.content_runner = content_runner or _default_runner
        # OTA 注入点（测试用）；默认下载静态站 app/box/、systemctl 重启
        self.ota_downloader = ota_downloader or (
            lambda url, max_bytes: download_preset_file(
                url, max_bytes, url_prefix=OTA_URL_PREFIX))
        self.ota_runner = ota_runner or _default_runner
        # 程序目录：OTA 只替换这里的两个 .py；默认本文件所在目录
        self.program_dir = Path(program_dir) if program_dir else \
            Path(__file__).resolve().parent
        self.sleeper = sleeper or time.sleep
        # 判断 vehicle_parked 时效用的时钟（可注入便于测试）
        self.now_fn = now_fn or time.time
        self._content_lock = threading.Lock()
        self._content_in_progress = set()
        self.state_path = Path(cfg["state_file"])
        self.synced = set()
        # 已传前摄像头片段的事件 timestamp 集合（防重复上传；
        # 已同步但不在这里的明文事件每轮补传，每轮最多 2 个）
        self.clips = set()
        # 已用事件级判定核对过的事件 timestamp（误标纠正只做一次）
        self.encrypt_checked = set()
        # 本轮快照内暂存到 /tmp 的片段（快照释放后上传，传完删）
        self._staged_clips = []
        # 已回报过 waiting 的内容任务 {id: 原因类别}（同一任务
        # 同一原因只报一次防刷服务器 KV，原因变了可再报；
        # 应用成功后清除）
        self.content_waiting = {}
        # 已成功应用的内容任务 {id: [sha256...]}：applied 回报
        # 万一没送达、任务又出现时只补报，不重复断盘应用
        self.content_applied = {}
        self.last_result = None
        self.last_event_count = 0
        self._last_scan_at = None
        # 上次录像扫描结果，随心跳上报 app 如实显示：
        # {state: never|ok|skipped|failed, at, code, reason, events}
        self.scan_status = {"state": "never", "at": None,
                            "code": None, "reason": None,
                            "events": None}
        self._no_network_rounds = 0
        self._provision_thread = None
        # 心跳优先（v1.6.3）：扫描/片段上传/内容任务进单一后台
        # worker 串行跑，主线程只发心跳，上传再慢也堵不住心跳，
        # app 不会把「在传录像」误判成离线。
        self._bg_thread = None
        self._bg_lock = threading.Lock()
        self._bg_jobs = []
        # 片段失败退避 {timestamp: (失败次数, 下次可重试 monotonic)}
        self._clip_backoff = {}
        # 本机曾连上过任一 SSID = 已配过网，之后短暂断网绝不
        # 自动开配网热点占住 wlan0（只认触发文件手动配网）。
        self._ever_connected = False
        try:
            data = json.loads(self.state_path.read_text(encoding="utf-8"))
            self.synced = set(data.get("synced_events", []))
            clips = data.get("clips", [])
            if isinstance(clips, list):
                self.clips = {str(ts) for ts in clips}
            checked = data.get("encrypt_checked", [])
            if isinstance(checked, list):
                self.encrypt_checked = {str(ts) for ts in checked}
            waiting = data.get("content_waiting_reported", {})
            if isinstance(waiting, dict):
                self.content_waiting = {
                    str(k): str(v) for k, v in waiting.items()}
            elif isinstance(waiting, list):
                # v1.2.0 只存 id 列表：类别记 legacy，
                # 新原因会再报一次，之后按类别去重
                self.content_waiting = {str(t): "legacy"
                                         for t in waiting}
            applied = data.get("content_applied", {})
            if isinstance(applied, dict):
                self.content_applied = {
                    str(k): list(v) for k, v in applied.items()
                    if isinstance(v, list)}
        except (OSError, ValueError):
            pass

    def save_state(self):
        try:
            self.state_path.parent.mkdir(parents=True, exist_ok=True)
            self.state_path.write_text(
                json.dumps({
                    "synced_events": sorted(self.synced)[-1000:],
                    "clips": sorted(self.clips)[-1000:],
                    "encrypt_checked":
                        sorted(self.encrypt_checked)[-1000:],
                    "content_waiting_reported": dict(
                        list(self.content_waiting.items())[-200:]),
                    "content_applied": dict(
                        list(self.content_applied.items())[-50:]),
                }),
                encoding="utf-8")
        except OSError as e:
            log(f"状态保存失败：{e}")

    def _discard_staged_clips(self):
        """删掉本轮暂存的片段临时文件（传完/失败/重扫前都清，不留垃圾）。"""
        for staged in self._staged_clips:
            try:
                Path(staged["path"]).unlink(missing_ok=True)
            except OSError:
                pass
        self._staged_clips = []

    def collect_new_events(self):
        """做一次快照扫描，收集待同步事件。返回 (事件列表, 事件总数)。

        快照在收集完立刻释放，上传在快照之外做，缩短快照存活时间。
        明文事件要传的前摄像头片段必须在快照释放前复制到 /tmp
        临时文件（释放后快照路径失效），暂存在 self._staged_clips，
        sync 阶段上传后删除。每轮最多暂存 2 个事件的片段
        （最新优先，含已同步事件的补传），防占星链。
        扫描被跳过/失败时返回 ([], 上次总数)，只降级心跳。
        """
        self._discard_staged_clips()
        snap = None
        try:
            snap = self.snapshot_factory()
            with snap as mount:
                if mount is None:
                    self.scan_status = {
                        "state": "skipped",
                        "at": _now_iso(),
                        "code": getattr(snap, "skip_code", None)
                        or "skipped",
                        "reason": getattr(snap, "skip_reason", None)
                        or "本轮跳过",
                        "events": self.last_event_count}
                    return [], self.last_event_count
                teslacam = Path(mount) / "TeslaCam"
                # 新车录像加密放在 EncryptedClips/ 里面（实测
                # 2026-12-31），老位置也继续扫；同一事件两处都有
                # 时只同步一次、只计一次、片段只传一次。
                roots = (teslacam, teslacam / "EncryptedClips")
                pending, candidates, seen_keys = [], [], set()
                seen_clip_keys, seen_clip_ts = set(), set()
                for root in roots:
                    for source, dirname in (("sentry", "SentryClips"),
                                            ("saved", "SavedClips")):
                        found, _count, keys, found_clips = \
                            _scan_event_dirs(
                                root / dirname, source, self.synced,
                                clips=self.clips,
                                checked=self.encrypt_checked)
                        for event in found:
                            if event["_sync_key"] not in seen_keys:
                                pending.append(event)
                        for candidate in found_clips:
                            if candidate["sync_key"] in seen_clip_keys \
                                    or candidate["timestamp"] \
                                    in seen_clip_ts:
                                continue
                            seen_clip_keys.add(candidate["sync_key"])
                            seen_clip_ts.add(candidate["timestamp"])
                            candidates.append(candidate)
                        seen_keys |= keys
                total = len(seen_keys)
                # 新的先同步；每轮最多 20 个，避免首次运行把历史事件
                # 的缩略图一口气全发出去占满星链流量
                pending.sort(key=lambda e: e["timestamp"], reverse=True)
                pending = pending[:20]
                # 片段只暂存本轮能传的：已同步事件的补传随时可传；
                # 新事件必须在本轮 20 个同步名单里（同步后才传片段，
                # 没轮到的事件下轮同步时再暂存，不提前占 /tmp）。
                pending_keys = {e["_sync_key"] for e in pending}
                candidates = [
                    c for c in candidates
                    if not c["is_new"] or c["sync_key"] in pending_keys]
                candidates.sort(key=lambda c: c["timestamp"],
                                reverse=True)
                # 还在快照内：把要传的片段复制到 /tmp，释放后
                # 快照路径失效就读不到了。暂存失败（超限/读错）
                # 跳过该候选、试下一个，不占本轮名额。
                for candidate in candidates:
                    if len(self._staged_clips) >= CLIP_MAX_PER_ROUND:
                        break
                    staged = stage_front_clip(
                        candidate["dir"], candidate["timestamp"])
                    if staged is not None:
                        staged["sync_key"] = candidate["sync_key"]
                        self._staged_clips.append(staged)
                        # 已同步事件补传片段前重报一次：旧判定可能
                        # 把明文误标加密，服务器合并时以本次
                        # encrypted=False 纠正，app 不再显示加密。
                        if not candidate["is_new"] and \
                                candidate["timestamp"] \
                                not in self.encrypt_checked and \
                                candidate["sync_key"] not in pending_keys:
                            source = candidate["sync_key"].split(
                                ":", 1)[0]
                            info = parse_event_dir(
                                candidate["dir"], source=source)
                            if info is not None:
                                info["_sync_key"] = \
                                    candidate["sync_key"]
                                pending.append(info)
                                pending_keys.add(candidate["sync_key"])
        except Exception as e:  # 快照失败绝不能拖垮心跳循环
            log(f"录像扫描失败，本轮只发心跳：{e}")
            self.scan_status = {
                "state": "failed", "at": _now_iso(),
                "code": "error", "reason": str(e)[:200],
                "events": self.last_event_count}
            self._discard_staged_clips()
            return [], self.last_event_count
        self.last_event_count = total
        self.scan_status = {"state": "ok", "at": _now_iso(),
                            "code": None, "reason": None,
                            "events": total}
        return pending, total

    def _post_clip_part(self, timestamp, part, parts, data):
        """POST 一个片段分片，返回服务器响应 dict。

        设备码限流 30 次/分钟与心跳共用（自然分钟窗口）：撞到
        429 就等到下一分钟（+2 秒余量）重试同一片，最多重试
        CLIP_RATE_LIMIT_RETRIES 次，不重传已成功的片。其它
        错误直接抛给调用方按整片失败处理。
        """
        payload = {
            "timestamp": timestamp,
            "camera": "front",
            "part": part,
            "parts": parts,
            "data_base64": base64.b64encode(data).decode(),
        }
        for attempt in range(CLIP_RATE_LIMIT_RETRIES + 1):
            try:
                resp = api_post(self.cfg, "/api/pi/sentry-clip",
                                payload, timeout=120)
            except urllib.error.HTTPError as e:
                if e.code != 429 \
                        or attempt >= CLIP_RATE_LIMIT_RETRIES:
                    raise
                wait = 60 - (self.now_fn() % 60) + 2
                log(f"事件 {timestamp} 片段上传撞到限流（429），"
                    f"等 {wait:.0f} 秒到下一分钟重试第 {part} 片")
                self.sleeper(wait)
                continue
            if isinstance(resp, dict) and resp.get("ok") is False:
                raise ValueError("服务器拒绝了片段分片")
            return resp if isinstance(resp, dict) else {}

    def _upload_staged_clip(self, staged, deadline=None):
        """分片上传一个暂存片段。成功返回 True，失败记日志返回 False。

        3MB 一片 base64 POST /api/pi/sentry-clip，part 从 0 起
        （0..parts-1）。任一片失败整片算失败、不记 clips，
        下轮重新暂存整片重传（服务器按 part 覆盖/拼装）。
        全部片发完后最后一片响应 complete=false 是 KV 最终
        一致还没查齐：隔几秒重发最后一片触发服务器复查，
        复查到 complete 不是 false 才算传完记 clips；复查
        CLIP_COMPLETE_RECHECKS 次仍 false 就不记 clips，
        下轮整片重传（不然 app 永远没有播放入口）。
        旧服务器响应没有 complete 字段时按传完处理。
        """
        timestamp = staged["timestamp"]
        size = staged["size_bytes"]
        parts = (size + CLIP_CHUNK_BYTES - 1) // CLIP_CHUNK_BYTES
        try:
            last_data, resp = None, {}
            with open(staged["path"], "rb") as fh:
                for part in range(parts):
                    if deadline is not None and part > 0 and \
                            time.monotonic() >= deadline:
                        log(f"事件 {timestamp} 片段上传到本轮时间"
                            f"预算，先停在第 {part} 片，下轮补传")
                        return "deferred"
                    data = fh.read(CLIP_CHUNK_BYTES)
                    if not data:
                        raise ValueError("暂存片段读到空分片")
                    last_data = data
                    resp = self._post_clip_part(
                        timestamp, part, parts, data)
            rechecks = 0
            while resp.get("complete") is False:
                if rechecks >= CLIP_COMPLETE_RECHECKS:
                    raise ValueError(
                        "分片已发完但服务器一直没查齐"
                        "（complete=false）")
                rechecks += 1
                log(f"事件 {timestamp} 分片已发完但服务器还没"
                    f"查齐，等 {CLIP_COMPLETE_WAIT_SEC} 秒重发"
                    f"最后一片复查（第 {rechecks} 次）")
                self.sleeper(CLIP_COMPLETE_WAIT_SEC)
                resp = self._post_clip_part(
                    timestamp, parts - 1, parts, last_data)
        except (urllib.error.URLError, OSError, ValueError) as e:
            count = self._clip_backoff.get(timestamp, (0, 0))[0] + 1
            wait = min(CLIP_BACKOFF_BASE_SEC * (2 ** (count - 1)),
                       CLIP_BACKOFF_MAX_SEC)
            self._clip_backoff[timestamp] = (
                count, time.monotonic() + wait)
            log(f"事件 {timestamp} 前摄像头片段上传失败，"
                f"{wait} 秒后退避重试（第 {count} 次失败）：{e}")
            return False
        self._clip_backoff.pop(timestamp, None)
        self.clips.add(timestamp)
        # 传完立刻落盘：后面再失败/重启也不会重复传这一片
        self.save_state()
        log(f"已上传事件 {timestamp} 前摄像头片段"
            f"（{staged['file']}，{parts} 片）")
        return True

    def sync_new_events(self):
        pending, total = self.collect_new_events()
        try:
            for event in pending:
                sync_key = event.pop("_sync_key", None)
                try:
                    api_post(self.cfg, "/api/pi/sentry-event", event)
                except (urllib.error.URLError, OSError,
                        ValueError) as e:
                    log(f"事件同步失败，稍后重试：{e}")
                    # 下一轮心跳就重试，不等满扫描间隔
                    self._last_scan_at = None
                    break
                self.synced.add(event["timestamp"])
                self.encrypt_checked.add(event["timestamp"])
                if sync_key:
                    self.synced.add(sync_key)
                log(f"已同步事件 {event['timestamp']}"
                    f"（{event['reason']}）")
            # 事件同步后才传片段：只传已同步（之前或本轮刚同步）
            # 的事件；本轮没同步成功的暂存片段直接丢弃，下轮
            # 重新扫描暂存，不丢事件也不提前传。
            deadline = time.monotonic() + CLIP_UPLOAD_BUDGET_SEC
            for staged in list(self._staged_clips):
                if staged["timestamp"] in self.clips:
                    continue
                retry_at = self._clip_backoff.get(
                    staged["timestamp"], (0, 0))[1]
                if retry_at > time.monotonic():
                    continue  # 退避中，下轮再试，不整片立刻重传
                if staged["timestamp"] not in self.synced \
                        and staged.get("sync_key") not in self.synced:
                    continue
                # 失败已记退避、超预算已停在分片边界：都不再
                # 把 _last_scan_at 清空立刻整片重扫重传。
                self._upload_staged_clip(staged, deadline=deadline)
        finally:
            self._discard_staged_clips()
            self.save_state()
        return total

    # -- 手机控制换内容 --

    def _report_content_result(self, task_id, status, message):
        """回报内容任务结果；送达返回 True，失败记日志返回 False。"""
        try:
            data = api_post(self.cfg, "/api/pi/content/result", {
                "task_id": task_id, "status": status,
                "message": message})
        except (urllib.error.URLError, OSError, ValueError) as e:
            log(f"内容任务 {task_id} 结果回报失败（{status}）：{e}")
            return False
        if isinstance(data, dict) and data.get("ok") is False:
            log(f"内容任务 {task_id} 结果回报被服务器拒绝（{status}）")
            return False
        log(f"内容任务 {task_id}：{status}（{message}）")
        return True

    def _network_now(self):
        try:
            network = self.network_reader()
            return network if isinstance(network, dict) else {}
        except Exception:
            return {}

    def _is_home_now(self):
        return bool(self._network_now().get("is_home"))

    def _report_waiting(self, task, category):
        """回报 waiting：同一任务同一原因类别只报一次。

        送达才记标记（防刷服务器 KV）；类别变了可再报一次。
        返回是否真的回报了。
        """
        task_id = str(task["id"])
        if self.content_waiting.get(task_id) == category:
            return False
        message = CONTENT_WAITING_MESSAGES.get(
            category, CONTENT_WAITING_MESSAGES["away"])
        if self._report_content_result(task["id"], "waiting", message):
            self.content_waiting[task_id] = category
            self.save_state()
            return True
        return False

    def process_content_tasks(self, tasks, network=None,
                              vehicle_parked=None):
        """处理心跳带回的内容任务。复用心跳，不新增轮询。

        network 是本次心跳读到的网络状态（兼容旧调用传 bool
        is_home），vehicle_parked 是心跳响应带的停车状态
        （旧服务器没有 = None = 状态未知）。
        在家：写母版+rescan（v1.2.0 逻辑不变）。出外+停好：
        停服务写内容镜像。其余（三种连接都没连上/行驶/
        状态未知）：不下载不应用，回报 waiting（同一任务同一
        原因只报一次）。本函数不抛异常，绝不拖垮心跳循环；
        同一批处理防重入。
        """
        if isinstance(network, bool):
            network = {"is_home": network}
        if not isinstance(tasks, list) or not tasks:
            return
        if not self._content_lock.acquire(blocking=False):
            log("内容任务正在处理中，本轮跳过（防重入）")
            return
        try:
            # 去重 + 只认 queued|waiting，其余状态不重复处理
            seen, pending = set(), []
            for task in tasks:
                if not isinstance(task, dict):
                    continue
                task_id = str(task.get("id") or "")
                if not task_id or task_id in seen:
                    continue
                seen.add(task_id)
                if task.get("status") in ("queued", "waiting"):
                    pending.append(task)
            # 清理已不在队列里的旧标记（任务已完成/取消）
            changed = False
            stale = set(self.content_waiting) - seen
            if stale:
                for task_id in stale:
                    del self.content_waiting[task_id]
                changed = True
            stale_applied = set(self.content_applied) - seen
            if stale_applied:
                for task_id in stale_applied:
                    del self.content_applied[task_id]
                changed = True
            if changed:
                self.save_state()

            mode, category = content_apply_mode(
                network, vehicle_parked, self.now_fn())
            ota_ok, ota_category = ota_apply_allowed(
                network, vehicle_parked, self.now_fn())

            for task in pending:
                task_id = str(task["id"])
                if task_id in self._content_in_progress:
                    continue
                # 已应用过只补报 applied，不报 waiting/不重复应用
                if self._already_applied(task):
                    self._report_applied_again(task)
                    continue
                if task.get("type") == "ota":
                    if not ota_ok:
                        self._report_waiting(task, ota_category)
                        continue
                elif mode is None:
                    self._report_waiting(task, category)
                    continue
                self._content_in_progress.add(task_id)
                try:
                    if task.get("type") == "ota":
                        self._apply_ota_task(task, vehicle_parked)
                    else:
                        self._apply_content_task(
                            task, mode, vehicle_parked)
                except Exception as e:  # 单任务失败不影响其他任务/心跳
                    log(f"内容任务 {task_id} 处理异常：{e}")
                    self._report_content_result(
                        task["id"], "failed",
                        f"应用失败：{e}，旧内容保留")
                    self.content_waiting.pop(task_id, None)
                    self.save_state()
                finally:
                    self._content_in_progress.discard(task_id)
        finally:
            self._content_lock.release()

    def _validate_content_task(self, task):
        """校验任务结构，返回 (type, [(filename, size, sha256, url)])。"""
        ctype = task.get("type")
        if ctype not in CONTENT_TYPES:
            raise ContentError(f"不认识的内容类型 {ctype}，已拒绝")
        _subdir, _drive, exts, max_bytes = CONTENT_TYPES[ctype]
        files = task.get("files")
        if not isinstance(files, list) or not files \
                or len(files) > CONTENT_MAX_FILES:
            raise ContentError("任务文件列表不合法，已拒绝")
        validated, seen_names = [], set()
        for entry in files:
            if not isinstance(entry, dict):
                raise ContentError("任务文件信息不合法，已拒绝")
            filename = validate_content_filename(
                entry.get("filename"), exts)
            # 车载盘是 exFAT，不分大小写，同名文件互相覆盖，必须拒
            if filename.lower() in seen_names:
                raise ContentError("任务里有重名文件，已拒绝")
            seen_names.add(filename.lower())
            size = entry.get("size")
            if not isinstance(size, int) or isinstance(size, bool) \
                    or size <= 0:
                raise ContentError(f"{filename} 大小不合法，已拒绝")
            if size > max_bytes:
                raise ContentError(
                    f"{filename} 超过大小上限，已拒绝")
            sha = str(entry.get("sha256") or "").lower()
            if not SHA256_RE.match(sha):
                raise ContentError(f"{filename} 校验值不合法，已拒绝")
            url = entry.get("url")
            if url is not None and not str(url).startswith(
                    CONTENT_URL_PREFIX):
                raise ContentError("下载地址不合法，已拒绝")
            validated.append((filename, size, sha, url))
        if ctype == "lockchime" and len(validated) != 1:
            raise ContentError("锁车提示音只能是一个文件，已拒绝")
        return ctype, validated

    def _download_content_files(self, task_id, files):
        """逐文件下载并校验 size+sha256，返回 [(filename, bytes)]。

        任一失败抛 ContentError，此时还没写任何母版文件。
        """
        downloaded = []
        for filename, size, sha, url in files:
            try:
                if url:
                    data = self.content_downloader(url, size)
                else:
                    data, returned_name = self.content_file_fetcher(
                        task_id, size)
                    if returned_name and \
                            str(returned_name) != filename:
                        raise ContentError(
                            "服务器返回的文件名对不上，已拒绝")
            except ContentError:
                raise
            except Exception as e:
                raise ContentError(f"{filename} 下载失败：{e}")
            if len(data) != size:
                raise ContentError(
                    f"{filename} 大小对不上（应 {size} 字节，"
                    f"实 {len(data)} 字节），已拒绝，旧内容保留")
            if _sha256_hex(data) != sha:
                raise ContentError(
                    f"{filename} 校验对不上，已拒绝，旧内容保留")
            downloaded.append((filename, data))
        return downloaded

    def _content_destinations(self, ctype, downloaded):
        """算每个文件的母版目标路径和缓存相对路径。"""
        subdir, _drive, _exts, _max = CONTENT_TYPES[ctype]
        content_dir = Path(self.cfg.get("content_dir")
                           or DEFAULT_CONFIG["content_dir"])
        dests = []
        for filename, data in downloaded:
            if ctype == "lockchime":
                rel = Path("LockChime.wav")
            else:
                rel = Path(subdir) / filename
            dests.append((content_dir / rel, rel, data))
        return content_dir, dests

    def _write_content_master(self, task_id, content_dir, dests):
        """备份旧文件后原子写入母版。返回 (staging_dir, backups)。

        backups: [(目标路径, 备份路径或 None)]，None 表示原来
        没有这个文件。staging 在母版目录的上一级，备份/临时
        文件绝不进 teslausb-lite 同步范围。任一步失败抛异常，
        调用方用 _restore_content_master 恢复。
        """
        safe_id = re.sub(r"[^A-Za-z0-9_-]", "_", str(task_id))[:40]
        staging = content_dir.parent / ".tehappy-content-staging" / \
            f"{safe_id}-{os.getpid()}"
        staging.mkdir(parents=True, exist_ok=True)
        # 新文件属主尽量跟母版目录一致（daemon 是 root，车主
        # 之后手动管理文件不用 sudo）；母版目录还不存在时跟
        # 上一级目录一致并建好它
        try:
            owner = (content_dir if content_dir.exists()
                     else content_dir.parent).stat()
            uid_gid = (owner.st_uid, owner.st_gid)
        except OSError:
            uid_gid = None
        if not content_dir.exists():
            content_dir.mkdir(parents=True, exist_ok=True)
            if uid_gid:
                try:
                    os.chown(content_dir, *uid_gid)
                except OSError:
                    pass
        backups = []
        try:
            for index, (dest, _rel, data) in enumerate(dests):
                if not dest.parent.exists():
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    if uid_gid:
                        try:
                            os.chown(dest.parent, *uid_gid)
                        except OSError:
                            pass
                backup = None
                if dest.exists():
                    backup = staging / f"backup-{index}"
                    shutil.copyfile(dest, backup)
                backups.append((dest, backup))
                tmp = staging / f"new-{index}"
                with open(tmp, "wb") as fh:
                    fh.write(data)
                    fh.flush()
                    os.fsync(fh.fileno())
                os.chmod(tmp, 0o644)
                if uid_gid:
                    try:
                        os.chown(tmp, *uid_gid)
                    except OSError:
                        pass
                os.replace(tmp, dest)  # 同文件系统原子替换
                _fsync_dir(dest.parent)
        except BaseException:
            # 写到一半失败：已写的恢复旧文件、没写的保持原样，
            # staging 清掉，再把失败抛给调用方回报
            self._restore_content_master(backups)
            shutil.rmtree(staging, ignore_errors=True)
            raise
        return staging, backups

    def _restore_content_master(self, backups):
        """恢复备份：原来有的换回旧文件，原来没有的删掉新文件。"""
        errors = []
        for dest, backup in reversed(backups):
            try:
                if backup is not None and Path(backup).exists():
                    tmp = Path(backup).with_name(
                        Path(backup).name + ".restore")
                    shutil.copyfile(backup, tmp)
                    os.replace(tmp, dest)
                elif backup is None:
                    dest.unlink(missing_ok=True)
                _fsync_dir(dest.parent)
            except OSError as e:
                errors.append(f"{dest.name} 恢复失败：{e}")
                log(f"警告：内容恢复失败 {dest}：{e}")
        return errors

    def _wait_content_cache(self, ctype, dests, files):
        """轮询 teslausb-lite content 缓存，校验和一致返回 True。

        最多约 75 秒（config 可调，测试用小值）；超时返回
        False，调用方如实回报同步已触发、等待盒子完成。
        """
        _subdir, drive, _exts, _max = CONTENT_TYPES[ctype]
        state_dir = Path(self.cfg.get("teslausb_state_dir")
                         or DEFAULT_CONFIG["teslausb_state_dir"])
        cache_dir = state_dir / "content" / drive
        expected = [(cache_dir / rel, sha)
                    for (_dest, rel, _data), (_fn, _sz, sha, _url)
                    in zip(dests, files)]
        timeout = float(self.cfg.get(
            "content_poll_timeout_sec", CONTENT_POLL_TIMEOUT_SEC))
        interval = float(self.cfg.get(
            "content_poll_interval_sec", CONTENT_POLL_INTERVAL_SEC))
        deadline = time.monotonic() + max(0.0, timeout)
        while True:
            try:
                if all(path.is_file() and _file_sha256(path) == sha
                       for path, sha in expected):
                    return True
            except OSError:
                pass
            if time.monotonic() >= deadline:
                return False
            self.sleeper(min(interval,
                             max(0.0, deadline - time.monotonic())))

    def _already_applied(self, task):
        """任务已成功应用过且文件校验值相同（校验不过算没应用）。"""
        try:
            if task.get("type") == "ota":
                _target, files = self._validate_ota_task(task)
            else:
                _ctype, files = self._validate_content_task(task)
        except ContentError:
            return False
        return self.content_applied.get(str(task["id"])) == \
            sorted(sha for _fn, _sz, sha, _url in files)

    # -- 远程更新 OTA（v1.4.0） --

    def _validate_ota_task(self, task):
        """校验 OTA 任务，返回 (target_version, files)。

        只认两个程序文件名、静态站 app/box/ 地址、目标版本比
        当前新；任何不对都拒绝，绝不替换。
        """
        target = str(task.get("target_version") or "").strip()
        target_tuple = _version_tuple(target)
        if target_tuple is None:
            raise ContentError("更新版本不对，已拒绝，旧版保留")
        if target_tuple <= _version_tuple(VERSION):
            raise ContentError(
                f"盒子已经是 v{VERSION}，不用更新到 v{target}")
        files = task.get("files")
        if not isinstance(files, list) or not files \
                or len(files) > len(OTA_FILES):
            raise ContentError("更新文件列表不合法，已拒绝，旧版保留")
        validated, seen = [], set()
        for entry in files:
            if not isinstance(entry, dict):
                raise ContentError("更新文件信息不合法，已拒绝，旧版保留")
            filename = str(entry.get("filename") or "")
            if filename not in OTA_FILES or filename in seen:
                raise ContentError(
                    "更新文件不在允许名单，已拒绝，旧版保留")
            seen.add(filename)
            size = entry.get("size")
            if not isinstance(size, int) or isinstance(size, bool) \
                    or size <= 0 or size > OTA_MAX_FILE_BYTES:
                raise ContentError(
                    f"{filename} 大小不合法，已拒绝，旧版保留")
            sha = str(entry.get("sha256") or "").lower()
            if not SHA256_RE.match(sha):
                raise ContentError(
                    f"{filename} 校验值不合法，已拒绝，旧版保留")
            url = entry.get("url")
            if not str(url or "").startswith(OTA_URL_PREFIX):
                raise ContentError("更新下载地址不合法，已拒绝，旧版保留")
            validated.append((filename, size, sha, url))
        if "tehappy_pi.py" not in seen:
            raise ContentError("更新包缺主程序，已拒绝，旧版保留")
        return target, validated

    def _ota_pending_path(self):
        return self.program_dir / OTA_PENDING_NAME

    def _clear_ota_pending_if_current(self):
        """新版首次心跳成功后清掉待确认标记，看门狗就不会回滚。"""
        try:
            data = json.loads(
                self._ota_pending_path().read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return
        if str(data.get("target_version") or "") == VERSION:
            try:
                self._ota_pending_path().unlink()
            except OSError:
                pass
            log(f"远程更新 v{VERSION} 已确认上线")

    def _schedule_ota_watchdog(self, backup_dir):
        """90 秒后新版还没心跳确认就自动回滚旧版（独立 systemd 单元）。

        调度失败不挡更新：语法/版本已预检，重启失败还有即时回滚。
        """
        script = self.program_dir / ".ota-rollback.sh"
        pending = self._ota_pending_path()
        lines = [
            "#!/bin/sh",
            f"if [ -f '{pending}' ]; then",
        ]
        for name in OTA_FILES:
            lines.append(
                f"  [ -f '{backup_dir}/{name}' ] && "
                f"cp -f '{backup_dir}/{name}' "
                f"'{self.program_dir}/{name}'")
        lines += [
            f"  rm -f '{pending}'",
            "  systemctl restart tehappy-pi",
            "fi",
            "",
        ]
        try:
            script.write_text("\n".join(lines), encoding="utf-8")
            os.chmod(script, 0o700)
            result = self.ota_runner(
                ["systemd-run", "--unit",
                 f"tehappy-ota-rollback-{os.getpid()}",
                 "--on-active=90s", "/bin/sh", str(script)], 15)
            if result.returncode != 0:
                log("OTA 回滚看门狗调度失败，靠重启结果即时回滚")
        except Exception as e:
            log(f"OTA 回滚看门狗调度失败：{e}")

    def _restore_ota_backup(self, backup_dir):
        for name in OTA_FILES:
            backup = backup_dir / name
            if backup.is_file():
                shutil.copyfile(backup, self.program_dir / name)
        try:
            self._ota_pending_path().unlink()
        except OSError:
            pass

    def _apply_ota_task(self, task, vehicle_parked=None):
        """下载→校验→备份→语法检查→原子替换→回报→重启。

        任一步失败恢复旧版并回报 failed；不碰 config/授权码/
        配对码/teslausb-lite。返回 applied|failed|waiting。
        """
        task_id = str(task["id"])
        raw_id = task["id"]
        try:
            target, files = self._validate_ota_task(task)
        except ContentError as e:
            self._report_content_result(raw_id, "failed", str(e))
            self.content_waiting.pop(task_id, None)
            self.save_state()
            return "failed"
        # 先回报下载中，app 进度条如实走下载步（旧 Worker 不认
        # downloading 会拒报，不影响继续下载/应用）
        self._report_content_result(
            raw_id, "downloading", f"正在下载盒子更新 v{target}")
        downloaded = []
        try:
            for filename, size, sha, url in files:
                try:
                    data = self.ota_downloader(url, size)
                except ContentError:
                    raise
                except Exception as e:
                    raise ContentError(f"{filename} 下载失败：{e}")
                if len(data) != size:
                    raise ContentError(
                        f"{filename} 大小对不上，已拒绝，旧版保留")
                if _sha256_hex(data) != sha:
                    raise ContentError(
                        f"{filename} 校验对不上，已拒绝，旧版保留")
                # 语法检查：编译不过绝不替换
                try:
                    compile(data.decode("utf-8"), filename, "exec")
                except (UnicodeDecodeError, SyntaxError) as e:
                    raise ContentError(
                        f"{filename} 语法检查没通过（{e}），"
                        "已拒绝，旧版保留")
                downloaded.append((filename, data))
            # 主程序版本必须与任务目标一致，防下错包
            main_data = dict(downloaded)["tehappy_pi.py"].decode(
                "utf-8")
            match = re.search(
                r'^VERSION\s*=\s*"([^"]+)"', main_data, re.M)
            if not match or match.group(1) != target:
                raise ContentError(
                    "更新包版本对不上，已拒绝，旧版保留")
        except ContentError as e:
            self._report_content_result(raw_id, "failed", str(e))
            self.content_waiting.pop(task_id, None)
            self.save_state()
            return "failed"
        self._report_content_result(
            raw_id, "downloaded",
            f"盒子更新 v{target} 已下载并校验通过，正在应用")
        self.content_waiting.pop(task_id, None)
        # 下载期间车可能开走：替换前复查家里/停好
        allowed, category = ota_apply_allowed(
            self._network_now(), vehicle_parked, self.now_fn())
        if not allowed:
            self._report_waiting(task, category)
            return "waiting"
        backup_dir = self.program_dir / \
            f".ota-backup-{VERSION}-{int(self.now_fn())}"
        try:
            backup_dir.mkdir(parents=True, exist_ok=True)
            for name in OTA_FILES:
                current = self.program_dir / name
                if current.is_file():
                    shutil.copyfile(current, backup_dir / name)
            # 待确认标记：新版心跳成功才清，看门狗据此回滚
            self._ota_pending_path().write_text(json.dumps({
                "task_id": task_id, "target_version": target,
                "backup_dir": str(backup_dir)}), encoding="utf-8")
            for filename, data in downloaded:
                dest = self.program_dir / filename
                tmp = self.program_dir / f".{filename}.ota-tmp"
                tmp.write_bytes(data)
                os.chmod(tmp, 0o644)
                os.replace(tmp, dest)
            _fsync_dir(self.program_dir)
        except OSError as e:
            self._restore_ota_backup(backup_dir)
            self._report_content_result(
                raw_id, "failed",
                f"更新写入失败（{e}），已回滚旧版 v{VERSION}")
            self.save_state()
            return "failed"
        self.content_applied[task_id] = sorted(
            sha for _fn, _sz, sha, _url in files)
        self.save_state()
        self._schedule_ota_watchdog(backup_dir)
        # 先回报 applied 再重启：重启会杀掉本进程，回报必须在前；
        # 新版上线由下一次心跳的版本号确认，失败看门狗回滚。
        self._report_content_result(
            raw_id, "applied",
            f"盒子已更新到 v{target}，正在重启，"
            "稍后 app 显示新版本号就是成功")
        try:
            result = self.ota_runner(
                ["systemctl", "restart", "tehappy-pi"], 30)
            if result.returncode != 0:
                raise OSError(
                    (result.stderr or "重启服务失败").strip()[:120])
        except Exception as e:
            # 重启命令本身失败（进程还活着）：立刻回滚旧版再重启
            log(f"OTA 重启失败，回滚旧版：{e}")
            self._restore_ota_backup(backup_dir)
            self.content_applied.pop(task_id, None)
            self.save_state()
            self._report_content_result(
                raw_id, "failed",
                f"更新后重启失败（{e}），已回滚旧版 v{VERSION}")
            try:
                self.ota_runner(
                    ["systemctl", "restart", "tehappy-pi"], 30)
            except Exception:
                pass
            return "failed"
        return "applied"

    def _report_applied_again(self, task):
        title = task.get("title") or task.get("type") or task["id"]
        self._report_content_result(
            task["id"], "applied", f"「{title}」已应用到车载盘")
        if self.content_waiting.pop(str(task["id"]), None) is not None:
            self.save_state()

    def _apply_content_task(self, task, mode, vehicle_parked=None):
        """校验→（出外先查忙/镜像）→下载→复查→按模式应用。

        返回 "applied"|"failed"|"waiting"。
        """
        task_id = str(task["id"])  # 内部状态键
        raw_id = task["id"]  # 回报时保留服务器给的原类型
        title = task.get("title") or task.get("type") or task_id
        try:
            ctype, files = self._validate_content_task(task)
        except ContentError as e:
            self._report_content_result(raw_id, "failed", str(e))
            self.content_waiting.pop(task_id, None)
            self.save_state()
            return "failed"
        # 已应用过且校验值相同：只补报 applied，不重复断盘
        if self._already_applied(task):
            self._report_applied_again(task)
            return "applied"
        if mode == "away":
            # 下载前先查：盒子忙（录像快照/teslausb-lite 自己的
            # 快照在用）或内容镜像找不到，就别白下载/别停服务
            precheck = self._away_precheck(ctype)
            if precheck is not None:
                kind, detail = precheck
                if kind == "waiting":
                    self._report_waiting(task, detail)
                    return "waiting"
                self._report_content_result(raw_id, "failed", detail)
                self.content_waiting.pop(task_id, None)
                self.save_state()
                return "failed"
        try:
            downloaded = self._download_content_files(task_id, files)
        except ContentError as e:
            self._report_content_result(raw_id, "failed", str(e))
            self.content_waiting.pop(task_id, None)
            self.save_state()
            return "failed"
        self._report_content_result(
            raw_id, "downloaded",
            f"「{title}」已下载并校验通过，正在应用")
        # 已回报 downloaded，旧 waiting 标记作废：接下来若要
        # 等待必须重新回报，不能被去重吞掉
        self.content_waiting.pop(task_id, None)
        # 下载期间情况可能变（离开家/车开走/停车状态过期）：
        # 写盘前复查网络+停车状态时效。模式可切换（出外下载
        # 完到家了走 home，在家下载完出门连星链/热点停好走
        # away）；两种都不满足就停下等待，绝不断盘。
        mode, category = content_apply_mode(
            self._network_now(), vehicle_parked, self.now_fn())
        if mode is None:
            self._report_waiting(task, category)
            return "waiting"
        if mode == "away":
            return self._apply_away_task(
                task, ctype, files, downloaded, title)
        return self._apply_home_task(
            task, ctype, files, downloaded, title)

    def _apply_home_task(self, task, ctype, files, downloaded, title):
        """在家应用：写母版 + rescan（v1.2.0 逻辑不变）。"""
        task_id = str(task["id"])
        raw_id = task["id"]
        content_dir, dests = self._content_destinations(
            ctype, downloaded)
        staging, backups = None, []
        try:
            staging, backups = self._write_content_master(
                task_id, content_dir, dests)
        except OSError as e:
            self._restore_content_master(backups)
            self._report_content_result(
                raw_id, "failed",
                f"写入盒子失败：{e}，旧内容保留")
            if staging is not None:
                shutil.rmtree(staging, ignore_errors=True)
            return "failed"
        try:
            # rescan 只被 teslausb-lite 的 home loop 拾取，在家时
            # 车载盘短暂断开更新；命令本身失败就恢复旧内容
            try:
                res = self.content_runner(
                    ["teslausb-lite", "rescan"], 45)
                rescan_ok = getattr(res, "returncode", 1) == 0
                detail = ((getattr(res, "stderr", "") or "")
                          + (getattr(res, "stdout", "") or "")).strip()
            except Exception as e:
                rescan_ok, detail = False, str(e)
            if not rescan_ok:
                errors = self._restore_content_master(backups)
                message = "触发同步失败，旧内容保留"
                if detail:
                    message += f"（{detail.splitlines()[-1][:120]}）"
                if errors:
                    message += "；" + "；".join(errors)
                self._report_content_result(raw_id, "failed", message)
                return "failed"
            confirmed = self._wait_content_cache(ctype, dests, files)
            self.content_applied[task_id] = sorted(
                sha for _fn, _sz, sha, _url in files)
            self.save_state()
            if confirmed:
                self._report_content_result(
                    raw_id, "applied",
                    f"「{title}」已同步到盒子，车载盘短暂断开"
                    f"更新后生效")
            else:
                # 如实说：同步已触发，但没在时限内确认完成，
                # 不假装已确认。母版已写好，盒子会完成同步。
                self._report_content_result(
                    raw_id, "applied",
                    f"「{title}」同步已触发，等待盒子完成")
            return "applied"
        finally:
            if staging is not None:
                shutil.rmtree(staging, ignore_errors=True)

    # -- 出外停车应用：停服务写内容盘镜像 --

    def _content_cmd(self, argv, timeout=30):
        """跑内容相关系统命令，返回 (returncode, 输出尾巴)。

        命令跑不起来/超时 returncode 为 None，绝不抛异常。
        """
        try:
            res = self.content_runner(argv, timeout)
        except Exception as e:
            return None, str(e)
        detail = ((getattr(res, "stderr", "") or "")
                  + (getattr(res, "stdout", "") or "")).strip()
        return getattr(res, "returncode", None), detail

    def _content_image_path(self, drive):
        """内容盘镜像路径。只认白名单盘名，cam 绝不碰。"""
        if drive not in CONTENT_DRIVES:
            raise ContentError(f"不允许写 {drive} 盘，已拒绝")
        state_dir = Path(self.cfg.get("teslausb_state_dir")
                         or DEFAULT_CONFIG["teslausb_state_dir"])
        return state_dir / f"{drive}.img"

    def _content_busy(self):
        """录像快照/teslausb-lite 自己的快照在用时算忙。

        停服务会和它们打架；忙就排队等待，稍后自动重试，
        不停服务、不断盘。
        """
        cfg = self.cfg
        checks = (
            ["dmsetup", "info", OWN_SNAP_DM],
            ["dmsetup", "info", cfg["upstream_snap_dm"]],
            ["mountpoint", "-q", cfg["snapshot_mount"]],
            ["mountpoint", "-q", cfg["upstream_snap_mount"]],
            ["mountpoint", "-q", cfg["upstream_work_mount"]],
            ["mountpoint", "-q",
             cfg.get("content_mount")
             or DEFAULT_CONFIG["content_mount"]],
        )
        for argv in checks:
            rc, _detail = self._content_cmd(argv, timeout=15)
            if rc == 0:
                return True
        return False

    def _service_state(self):
        """teslausb-lite 服务状态字符串，确认不了返回 None。

        active/inactive/failed/activating/deactivating；
        命令跑不起来/输出不认识一律 None，调用方拒绝写盘
        （确认不了车载盘是不是还接在车上，绝不冒险挂镜像）。
        """
        service = self.cfg.get("teslausb_service") \
            or DEFAULT_CONFIG["teslausb_service"]
        rc, detail = self._content_cmd(
            ["systemctl", "is-active", service], timeout=15)
        if rc is None:
            return None
        state = detail.strip().splitlines()[0].strip().lower() \
            if detail.strip() else ""
        if state in ("active", "inactive", "failed",
                     "activating", "deactivating"):
            return state
        if rc == 0:
            return "active"
        if rc == 3:
            return "inactive"
        return None

    def _service_active(self):
        """服务是否在运行：True/False，确认不了/过渡中 None。"""
        state = self._service_state()
        if state == "active":
            return True
        if state in ("inactive", "failed"):
            return False
        return None

    def _away_precheck(self, ctype):
        """出外应用下载前检查。返回 None 可继续，或
        ("waiting", 原因类别) / ("failed", 说明)。"""
        _subdir, drive, _exts, _max = CONTENT_TYPES[ctype]
        try:
            image = self._content_image_path(drive)
        except ContentError as e:
            return "failed", str(e)
        if not image.is_file():
            return "failed", (f"找不到{drive}内容盘镜像，"
                              f"无法应用，旧内容保留")
        if self._content_busy():
            return "waiting", "busy"
        state = self._service_state()
        if state in ("activating", "deactivating"):
            return "waiting", "busy"
        if state is None:
            return "failed", ("确认不了车载盘服务状态，"
                              "为安全先不应用，旧内容保留")
        return None

    def _mount_content_image(self, drive):
        """挂载内容盘镜像（读写）。返回 (loop设备或None, 挂载点)。

        镜像带分区表（和录像盘一样，partx 读分区起始扇区，
        losetup 偏移挂分区）；读不到分区就当裸 exFAT 镜像
        直接 loop 挂。挂载前 fsck.exfat -p 预检（只修小
        问题，和录像快照同一做法）。任一步失败抛
        ContentError 并清理已建的 loop。
        """
        image = self._content_image_path(drive)
        mount = Path(self.cfg.get("content_mount")
                     or DEFAULT_CONFIG["content_mount"])
        mount.mkdir(parents=True, exist_ok=True)
        rc, _detail = self._content_cmd(
            ["mountpoint", "-q", str(mount)], timeout=15)
        if rc == 0:
            raise ContentError("内容盘挂载点已被占用，先不应用")
        loop = None
        try:
            rc, detail = self._content_cmd(
                ["partx", "-g", "-o", "START", "-n", "1",
                 str(image)], timeout=30)
            start = detail.strip().splitlines()[-1].strip() \
                if detail.strip() else ""
            if rc == 0 and start.isdigit() and int(start) > 0:
                rc, detail = self._content_cmd(
                    ["losetup", "-f", "--show", "-o",
                     str(int(start) * 512), str(image)], timeout=30)
                loop = detail.strip().splitlines()[-1].strip() \
                    if detail.strip() else ""
                if rc != 0 or not LOOP_RE.match(loop):
                    raise ContentError("内容盘镜像打开失败，旧内容保留")
                rc, _detail = self._content_cmd(
                    ["fsck.exfat", "-p", loop], timeout=180)
                if rc not in (0, 1):
                    log(f"内容盘 fsck 退出码 {rc}，继续尝试挂载")
                rc, detail = self._content_cmd(
                    ["mount", "-t", "exfat", "-o", "rw",
                     loop, str(mount)], timeout=60)
            else:
                rc, detail = self._content_cmd(
                    ["mount", "-t", "exfat", "-o", "loop,rw",
                     str(image), str(mount)], timeout=60)
            if rc != 0:
                tail = detail.splitlines()[-1][:120] if detail else ""
                raise ContentError(
                    f"内容盘挂载失败，旧内容保留（{tail}）")
            return loop, mount
        except BaseException:
            if loop:
                self._content_cmd(["losetup", "-d", loop], timeout=30)
            raise

    def _unmount_content_image(self, loop, mount):
        """卸载内容镜像并拆 loop。成功 True；卸载不掉 False。

        卸载失败重试 3 次（先 sync）；还失败就如实返回
        False，调用方绝不在镜像还挂着读写时重启服务把盘
        接回车（会写坏文件系统）。
        """
        for _attempt in range(3):
            os.sync()
            rc, _detail = self._content_cmd(
                ["umount", str(mount)], timeout=60)
            if rc == 0:
                if loop:
                    self._content_cmd(
                        ["losetup", "-d", loop], timeout=30)
                return True
            self.sleeper(1)
        log(f"警告：内容盘卸载失败 {mount}，不重启车载盘服务，"
            f"请尽快检查盒子")
        return False

    def _write_image_and_cache(self, staging, drive, mount,
                               dests, files):
        """把新文件写进内容镜像 + content 缓存，读回校验。

        镜像内相对路径与母版一致（Wraps/…、LockChime.wav、
        Boombox/…、Music/…），缓存是 teslausb_state_dir/
        content/<盘名>/<相对路径>。先备份旧文件到 staging，
        新文件写临时名再原子替换；任一步失败恢复镜像和
        缓存的旧文件再抛异常。缓存必须同步更新，否则回家
        rescan 会把旧母版/旧缓存同步回来覆盖新内容。
        """
        state_dir = Path(self.cfg.get("teslausb_state_dir")
                         or DEFAULT_CONFIG["teslausb_state_dir"])
        cache_dir = state_dir / "content" / drive
        backups = []  # (目标路径, 备份路径|None原来没有|False非文件)
        try:
            for index, ((_dest, rel, data),
                        (_fn, _size, sha, _url)) in enumerate(
                            zip(dests, files)):
                for kind, dest in (("image", mount / rel),
                                   ("cache", cache_dir / rel)):
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    backup = None
                    if dest.is_file():
                        backup = staging / f"{kind}-backup-{index}"
                        shutil.copyfile(dest, backup)
                    elif dest.exists():
                        backups.append((dest, False))
                        raise ContentError(
                            f"车载盘上 {rel} 不是普通文件，"
                            f"先不应用，旧内容保留")
                    backups.append((dest, backup))
                    # 清掉上次崩溃可能留在盘上的本程序临时文件
                    for stale in dest.parent.glob(".tehappy-new-*"):
                        try:
                            stale.unlink()
                        except OSError:
                            pass
                    tmp = dest.parent / \
                        f".tehappy-new-{os.getpid()}-{index}"
                    with open(tmp, "wb") as fh:
                        fh.write(data)
                        fh.flush()
                        os.fsync(fh.fileno())
                    os.chmod(tmp, 0o644)
                    os.replace(tmp, dest)
                    _fsync_dir(dest.parent)
                    if _file_sha256(dest) != sha:
                        raise ContentError(
                            f"{rel} 写入后校验对不上，旧内容保留")
            os.sync()
        except BaseException:
            for dest, backup in reversed(backups):
                try:
                    if backup is False:
                        continue
                    if backup is not None and Path(backup).exists():
                        tmp = Path(backup).with_name(
                            Path(backup).name + ".restore")
                        shutil.copyfile(backup, tmp)
                        os.replace(tmp, dest)
                    elif backup is None:
                        dest.unlink(missing_ok=True)
                    _fsync_dir(dest.parent)
                except OSError as e:
                    log(f"警告：内容恢复失败 {dest}：{e}")
            os.sync()
            raise

    def _ensure_service_started(self):
        """确保 teslausb-lite 服务在运行。成功 True。

        已在运行直接 True；没运行就 start，失败等 2 秒
        再试一次。停过服务后 finally 必走这里。
        """
        if self._service_active() is True:
            return True
        service = self.cfg.get("teslausb_service") \
            or DEFAULT_CONFIG["teslausb_service"]
        for attempt in range(2):
            rc, detail = self._content_cmd(
                ["systemctl", "start", service], timeout=120)
            if rc == 0:
                # start 返回后服务可能还在 activating，
                # 等它真的 active 再算成功（最多约 10 秒）
                for _poll in range(6):
                    if self._service_active() is True:
                        return True
                    self.sleeper(2)
            log(f"警告：teslausb-lite 服务启动失败"
                f"（第 {attempt + 1} 次）：{detail[:120]}")
            if attempt == 0:
                self.sleeper(2)
        return False

    def _apply_away_task(self, task, ctype, files, downloaded,
                             title):
        """出外停车应用：停服务→写内容镜像→卸载→必重启服务。

        母版、镜像、content 缓存三处一起更新、一起回滚。
        停服务期间全部车载盘断开、录像暂停（几十秒），
        这是真写进车载盘的代价，applied 说明里如实写。
        """
        task_id = str(task["id"])
        raw_id = task["id"]
        _subdir, drive, _exts, _max = CONTENT_TYPES[ctype]
        # 写母版前再查一次忙（下载期间可能开始录像扫描/
        # 服务进入启停过渡状态）
        if self._content_busy() or self._service_state() in (
                "activating", "deactivating"):
            self._report_waiting(task, "busy")
            return "waiting"
        content_dir, dests = self._content_destinations(
            ctype, downloaded)
        staging, backups = None, []
        try:
            staging, backups = self._write_content_master(
                task_id, content_dir, dests)
        except OSError as e:
            self._restore_content_master(backups)
            self._report_content_result(
                raw_id, "failed",
                f"写入盒子失败：{e}，旧内容保留")
            if staging is not None:
                shutil.rmtree(staging, ignore_errors=True)
            return "failed"

        service = self.cfg.get("teslausb_service") \
            or DEFAULT_CONFIG["teslausb_service"]
        stop_attempted = False
        was_active = None
        loop, mount = None, None
        unmounted = True
        mount_stuck = False
        applied = False
        written = False
        error = None
        start_ok = True
        try:
            was_active = self._service_active()
            if was_active is None:
                raise ContentError(
                    "确认不了车载盘服务状态，为安全先不应用")
            if was_active:
                # 停服务：车载盘全部断开、录像暂停，直到重启
                stop_attempted = True
                rc, detail = self._content_cmd(
                    ["systemctl", "stop", service], timeout=120)
                if rc != 0:
                    tail = detail.splitlines()[-1][:120] \
                        if detail else ""
                    raise ContentError(
                        f"车载盘服务停不下来，先不应用（{tail}）")
            # 服务停了镜像还被 loop 占用 = 可能还接在车上，
            # 绝不挂载读写，宁可失败保留旧内容。停服务后
            # loop 释放可能慢几秒，先等一等再判占用。
            image = self._content_image_path(drive)
            for attempt in range(6):
                rc, detail = self._content_cmd(
                    ["losetup", "-j", str(image)], timeout=30)
                if not (rc == 0 and detail.strip()):
                    break
                if attempt < 5:
                    self.sleeper(1)
            else:
                raise ContentError(
                    "内容盘镜像还被占用，先不应用，旧内容保留")
            loop, mount = self._mount_content_image(drive)
            unmounted = False
            self._write_image_and_cache(
                staging, drive, mount, dests, files)
            written = True
            if not self._unmount_content_image(loop, mount):
                mount_stuck = True
                raise ContentError(
                    "内容已写入但车载盘卸载失败，服务没有重启"
                    "（录像暂停），请尽快检查盒子")
            unmounted = True
            loop, mount = None, None
            applied = True
        except Exception as e:
            error = e
            if not written:
                # 镜像/缓存已在 _write_image_and_cache 内恢复，
                # 这里恢复母版，三处一起回到旧内容。已写成功
                # 只是卸载失败时不恢复母版，保持三处一致。
                self._restore_content_master(backups)
        finally:
            # finally 保证：先卸载干净，再重启服务。卸载不掉
            # 时不重启（镜像还挂着读写接回车会写坏盘），
            # 上面已如实回报请尽快检查。
            if mount is not None and not unmounted:
                if self._unmount_content_image(loop, mount):
                    unmounted = True
                else:
                    mount_stuck = True
            if stop_attempted and not mount_stuck:
                start_ok = self._ensure_service_started()
            if staging is not None:
                shutil.rmtree(staging, ignore_errors=True)

        if written and mount_stuck:
            # 内容三处都已写好，但镜像卸载不掉、服务没重启：
            # 录像暂停是大事，如实回报，记 applied 防重复断盘
            self.content_applied[task_id] = sorted(
                sha for _fn, _sz, sha, _url in files)
            self.save_state()
            self._report_content_result(
                raw_id, "failed",
                f"「{title}」已写入车载盘，但卸载失败、"
                f"车载盘服务没有重启，录像暂停，请尽快检查盒子")
            return "failed"
        if applied and start_ok:
            self.content_applied[task_id] = sorted(
                sha for _fn, _sz, sha, _url in files)
            self.save_state()
            if was_active:
                message = (f"「{title}」已同步到车载盘，"
                           f"车载盘短暂断开更新后生效")
            else:
                message = (f"「{title}」已写入车载盘，"
                           f"车载盘服务原本没在运行，"
                           f"服务启动后生效")
            self._report_content_result(raw_id, "applied", message)
            return "applied"
        if applied and not start_ok:
            # 内容写对了但服务没起来：录像暂停是大事，
            # 如实回报 failed 并记 applied 防重复断盘
            self.content_applied[task_id] = sorted(
                sha for _fn, _sz, sha, _url in files)
            self.save_state()
            self._report_content_result(
                raw_id, "failed",
                f"「{title}」已写入车载盘，但车载盘服务重启"
                f"失败，录像暂停，请尽快检查盒子")
            return "failed"
        message = f"同步失败：{error}，旧内容保留"
        if stop_attempted and not mount_stuck and not start_ok:
            message += "；车载盘服务重启也失败，录像暂停，请尽快检查盒子"
        self._report_content_result(raw_id, "failed", message)
        return "failed"

    def _has_configured_network(self):
        """盒子是否已配过网（任一证据成立即算）：本机曾连上 SSID、
        provision.json 有已配网络、NM 有 tehappy-* 连接文件、
        teslausb HOME_SSID 已设。只读名称/存在性，绝不读密码。"""
        if self._ever_connected:
            return True
        try:
            meta = json.loads(
                (self.state_path.parent / "provision.json")
                .read_text(encoding="utf-8"))
            if isinstance(meta.get("networks"), dict) and \
                    meta["networks"]:
                return True
        except (OSError, ValueError, AttributeError):
            pass
        try:
            nm_dir = Path(
                "/etc/NetworkManager/system-connections")
            if any(nm_dir.glob("tehappy-*.nmconnection")):
                return True
        except OSError:
            pass
        try:
            return bool(read_home_ssid())
        except Exception:
            return False

    def _maybe_start_provision(self, network):
        """配网触发：触发文件存在，或从未配过网且连续 3 轮心跳
        无 SSID。已配网盒子短暂断网绝不自动开 TeHappy-Setup
        热点占住 wlan0 10 分钟形成离线环路——只认触发文件
        （app/手动）才开。配网独立线程，密码只在盒子本地。"""
        if network.get("ssid"):
            self._ever_connected = True
            self._no_network_rounds = 0
        else:
            self._no_network_rounds += 1
        if self._provision_thread and self._provision_thread.is_alive():
            return
        trigger = Path("/var/lib/tehappy-pi/setup-request")
        requested = trigger.exists()
        if not requested and (self._no_network_rounds < 3 or
                              self._has_configured_network()):
            return
        if requested:
            try:
                trigger.unlink()
            except OSError:
                pass
        self._no_network_rounds = 0

        def _run():
            try:
                from tehappy_provision import Provisioner
                Provisioner().run_session()
            except Exception as e:
                log(f"配网模式失败：{e}")

        self._provision_thread = threading.Thread(
            target=_run, daemon=True)
        self._provision_thread.start()

    def reload_access_code(self):
        """配网页保存新授权码后，下一轮心跳自动生效，不用重启服务。
        只认 thd_ 47 位格式；读不到/格式不对保留旧码，绝不打印码。"""
        path = self.cfg.get("_config_path")
        if not path:
            return
        try:
            data = json.loads(Path(path).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return
        code = str(data.get("access_code", "")).strip()
        if valid_access_code(code) and code != self.cfg.get("access_code"):
            self.cfg["access_code"] = code
            log("盒子授权码已更新，本轮心跳验证")

    # -- 后台 worker：扫描/上传/内容任务串行，心跳永不被堵 --
    def _enqueue_bg(self, kind, fn):
        """同类任务只保留最新一份排队（心跳每轮重发内容任务、
        扫描到期重复触发都不会堆积）；worker 线程按需启动。"""
        with self._bg_lock:
            self._bg_jobs = [(k, f) for k, f in self._bg_jobs
                             if k != kind]
            self._bg_jobs.append((kind, fn))
            if self._bg_thread is None or \
                    not self._bg_thread.is_alive():
                self._bg_thread = threading.Thread(
                    target=self._bg_worker, daemon=True,
                    name="tehappy-bg")
                self._bg_thread.start()

    def _bg_worker(self):
        while True:
            with self._bg_lock:
                if not self._bg_jobs:
                    return
                _kind, fn = self._bg_jobs.pop(0)
            try:
                fn()
            except Exception as e:  # 后台失败绝不拖垮心跳
                log(f"后台任务失败（心跳不受影响）：{e}")

    def _join_background(self, timeout=None):
        """等后台队列跑完（测试/关机用；正常运行不调用）。"""
        thread = self._bg_thread
        if thread is not None:
            thread.join(timeout)

    def _maybe_enqueue_scan(self):
        scan_interval = max(
            60, int(self.cfg.get("scan_interval_sec", 300)))
        # 跳过/失败 60 秒就重试，不等满扫描间隔（成功才按间隔）
        if self.scan_status.get("state") in ("skipped", "failed"):
            scan_interval = min(scan_interval, 60)
        if self._last_scan_at is None or \
                time.monotonic() - self._last_scan_at >= scan_interval:
            self._last_scan_at = time.monotonic()
            self._enqueue_bg("scan", self.sync_new_events)

    def report_once(self):
        """心跳优先（v1.6.3）：先发心跳（带上轮扫描结果/事件数），
        再把到期扫描与内容任务排进后台 worker。上传片段再慢、
        内容下载再久，下一轮心跳照常准时发，app 不误判离线。"""
        self.reload_access_code()
        try:
            network = self.network_reader()
        except Exception as e:  # 网络读取失败只降级，心跳照常发
            log(f"网络状态读取失败，本轮上报空网络状态：{e}")
            network = _empty_network()
        self._maybe_start_provision(network)
        if not str(self.cfg.get("access_code") or "").strip():
            log("还没填盒子授权码：连 TeHappy-Setup 打开配网页粘贴"
                "（app 家人页生成），填好自动上线")
            return
        payload = {
            "version": VERSION,
            "cpu_temp_c": cpu_temp_c(),
            "disk_free_gb": disk_free_gb("/"),
            "sentry_events_count": self.last_event_count,
            "starlink": starlink_status(self.cfg),
            "network": network,
            "last_command_result": self.last_result,
            "lightshows": list_lightshows(self.cfg),
            "scan": self.scan_status,
        }
        data = api_post(self.cfg, "/api/pi/report", payload)
        # OTA 新版首次心跳成功：清待确认标记，看门狗不再回滚
        self._clear_ota_pending_if_current()
        try:
            sl = api_post(self.cfg, "/api/starlink/report",
                          starlink_status(self.cfg))
            if sl.get("command"):
                ok, msg = starlink_command(self.cfg, sl["command"])
                self.last_result = {"type": f"starlink_{sl['command']}",
                                    "ok": ok, "message": msg}
                log(f"星链命令 {sl['command']}：{msg}")
        except (urllib.error.URLError, OSError, ValueError) as e:
            log(f"星链上报失败：{e}")
        for command in data.get("commands", []):
            ok, msg = handle_file_command(self.cfg, command)
            self.last_result = {"type": command.get("type"), "ok": ok,
                                "message": msg}
            log(f"命令 {command.get('type')}：{msg}")
        # 手机控制换内容：复用本次心跳响应，不新增轮询；进后台
        # worker 与扫描串行（防快照/写镜像互相打架），心跳先行。
        tasks = data.get("content_tasks")
        parked = data.get("vehicle_parked")
        if tasks:
            self._enqueue_bg(
                "content",
                lambda: self.process_content_tasks(
                    tasks, network, parked))
        self._maybe_enqueue_scan()

    def run(self):
        interval = max(15, int(self.cfg.get("report_interval_sec", 60)))
        log(f"TeHappy 车载盒子启动 v{VERSION}，每 {interval} 秒心跳，"
            f"每 {max(60, int(self.cfg.get('scan_interval_sec', 300)))} "
            f"秒扫描录像")
        while True:
            try:
                self.report_once()
            except Exception as e:  # 心跳循环绝不能因为一次失败退出
                log(f"上报失败（没网？），{interval} 秒后重试：{e}")
            time.sleep(interval)


def main(argv=None):
    argv = argv if argv is not None else sys.argv[1:]
    if argv and argv[0] in ("--setup", "--rotate-setup-code",
                            "--setup-status"):
        from tehappy_provision import Provisioner
        prov = Provisioner()
        if argv[0] == "--rotate-setup-code":
            print("新配对码（只显示这一次，贴到盒子标签上，"
                  "不要发到聊天里）：", prov.rotate_setup_code())
        elif argv[0] == "--setup-status":
            nets = prov.list_networks()
            print("已配网络：" + ("、".join(
                f"{n['kind']}={n['ssid']}" for n in nets) or "无"))
        else:
            code, is_new = prov.ensure_setup_code()
            if is_new:
                print("配对码（只显示这一次，贴到盒子标签上，"
                      "不要发到聊天里）：", code)
            prov.run_session()
        return
    config_path = argv[0] if argv else "/etc/tehappy-pi/config.json"
    cfg = load_config(config_path)
    PiAgent(cfg).run()


if __name__ == "__main__":
    main()
