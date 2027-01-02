#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""TeHappy 车载盒子本地配网（v1.3.1）。

车主密码只从手机经盒子临时热点 TeHappy-Setup 直达盒子，
写入 NetworkManager 系统连接文件（root 600），绝不经过服务器，
绝不写日志。临时热点 WPA2 密码 = 盒子标签配对码（安装时生成、
只显示一次给车主贴标签/保存），配网页再验一次码，防邻居蹭改。
配网 10 分钟超时自动关热点，恢复正常连接。
"""
import hmac
import html
import json
import os
import re
import secrets
import subprocess
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

SETUP_SSID = "TeHappy-Setup"
SETUP_IP = "192.168.4.1"
SETUP_TIMEOUT_SEC = 600
MAX_CODE_ATTEMPTS = 5
KINDS = {  # 类型 -> (连接名, autoconnect 优先级) 家里>星链>热点
    "home": ("tehappy-home", 30),
    "starlink": ("tehappy-starlink", 20),
    "hotspot": ("tehappy-hotspot", 10),
}
CODE_ALPHABET = "ABCDEFGHJKMNPQRSTUVWXYZ23456789"  # 去掉易混字符
# 盒子授权码格式：thd_ + 43 位 base64url，总长 47（app 家人页生成）
ACCESS_CODE_RE = re.compile(r"^thd_[A-Za-z0-9_-]{43}$")


def log(msg):
    print(f"[tehappy-box] {msg}", flush=True)


def generate_setup_code():
    return "".join(secrets.choice(CODE_ALPHABET) for _ in range(10))


def default_runner(argv, timeout=30):
    return subprocess.run(argv, capture_output=True, text=True,
                          timeout=timeout)


class Provisioner:
    def __init__(self, state_dir="/var/lib/tehappy-pi",
                 nm_dir="/etc/NetworkManager/system-connections",
                 code_path="/etc/tehappy-pi/setup-code.txt",
                 teslausb_conf="/etc/teslausb-lite.conf",
                 config_path="/etc/tehappy-pi/config.json",
                 runner=None, iface="wlan0"):
        self.state_dir = Path(state_dir)
        self.nm_dir = Path(nm_dir)
        self.code_path = Path(code_path)
        self.teslausb_conf = Path(teslausb_conf)
        self.config_path = Path(config_path)
        self.runner = runner or default_runner
        self.iface = iface
        self.attempts = 0
        self.finished = threading.Event()
        self._scan_cache = []

    # ---------- 配对码 ----------
    def ensure_setup_code(self):
        """已有不重生；没有才生成。返回 (code, 是否新建)。"""
        try:
            code = self.code_path.read_text().strip()
            if len(code) >= 8:
                return code, False
        except OSError:
            pass
        code = generate_setup_code()
        self.code_path.parent.mkdir(parents=True, exist_ok=True)
        self.code_path.write_text(code + "\n")
        os.chmod(self.code_path, 0o600)
        return code, True

    def rotate_setup_code(self):
        code = generate_setup_code()
        self.code_path.parent.mkdir(parents=True, exist_ok=True)
        self.code_path.write_text(code + "\n")
        os.chmod(self.code_path, 0o600)
        return code

    def check_code(self, given):
        if self.attempts >= MAX_CODE_ATTEMPTS:
            return False
        try:
            real = self.code_path.read_text().strip()
        except OSError:
            return False
        ok = hmac.compare_digest(str(given or "").strip().upper(), real)
        if not ok:
            self.attempts += 1
        return ok

    # ---------- 已配网络（只存名称/类型，绝不存密码） ----------
    @property
    def meta_path(self):
        return self.state_dir / "provision.json"

    def load_meta(self):
        try:
            return json.loads(self.meta_path.read_text())
        except (OSError, ValueError):
            return {"networks": {}}

    def save_meta(self, meta):
        self.state_dir.mkdir(parents=True, exist_ok=True)
        tmp = self.meta_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(meta, ensure_ascii=False))
        os.chmod(tmp, 0o600)
        tmp.replace(self.meta_path)

    def list_networks(self):
        meta = self.load_meta()
        out = []
        for kind, (con, prio) in KINDS.items():
            info = (meta.get("networks") or {}).get(kind)
            if info:
                out.append({"kind": kind, "ssid": info.get("ssid", ""),
                            "priority": prio})
        return out

    # ---------- 盒子授权码（手机直达盒子，不经服务器转发） ----------
    def has_access_code(self):
        try:
            cfg = json.loads(self.config_path.read_text())
        except (OSError, ValueError):
            return False
        return bool(ACCESS_CODE_RE.match(str(cfg.get("access_code", ""))))

    def save_access_code(self, access_code):
        """校验格式后写 config access_code（600，原子替换）。
        码绝不进日志/argv/meta；调用方必须先验标签配对码。"""
        code = str(access_code or "").strip()
        if len(code) != 47 or not ACCESS_CODE_RE.match(code):
            raise ValueError("授权码格式不对，请从 app 家人页复制完整的盒子授权码")
        try:
            cfg = json.loads(self.config_path.read_text())
            if not isinstance(cfg, dict):
                cfg = {}
        except (OSError, ValueError):
            cfg = {}
        cfg["access_code"] = code
        self.config_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.config_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(cfg, ensure_ascii=False, indent=2))
        os.chmod(tmp, 0o600)
        tmp.replace(self.config_path)
        os.chmod(self.config_path, 0o600)
        log("配网已保存盒子授权码（只存盒子，下一轮心跳验证）")
        return {"ok": True}

    # ---------- 扫描 ----------
    def scan(self):
        try:
            r = self.runner(["nmcli", "-t", "-f", "SSID,SIGNAL,SECURITY",
                             "dev", "wifi", "list", "--rescan", "yes"],
                            timeout=25)
            seen, out = set(), []
            for line in (r.stdout or "").splitlines():
                parts = line.rsplit(":", 2)
                if len(parts) != 3:
                    continue
                ssid, signal, security = parts
                ssid = ssid.replace("\\:", ":").strip()
                if not ssid or ssid == SETUP_SSID or ssid in seen:
                    continue
                seen.add(ssid)
                try:
                    sig = int(signal)
                except ValueError:
                    sig = 0
                out.append({"ssid": ssid, "signal": sig,
                            "secured": bool(security.strip()
                                            and security.strip() != "--")})
            out.sort(key=lambda x: -x["signal"])
            if out:
                self._scan_cache = out
            return out or self._scan_cache
        except Exception:
            return self._scan_cache

    # ---------- 保存/删除 ----------
    def save_network(self, kind, ssid, password):
        if kind not in KINDS:
            raise ValueError("类型不对")
        ssid = str(ssid or "").strip()
        if not ssid or len(ssid) > 32 or "\n" in ssid:
            raise ValueError("WiFi 名字不对")
        password = str(password or "")
        if password and not (8 <= len(password) <= 63):
            raise ValueError("WiFi 密码长度不对（8-63 位）")
        con, prio = KINDS[kind]
        self.nm_dir.mkdir(parents=True, exist_ok=True)
        keyfile = self.nm_dir / f"{con}.nmconnection"
        lines = [
            "[connection]", f"id={con}", f"uuid={uuid.uuid4()}",
            "type=wifi", f"interface-name={self.iface}",
            "autoconnect=true", f"autoconnect-priority={prio}", "",
            "[wifi]", "mode=infrastructure", f"ssid={ssid}", "",
        ]
        if password:
            lines += ["[wifi-security]", "key-mgmt=wpa-psk",
                      f"psk={password}", ""]
        lines += ["[ipv4]", "method=auto", "", "[ipv6]",
                  "method=auto", ""]
        tmp = keyfile.with_suffix(".tmp")
        tmp.write_text("\n".join(lines))
        os.chmod(tmp, 0o600)
        tmp.replace(keyfile)
        os.chmod(keyfile, 0o600)
        self.runner(["nmcli", "con", "reload"], timeout=15)
        meta = self.load_meta()
        meta.setdefault("networks", {})[kind] = {"ssid": ssid}
        self.save_meta(meta)
        if kind == "home":
            self._update_home_ssid(ssid)
        log(f"配网已保存 {kind} 网络「{ssid}」（密码只存盒子）")
        return {"kind": kind, "ssid": ssid, "priority": prio}

    def _update_home_ssid(self, ssid):
        """teslausb-lite 靠 HOME_SSID 判断到家，同步更新（无密码）。"""
        try:
            text = self.teslausb_conf.read_text()
        except OSError:
            return
        esc = ssid.replace('"', '')
        if 'HOME_SSID="' in text:
            import re
            text = re.sub(r'HOME_SSID="[^"]*"', f'HOME_SSID="{esc}"',
                          text, count=1)
        else:
            text += f'\nHOME_SSID="{esc}"\n'
        self.teslausb_conf.write_text(text)

    def delete_network(self, kind):
        if kind not in KINDS:
            raise ValueError("类型不对")
        con, _ = KINDS[kind]
        try:
            (self.nm_dir / f"{con}.nmconnection").unlink()
        except OSError:
            pass
        self.runner(["nmcli", "con", "reload"], timeout=15)
        meta = self.load_meta()
        (meta.get("networks") or {}).pop(kind, None)
        self.save_meta(meta)
        log(f"配网已删除 {kind} 网络")
        return True

    # ---------- 临时热点 ----------
    def start_ap(self):
        code, _ = self.ensure_setup_code()
        self.scan()  # 开热点前先扫一遍缓存列表
        self.runner(["nmcli", "con", "delete", "tehappy-setup"],
                    timeout=15)
        # 密码经 keyfile 写入，不进 argv/日志
        self.nm_dir.mkdir(parents=True, exist_ok=True)
        keyfile = self.nm_dir / "tehappy-setup.nmconnection"
        keyfile.write_text("\n".join([
            "[connection]", "id=tehappy-setup", f"uuid={uuid.uuid4()}",
            "type=wifi", f"interface-name={self.iface}",
            "autoconnect=false", "",
            "[wifi]", "mode=ap", f"ssid={SETUP_SSID}", "band=bg", "",
            "[wifi-security]", "key-mgmt=wpa-psk", f"psk={code}", "",
            "[ipv4]", "method=shared", f"address1={SETUP_IP}/24", "",
            "[ipv6]", "method=ignore", ""]))
        os.chmod(keyfile, 0o600)
        self.runner(["nmcli", "con", "reload"], timeout=15)
        r = self.runner(["nmcli", "con", "up", "tehappy-setup"],
                        timeout=40)
        if r.returncode != 0:
            raise RuntimeError("临时热点开不起来")
        log(f"配网模式已开：连 {SETUP_SSID} 后打开 http://{SETUP_IP}"
            f"（{SETUP_TIMEOUT_SEC // 60} 分钟后自动关）")

    def stop_ap(self):
        self.runner(["nmcli", "con", "down", "tehappy-setup"],
                    timeout=20)
        self.runner(["nmcli", "con", "delete", "tehappy-setup"],
                    timeout=15)
        try:
            (self.nm_dir / "tehappy-setup.nmconnection").unlink()
        except OSError:
            pass
        # 恢复正常连接：按优先级让 NM 自动连已配网络
        self.runner(["nmcli", "dev", "connect", self.iface], timeout=40)
        log("配网模式已关，恢复正常连接")

    def run_session(self, timeout=SETUP_TIMEOUT_SEC, serve=True):
        self.attempts = 0
        self.finished.clear()
        self.start_ap()
        server = None
        try:
            if serve:
                server = make_server(self)
                threading.Thread(target=server.serve_forever,
                                 daemon=True).start()
            self.finished.wait(timeout)
        finally:
            if server:
                server.shutdown()
            self.stop_ap()
        return True


PAGE = """<!doctype html><html lang="zh"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>TeHappy 车载盒子配网</title>
<style>body{font-family:-apple-system,sans-serif;background:#101014;color:#f5f5f7;
margin:0;padding:20px}h1{font-size:22px}.card{background:#1c1c22;border-radius:16px;
padding:16px;margin:14px 0}label{display:block;margin:12px 0 6px;color:#c9c9d1}
input,select{width:100%;box-sizing:border-box;padding:13px;border-radius:12px;
border:1px solid #333;background:#26262e;color:#fff;font-size:16px}
button{width:100%;padding:15px;border:0;border-radius:14px;background:#e5484d;
color:#fff;font-size:17px;margin-top:16px}.hint{color:#9a9aa3;font-size:14px;
line-height:1.6}.net{display:flex;justify-content:space-between;padding:10px 0;
border-bottom:1px solid #2c2c34}.del{width:auto;padding:6px 14px;margin:0;
background:#333;font-size:14px}#msg{white-space:pre-wrap}</style></head><body>
<h1>TeHappy 车载盒子配网</h1>
<p class="hint">密码只保存在盒子里，不经过服务器。配好点「完成」，
盒子会自动连上；10 分钟没操作配网热点自动关。</p>
<div class="card"><h3>盒子标签配对码</h3>
<input id="code" autocomplete="off" placeholder="标签上的 10 位码">
<p class="hint">保存授权码和 WiFi 前都要先填这个码，防别人乱改。</p></div>
<div class="card"><h3>盒子授权码</h3>
<p class="hint" id="accessState">读取中…</p>
<label>粘贴 app 家人页生成的盒子授权码</label>
<input id="accessCode" type="password" autocomplete="off"
placeholder="thd_ 开头，共 47 位">
<button onclick="saveAccess()">保存授权码到盒子</button>
<p class="hint" id="accessMsg"></p></div>
<div class="card"><h3>已配网络</h3><div id="saved">读取中…</div></div>
<div class="card"><h3>添加 / 更换网络</h3>
<label>这个网络是</label><select id="kind">
<option value="home">家里 WiFi</option><option value="starlink">星链</option>
<option value="hotspot">手机热点</option></select>
<label>WiFi 名字</label><select id="ssidSel"></select>
<input id="ssid" placeholder="或手动输入 WiFi 名字" style="margin-top:8px">
<label>WiFi 密码（没有密码留空）</label>
<input id="pw" type="password" autocomplete="off">
<button onclick="save()">保存到盒子</button>
<p class="hint" id="msg"></p></div>
<div class="card"><button onclick="finish()">完成，盒子连正常网络</button></div>
<script>
const $=id=>document.getElementById(id);
async function load(){
 const st=await(await fetch('/api/status')).json().catch(()=>({}));
 $('accessState').textContent=st.has_access_code
  ?'已经填过授权码。重新生成过新码时，在这里粘贴新码保存。'
  :'还没填授权码。先在 app 家人页生成盒子授权码，复制后粘贴到下面。';
 const s=await(await fetch('/api/networks')).json();
 $('saved').innerHTML=s.length?s.map(n=>
  `<div class="net"><span>${{home:'家里 WiFi',starlink:'星链',
   hotspot:'手机热点'}[n.kind]}：${n.ssid}</span>
   <button class="del" onclick="del('${n.kind}')">删除</button></div>`
  ).join(''):'还没配过网络';
 const w=await(await fetch('/api/scan')).json();
 $('ssidSel').innerHTML=w.map(n=>
  `<option value="${n.ssid.replace(/"/g,'&quot;')}">${n.ssid}（信号 ${n.signal}）</option>`
  ).join('')||'<option value="">没扫到，手动输入</option>';
}
async function post(path,body){const r=await fetch(path,{method:'POST',
 headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
 return [r.ok,await r.json().catch(()=>({}))];}
async function saveAccess(){
 const [ok,d]=await post('/api/access-code',{code:$('code').value,
  access_code:$('accessCode').value.trim()});
 $('accessMsg').textContent=ok
  ?'✅ 授权码已保存。配好 WiFi 点完成，盒子连上网络后自动验证，app 显示盒子在线就是成功。'
  :'❌ '+(d.error||'没保存成功，检查配对码和授权码再试');
 if(ok){$('accessCode').value='';load();}
}
async function save(){
 const ssid=$('ssid').value.trim()||$('ssidSel').value;
 const [ok,d]=await post('/api/save',{code:$('code').value,
  kind:$('kind').value,ssid,password:$('pw').value});
 $('msg').textContent=ok?'✅ 已保存。可以继续配下一个，或点完成。'
  :'❌ '+(d.error||'没保存成功，检查配对码和密码再试');
 if(ok){$('pw').value='';load();}
}
async function del(kind){
 const [ok,d]=await post('/api/delete',{code:$('code').value,kind});
 $('msg').textContent=ok?'已删除。':'❌ '+(d.error||'删除失败，先填配对码');
 load();
}
async function finish(){
 const [ok,d]=await post('/api/finish',{code:$('code').value});
 document.body.innerHTML='<h1>'+(ok?'配网完成 ✅':'❌ '+(d.error||'先填配对码'))
  +'</h1><p class="hint">盒子正在连正常网络，手机 WiFi 切回原来的网络。</p>';
}
load();
</script></body></html>"""


def make_server(prov, host=SETUP_IP, port=80):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a):  # 绝不记请求内容（可能含密码）
            pass

        def _send(self, code, body, ctype="application/json"):
            data = body if isinstance(body, bytes) else body.encode()
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            if self.path == "/":
                self._send(200, PAGE, "text/html; charset=utf-8")
            elif self.path == "/api/scan":
                self._send(200, json.dumps(prov.scan()))
            elif self.path == "/api/networks":
                self._send(200, json.dumps(prov.list_networks()))
            elif self.path == "/api/status":
                self._send(200, json.dumps(
                    {"has_access_code": prov.has_access_code()}))
            else:
                self._send(404, '{"error":"not found"}')

        def do_POST(self):
            try:
                length = min(int(self.headers.get("Content-Length", 0)),
                             16384)
                body = json.loads(self.rfile.read(length) or b"{}")
            except (ValueError, OSError):
                return self._send(400, '{"error":"请求不对"}')
            if not prov.check_code(body.get("code")):
                return self._send(403, '{"error":"配对码不对"}')
            try:
                if self.path == "/api/access-code":
                    out = prov.save_access_code(body.get("access_code"))
                    self._send(200, json.dumps(out))
                elif self.path == "/api/save":
                    out = prov.save_network(body.get("kind"),
                                            body.get("ssid"),
                                            body.get("password"))
                    self._send(200, json.dumps(out))
                elif self.path == "/api/delete":
                    prov.delete_network(body.get("kind"))
                    self._send(200, '{"ok":true}')
                elif self.path == "/api/finish":
                    self._send(200, '{"ok":true}')
                    threading.Timer(1.0, prov.finished.set).start()
                else:
                    self._send(404, '{"error":"not found"}')
            except ValueError as e:
                self._send(400, json.dumps({"error": str(e)}))

    return ThreadingHTTPServer((host, port), Handler)
