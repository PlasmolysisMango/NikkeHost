import abc
import json
import logging
import os
import re
import subprocess
import sys
import threading
import time
from abc import ABC
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import List

import paramiko
import requests
import websocket
from pefile import retrieve_flags
from websocket import WebSocketApp

_LOGGER = logging.getLogger(__name__)

h = '''
Host: ping.chinaz.com
Connection: keep-alive
sec-ch-ua: "Chromium";v="140", "Not=A?Brand";v="24", "Microsoft Edge";v="140"
sec-ch-ua-mobile: ?0
sec-ch-ua-platform: "Windows"
DNT: 1
Upgrade-Insecure-Requests: 1
User-Agent: Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36 Edg/140.0.0.0
Accept: text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7
Sec-Fetch-Site: none
Sec-Fetch-Mode: navigate
Sec-Fetch-User: ?1
Sec-Fetch-Dest: document
Accept-Encoding: gzip, deflate, br, zstd
Accept-Language: zh-CN,zh;q=0.9
'''


def parse_headers(header_str):
    headers = {}
    for line in header_str.splitlines():
        if not line.strip():
            continue
        if ':' in line:
            key, value = line.split(':', 1)
            headers[key.strip()] = value.strip()  # ← 关键：value.strip()
    return headers


class PingClient:
    def __init__(self, url, ssh_host=None):
        self.session = None
        self.ws = None
        self.url = url.removeprefix("http://").removeprefix("https://")
        self.ws_token = None
        self.message_list = []
        self.ip_list = []
        self.ssh_host = ssh_host

    def login(self):
        self.session = requests.Session()
        self.session.headers.update(parse_headers(h))

        # 执行登录操作
        login_url = f"https://ping.chinaz.com/{self.url}"

        data = {
            "host": self.url,
            "type": "1",
            "linetype": "其他"
        }

        resp = self.session.post(login_url, data="&".join([f"{k}={v}" for k, v in data.items()]))

        resp.raise_for_status()

        _LOGGER.info("✅ 登录成功")

        _LOGGER.debug(resp.text)

        match = re.search(r"let token = \"(.+?)\";", resp.text)
        if not match:
            raise Exception("❌ 获取 token 失败")
        self.ws_token = match.group(1)
        _LOGGER.info(f"🔑 token: {self.ws_token}")

    def create_websocket(self):
        ws_url = "wss://tooldata.chinaz.com/pingwebsocket"

        cookie_dict = self.session.cookies.get_dict()
        cookie_str = "; ".join([f"{k}={v}" for k, v in cookie_dict.items()])

        # ✅ 正确的 headers：只包含业务相关头
        headers = {
            "Cookie": cookie_str,
            "Origin": "https://ping.chinaz.com",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36 Edg/140.0.0.0"
        }

        self.ws = websocket.WebSocketApp(
            ws_url,
            header=headers,
            on_open=self.on_open,
            on_message=self.on_message,
            on_error=self.on_error,
            on_close=self.on_close
        )

    def on_open(self, ws):
        _LOGGER.info("🟢 WebSocket 已连接")
        ws.send(json.dumps({
            "keyword": self.url,
            "token": self.ws_token
        }))

    def on_message(self, ws, message):
        _LOGGER.info(f"📩 收到消息: {message}")
        self.message_list.append(message)

    def on_error(self, ws, error):
        _LOGGER.error(f"🔴 错误: {error}")
        self.ws.close()

    @staticmethod
    def on_close(ws, close_status_code, close_msg):
        _LOGGER.warning(f"🟨 连接关闭: {close_status_code}, {close_msg}")

    def filter_available_ip(self):
        res = []
        ip_set = set()
        block_ip_list = [
            "127.0.0.1",
            "0.0.0.0",
        ]
        for message in self.message_list:
            data = json.loads(message)
            ip = data.get("ip")
            if not ip or ip in ip_set or ip in block_ip_list:
                continue
            ip_set.add(ip)
            address = data.get("address")
            time_ms = data.get("timeMs")
            ttl = data.get("tTL")
            res.append({"ip": ip, "address": address, "time_ms": time_ms, "ttl": ttl})

        self.ip_list = sorted(res, key=lambda x: x["time_ms"])

    def ping(self):
        ping_tester: BasePingTester = SSHPingTester(self.ssh_host) if self.ssh_host else LocalPingTester()
        ip_list = [data["ip"] for data in self.ip_list]
        ping_result_list = ping_tester.test_ips(ip_list, 6)
        ping_result_dict = {data["ip"]: data for data in ping_result_list}

        for data in self.ip_list:
            ip_res = ping_result_dict.get(data["ip"])
            if not ip_res:
                data["local_time_ms"] = 999999
            else:
                data["local_time_ms"] = ip_res["avg_time_ms"]

        self.ip_list = sorted(self.ip_list, key=lambda x: x["local_time_ms"])

    def run(self):
        self.login()
        self.create_websocket()
        self.ws.run_forever()
        self.filter_available_ip()
        self.ping()


class BasePingTester(ABC):
    def __init__(self, count: int = 4):
        """
        初始化 Ping 测试器
        :param count: 每个 IP 发送的 ping 包数量（Windows 默认 4，Linux 默认 3）
        """
        self.count = count
        self._lock = threading.Lock()  # 线程安全添加结果
        self.results = []

    @abc.abstractmethod
    def ping_ip(self, ip: str):
        pass

    def test_ips(self, ip_list: List[str], max_workers: int = 20):
        """
        多线程批量测试 IP 列表
        :param ip_list: IP 地址列表
        :param max_workers: 最大并发线程数
        """
        _LOGGER.info(f"开始测试 {len(ip_list)} 个 IP，使用 {max_workers} 个线程...")
        self.results = []

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            # 提交所有任务
            future_to_ip = {executor.submit(self.ping_ip, ip): ip for ip in ip_list}

            for future in as_completed(future_to_ip):
                result = future.result()
                if not result:
                    continue
                with self._lock:
                    self.results.append(result)

        return self.results


class LocalPingTester(BasePingTester):
    def __init__(self, count: int = 4):
        super().__init__(count)
        _LOGGER.info("本地 Ping 模式")

    def ping_ip(self, ip: str):
        """
        对单个 IP 执行 ping 命令并解析结果
        :param ip: 目标 IP 地址
        :return: 包含延迟、TTL、丢包率等信息的字典
        """
        cmd = ['ping', '-n', str(self.count), '-w', '2000', ip]

        try:
            result = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
            output = result.stdout + result.stderr

            match = re.search("平均 = (\d+?)ms", output)
            if not match:
                _LOGGER.error(f"❌ 测试 {ip} 失败: 无法解析延迟, 返回值: {output}")
                return None
            ping_res = float(match.group(1))
            _LOGGER.info(f"✅ 测试 {ip} 成功: 平均延迟 {ping_res}ms")
            return {
                "ip": ip,
                "avg_time_ms": ping_res,
            }

        except Exception as e:
            _LOGGER.error(f"❌ 测试 {ip} 失败: {e}")
            return None


class SSHPingTester(BasePingTester):
    def __init__(self, host, user="root", password=None, count=4):
        super().__init__(count=count)
        self.host = host
        self.user = user
        self.password = password
        _LOGGER.info("SSH Ping 模式")

    def ping_ip(self, ip: str):
        cmd = ['ping', '-c', str(self.count), '-W', '2', ip]
        try:
            ssh = paramiko.SSHClient()
            ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            ssh.connect(self.host, username=self.user, password=self.password)
            stdin, stdout, stderr = ssh.exec_command(" ".join(cmd))
            output = stdout.read().decode()
            ssh.close()

            match = re.search("min/avg/max/mdev = [\d.]+/([\d.]+)/[\d.]+/[\d.]+ ms", output)
            if not match:
                _LOGGER.error(f"❌ 测试 {ip} 失败: 无法解析延迟, 返回值: {output}")
                return None
            ping_res = float(match.group(1))
            _LOGGER.info(f"✅ 测试 {ip} 成功: 平均延迟 {ping_res}ms")
            return {
                "ip": ip,
                "avg_time_ms": ping_res,
            }
        except Exception as e:
            _LOGGER.error(f"❌ 测试 {ip} 失败: {e}")
            return None


def find_fastest(max_worker=1, ssh_host=None, sleep=1):
    url_list = [
        "cloud.nikke-kr.com",
        "nikke-en.com",
        "nikke-jp.com",
        "nikke-kr.com",
        "jp-lobby.nikke-kr.com",
        "kr-lobby.nikke-kr.com",
        "global-lobby.nikke-kr.com",
        "sea-lobby.nikke-kr.com",
        "hmt-lobby.nikke-kr.com",
        "jp-match.nikke-kr.com",
        "kr-match.nikke-kr.com",
        "global-match.nikke-kr.com",
        "sea-match.nikke-kr.com",
        "hmt-match.nikke-kr.com"
    ]

    def find_one(url):
        time.sleep(sleep)
        try:
            ping_client = PingClient(url, ssh_host=ssh_host)
            ping_client.run()
            if len(ping_client.ip_list) == 0:
                raise Exception(f"url: {url}, 无法获取 IP 地址")
            first = ping_client.ip_list[0]
            if first["local_time_ms"] > 1000:
                raise Exception(f"url: {url}, 延迟过高, {first}")
            _LOGGER.info(f"url: {url}, 获取到{ping_client.ip_list}")
            return url, first["ip"]
        except Exception as e:
            _LOGGER.error(f"url: {url}, 获取 IP 地址失败, err: {e}")
            return url, e

    res_dic = {}
    err_dic = {}
    with ThreadPoolExecutor(max_workers=max_worker) as executor:
        future_to_url = {executor.submit(find_one, url): url for url in url_list}
        for future in as_completed(future_to_url):
            url, result = future.result()
            if isinstance(result, Exception):
                err_dic[url] = result
            res_dic[url] = result
    if err_dic:
        raise Exception(f"获取 IP 地址失败, {err_dic}")
    _LOGGER.info(f"获取到 {res_dic}")
    return res_dic


def write_to_host(url_ip_dic: dict, host_file=r"C:\Windows\System32\drivers\etc"):
    host_file = os.path.join(host_file, "hosts")
    with open(host_file, "r") as f:
        hosts = f.read()
    _LOGGER.info(f"开始写入 hosts 文件, {host_file}")
    new_hosts_list = []
    for line in hosts.splitlines():
        is_contain = any(x in line for x in url_ip_dic.keys())
        if not is_contain or line.startswith("#"):
            new_hosts_list.append(line)
        elif "# NikkeHost" in line:
            pass
        else:
            new_hosts_list.append(f"# {line}")
    for url, ip in url_ip_dic.items():
        new_hosts_list.append(f"{ip} {url} # NikkeHost")
    with open(host_file, "w") as f:
        f.write("\n".join(new_hosts_list))
    _LOGGER.info(f"写入 hosts 文件成功, {host_file}")


# 主程序
if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
                        datefmt="%Y-%m-%d %H:%M:%S", handlers=[logging.StreamHandler()])

    res_dic = find_fastest(max_worker=1, ssh_host="47.76.230.156", sleep=1)

    print("==========================\n\n")
    for url, ip in res_dic.items():
        print(f"{ip} {url} # NikkeHost")

    write_to_host(res_dic)
