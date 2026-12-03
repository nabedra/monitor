#!/usr/bin/env python3
"""Real KVM guest reboot acceptance; uses disposable loopback TLS OLAP/RustFS only."""
import argparse
import contextlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import time

from boot_inputs import INPUTS, IMAGES, digest
from fixture import RUSTFS_IMAGE, port, ready, stop
from monitor import API, require, write


def run(command, **kwargs):
    return subprocess.run(command, check=True, timeout=60, **kwargs)


@contextlib.contextmanager
def database_fixture(runtime, out, binary):
    import boto3
    from botocore.config import Config
    s3_port, db_port = port(), port()
    access, secret, token = "monitor-boot", secrets.token_urlsafe(32), secrets.token_urlsafe(32)
    name = "monitor-boot-" + secrets.token_hex(6)
    ca, ca_key = runtime / "ca.pem", runtime / "ca.key"
    cert, key = runtime / "server.pem", runtime / "server.key"
    extensions = runtime / "server.ext"
    extensions.write_text("subjectAltName=IP:127.0.0.1\nbasicConstraints=critical,CA:FALSE\n"
                          "keyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n")
    quiet = dict(stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
         "-keyout", str(ca_key), "-out", str(ca), "-subj", "/CN=Monitor boot CA",
         "-addext", "basicConstraints=critical,CA:TRUE", "-addext", "keyUsage=critical,keyCertSign,cRLSign"], **quiet)
    run(["openssl", "req", "-newkey", "rsa:2048", "-nodes", "-keyout", str(key),
         "-out", str(runtime / "server.csr"), "-subj", "/CN=127.0.0.1"], **quiet)
    run(["openssl", "x509", "-req", "-in", str(runtime / "server.csr"), "-CA", str(ca),
         "-CAkey", str(ca_key), "-CAcreateserial", "-days", "1", "-out", str(cert),
         "-extfile", str(extensions)], **quiet)
    for path in (key, ca_key):
        path.chmod(0o600)
    version = subprocess.check_output([str(binary), "--version"], text=True).strip()
    require(version == "nabedra-db 0.4.0 olap", version)
    with contextlib.ExitStack() as stack:
        stack.callback(subprocess.run, ["docker", "rm", "-f", name], capture_output=True, timeout=30)
        subprocess.run(["docker", "run", "--rm", "-d", "--name", name, "--network", "host",
            "-e", f"RUSTFS_ADDRESS=127.0.0.1:{s3_port}", "-e", "RUSTFS_CONSOLE_ENABLE=false",
            "-e", "RUSTFS_REGION=us-east-1", "-e", f"RUSTFS_ACCESS_KEY={access}",
            "-e", f"RUSTFS_SECRET_KEY={secret}", RUSTFS_IMAGE], check=True, capture_output=True, timeout=300)
        def capture_store():
            logs = subprocess.run(["docker", "logs", name], capture_output=True, timeout=20)
            raw = logs.stdout + logs.stderr
            for value in (access, secret, token):
                raw = raw.replace(value.encode(), b"<redacted>")
            (out / "rustfs.log").write_bytes(raw)
        stack.callback(capture_store)
        endpoint = f"http://127.0.0.1:{s3_port}"
        s3 = boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1",
            aws_access_key_id=access, aws_secret_access_key=secret,
            config=Config(connect_timeout=2, read_timeout=5, retries={"total_max_attempts": 1},
                          proxies={}, s3={"addressing_style": "path"}))
        stack.callback(s3.close)
        ready(lambda: s3.list_buckets() is not None, "isolated RustFS unavailable")
        s3.create_bucket(Bucket="monitor-boot")
        initial = s3.put_object(Bucket="monitor-boot", Key="cas-preflight", Body=b"ok", IfNoneMatch="*")
        try:
            s3.put_object(Bucket="monitor-boot", Key="cas-preflight", Body=b"bad", IfMatch='"invalid"')
        except s3.exceptions.ClientError as error:
            require(error.response["ResponseMetadata"]["HTTPStatusCode"] == 412, "conditional-write failure")
        else:
            raise AssertionError("RustFS accepted false If-Match")
        s3.put_object(Bucket="monitor-boot", Key="cas-preflight", Body=b"new", IfMatch=initial["ETag"])
        env = dict(PATH=os.environ["PATH"], AWS_CONFIG_FILE=os.devnull, AWS_SHARED_CREDENTIALS_FILE=os.devnull,
            AWS_EC2_METADATA_DISABLED="true", AWS_REGION="us-east-1", AWS_ACCESS_KEY_ID=access,
            AWS_SECRET_ACCESS_KEY=secret, AWS_ENDPOINT_URL_S3=endpoint, NABEDRA_S3_FORCE_PATH_STYLE="true",
            NABEDRA_S3_BUCKET="monitor-boot", NABEDRA_S3_PREFIX="boot/", NABEDRA_TOKEN=token)
        log = stack.enter_context((out / "database.log").open("wb"))
        process = subprocess.Popen([str(binary), "serve", "--host", "127.0.0.1", "--port", str(db_port),
            "--workers", "2", "--tls-cert", str(cert), "--tls-key", str(key)], env=env, stdout=log, stderr=log)
        stack.callback(stop, process)
        os.environ["MONITOR_BOOT_TOKEN"] = token
        api = API(argparse.Namespace(url=f"https://127.0.0.1:{db_port}", ca=str(ca), compat_ca=False,
                                     token_env="MONITOR_BOOT_TOKEN", database=None))
        ready(lambda: process.poll() is None and api.raw("GET", "/health/ready")[0] == 200,
              "production database unavailable; inspect database.log")
        write(out / "fixture.json", dict(database_version=version, rustfs_image=RUSTFS_IMAGE,
            database_sha256=digest(binary), host_url=api.url if hasattr(api, "url") else f"https://127.0.0.1:{db_port}",
            network="host loopback TLS, SSH reverse forwarding to guest loopback; no AWS access"))
        yield api, db_port, ca, token


class Guest:
    def __init__(self, runtime, out, image):
        self.runtime, self.out, self.process, self.tunnel = runtime, out, None, None
        self.ssh_port = port()
        self.key = runtime / "ssh-key"
        run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(self.key)])
        public = self.key.with_suffix(".pub").read_text().strip()
        (runtime / "user-data").write_text("#cloud-config\nusers:\n  - name: codex\n"
            "    sudo: ALL=(ALL) NOPASSWD:ALL\n    shell: /bin/bash\n    lock_passwd: true\n"
            f"    ssh_authorized_keys:\n      - {public}\nssh_pwauth: false\ndisable_root: true\n"
            "package_update: false\npackage_upgrade: false\n")
        (runtime / "meta-data").write_text("instance-id: monitor-boot-test\nlocal-hostname: monitor-boot\n")
        run(["cloud-localds", str(runtime / "seed.iso"), str(runtime / "user-data"), str(runtime / "meta-data")])
        run(["qemu-img", "create", "-f", "qcow2", "-F", "qcow2", "-b", str(image), str(runtime / "guest.qcow2")])
        disk = runtime / "guest.qcow2"
        original_size = json.loads(subprocess.check_output(["qemu-img", "info", "--output=json", str(disk)]))["virtual-size"]
        # Official images may already expose a larger virtual disk (AL2023 does).
        # Enlarge small disks; never implicitly shrink a vendor filesystem.
        if original_size < 12 * 1024**3:
            run(["qemu-img", "resize", str(disk), "12G"])
        write(out / "guest-disk.json", dict(original_virtual_bytes=original_size,
              final_virtual_bytes=max(original_size, 12 * 1024**3), policy="grow only; preserve larger vendor disks"))
        self.ssh = ["ssh", "-i", str(self.key), "-p", str(self.ssh_port), "-o", "BatchMode=yes",
            "-o", "ConnectTimeout=5", "-o", "StrictHostKeyChecking=accept-new",
            "-o", f"UserKnownHostsFile={runtime / 'known_hosts'}"]
        self.destination = "codex@127.0.0.1"

    def command(self, command, *, check=True, data=None):
        return subprocess.run([*self.ssh, self.destination, command], input=data, capture_output=True,
                              text=True, timeout=45, check=check)

    def start(self):
        log = (self.out / "qemu.log").open("wb")
        self.process = subprocess.Popen(["qemu-system-x86_64", "-machine", "q35,accel=kvm", "-cpu", "host",
            "-smp", "2", "-m", "2048", "-display", "none", "-monitor", "none",
            "-serial", f"file:{self.out / 'serial.log'}", "-drive", f"file={self.runtime / 'guest.qcow2'},if=virtio,format=qcow2",
            "-drive", f"file={self.runtime / 'seed.iso'},media=cdrom,format=raw,readonly=on",
            "-netdev", f"user,id=net0,restrict=on,hostfwd=tcp:127.0.0.1:{self.ssh_port}-:22",
            "-device", "virtio-net-pci,netdev=net0"], stdout=log, stderr=log)
        log.close()
        return self.await_boot()

    def await_boot(self, previous=None):
        deadline = time.monotonic() + 240
        while time.monotonic() < deadline:
            require(self.process.poll() is None, "QEMU exited; inspect qemu.log and serial.log")
            result = self.command("cat /proc/sys/kernel/random/boot_id", check=False)
            boot_id = result.stdout.strip()
            if result.returncode == 0 and boot_id and boot_id != previous:
                return boot_id
            time.sleep(2)
        raise AssertionError("guest did not reach SSH with a new boot ID")

    def connect_database(self, host_port):
        if self.tunnel is not None:
            stop(self.tunnel)
        self.tunnel = subprocess.Popen([*self.ssh, "-o", "ExitOnForwardFailure=yes", "-o", "ServerAliveInterval=5",
            "-N", "-R", f"127.0.0.1:18592:127.0.0.1:{host_port}", self.destination],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        time.sleep(1)
        require(self.tunnel.poll() is None, "guest loopback TLS forwarding failed")

    def reboot(self, old):
        if self.tunnel is not None:
            stop(self.tunnel)
            self.tunnel = None
        result = self.command("sudo systemctl reboot", check=False)
        require(result.returncode in (0, 255), f"reboot failed: {result.stderr}")
        return self.await_boot(old)

    def close(self):
        if self.process is not None and self.process.poll() is None:
            result = self.command("sudo journalctl -u nabedra-monitor.service --no-pager -n 150", check=False)
            (self.out / "service-journal.log").write_text(result.stdout + result.stderr)
        if self.tunnel is not None:
            stop(self.tunnel)
        if self.process is not None:
            stop(self.process)


def qualify(guest, api, monitor, host_port, ca, token, report, out):
    cli = "sudo /home/codex/nabedra-monitor"
    def execute(command):
        result = guest.command(command, check=False)
        with (out / "commands.log").open("a") as log:
            log.write(f"$ {command}\n{result.stdout}{result.stderr}\n")
        result.check_returncode()
        return result.stdout.strip()
    def status():
        return json.loads(execute(cli + " status --json"))
    def await_rows(previous):
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            state = status()
            if state["running"] and state["rows_sent"] > previous and state["rows_dropped"] == 0:
                return state
            time.sleep(1)
        raise AssertionError(f"guest did not deliver rows: {state}")
    def stored():
        tables = json.loads(execute(cli + " tables"))
        return sum(int(api.query(table["id"], count=True)) for table in tables)
    boot0 = guest.start()
    report["boot_ids"] = [boot0]
    execute("sudo cloud-init status --wait")
    report["os_release"] = execute("cat /etc/os-release")
    report["kernel"] = execute("uname -a")
    report["systemd"] = execute("systemctl --version")
    expected = ('ID=ubuntu', 'VERSION_ID="24.04"') if report["guest"] == "ubuntu" else ('ID="amzn"', 'VERSION_ID="2023"')
    require(all(line in report["os_release"].splitlines() for line in expected), "wrong guest OS")
    guest.connect_database(host_port)
    # Binary transport uses SSH stdin, not a guest package manager or external network.
    subprocess.run([*guest.ssh, guest.destination, "cat > /home/codex/nabedra-monitor && chmod 755 /home/codex/nabedra-monitor"],
                   input=monitor.read_bytes(), check=True, timeout=60, capture_output=True)
    require(execute("sha256sum /home/codex/nabedra-monitor").split()[0] == INPUTS["monitor"]["sha256"], "guest binary changed")
    report["guest_monitor_version"] = execute("/home/codex/nabedra-monitor --version")
    guest.command("cat > /home/codex/ca.pem", data=ca.read_text())
    guest.command("umask 077; cat > /home/codex/token", data=token)
    prefix = "boot_" + secrets.token_hex(6) + "_"
    config = dict(target=dict(url="https://127.0.0.1:18592", token_file="/home/codex/token", ca_file="/home/codex/ca.pem"),
        host=report["guest"], cloud_labels=False, preset="minimal", flush="1s", tables=dict(prefix=prefix, retention="0"),
        collectors=dict(cpu=False, pressure=False, system=False, fs=False, memory=dict(interval="1s", fields=["used_b"])))
    guest.command("cat > /home/codex/config.json", data=json.dumps(config))
    execute(cli + " --config /home/codex/config.json doctor")
    execute(cli + " install /home/codex/config.json")
    initial = await_rows(0)
    require(execute("systemctl is-enabled nabedra-monitor.service") == "enabled", "install not enabled")
    report["initial"] = initial
    report["stored_before_reboot"] = stored()
    write(out / "report.json", report)
    boot1 = guest.reboot(boot0)
    report["boot_ids"].append(boot1)
    require(execute("systemctl is-enabled nabedra-monitor.service") == "enabled", "reboot lost enablement")
    ready(lambda: guest.command("systemctl is-active --quiet nabedra-monitor.service", check=False).returncode == 0,
          "enabled service did not become active after guest reboot")
    require(execute("systemctl is-active nabedra-monitor.service") == "active", "reboot did not start service")
    guest.connect_database(host_port)
    resumed = await_rows(initial["rows_sent"] + 1)
    report["after_enabled_reboot"] = resumed
    report["stored_after_reboot"] = stored()
    require(report["stored_after_reboot"] > report["stored_before_reboot"], "reboot produced no persisted rows")
    execute(cli + " stop")
    stopped = status()
    require(not stopped["running"], "stop left daemon running")
    require(stored() == stopped["rows_sent"], "stopped durable counters disagree with stored rows")
    report["after_stop"] = stopped
    boot2 = guest.reboot(boot1)
    report["boot_ids"].append(boot2)
    require(len(set(report["boot_ids"])) == 3, "kernel boot IDs did not change twice")
    require(guest.command("systemctl is-enabled --quiet nabedra-monitor.service", check=False).returncode == 1,
            "stop did not persist across reboot")
    require(guest.command("systemctl is-active --quiet nabedra-monitor.service", check=False).returncode == 3,
            "stopped service became active after reboot")
    require(not status()["running"], "stopped reboot has a daemon")
    guest.connect_database(host_port)
    time.sleep(3)
    require(stored() == stopped["rows_sent"], "stopped reboot wrote additional rows")
    execute(cli + " start")
    restarted = await_rows(stopped["rows_sent"] + 1)
    require(execute("systemctl is-enabled nabedra-monitor.service") == "enabled", "start did not enable boot")
    report["after_start"] = restarted
    execute(cli + " uninstall --purge")
    execute("sudo sh -c 'test ! -e /etc/nabedra-monitor && test ! -e /var/lib/nabedra-monitor && "
            "test ! -e /var/lib/private/nabedra-monitor && test ! -e /usr/local/lib/nabedra-monitor && "
            "test ! -e /etc/systemd/system/nabedra-monitor.service && "
            "test ! -e /etc/systemd/system/nabedra-monitor.service.d'")
    require(guest.command("systemctl is-active --quiet nabedra-monitor.service", check=False).returncode != 0,
            "purge left service active")
    report.update(result="pass", purge="all managed service/config/credential/state paths absent",
                  oracle="three real kernel boot IDs; enabled restart delivers more OLAP rows; disabled restart does not")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--guest", choices=IMAGES, required=True)
    parser.add_argument("--inputs", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    args.inputs, args.out = args.inputs.resolve(), args.out.resolve()
    args.out.mkdir(parents=True, exist_ok=True)
    report = dict(guest=args.guest, result="not-completed", accelerator="KVM", vcpus=2, memory_mib=2048,
                  monitor_revision=INPUTS["monitor"]["revision"], monitor_sha256=INPUTS["monitor"]["sha256"])
    started = time.monotonic()
    try:
        for item in INPUTS.values():
            require(digest(args.inputs / item["binary"]) == item["sha256"], "unverified binary input")
        require(digest(args.inputs / "base.qcow2") == IMAGES[args.guest]["sha256"], "unverified guest image")
        require(os.access("/dev/kvm", os.R_OK | os.W_OK), "not-run: KVM device unavailable")
        with tempfile.TemporaryDirectory(prefix="monitor-boot-") as temporary:
            runtime = Path(temporary)
            with database_fixture(runtime, args.out, args.inputs / "nabedra-db") as (api, db_port, ca, token):
                guest = Guest(runtime, args.out, args.inputs / "base.qcow2")
                try:
                    qualify(guest, api, args.inputs / "nabedra-monitor", db_port, ca, token, report, args.out)
                finally:
                    guest.close()
    except Exception as error:
        report.update(result="fail", error=str(error))
        raise
    finally:
        report["elapsed_s"] = time.monotonic() - started
        write(args.out / "report.json", report)
        print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
