#!/usr/bin/env python3
"""One isolated production OLAP server (database 0.5.1), TLS and pinned local RustFS; no AWS access."""
import argparse
import contextlib
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import time

from monitor import API, require, write

RUSTFS_IMAGE = "rustfs/rustfs@sha256:d56a18b722567850f35bb11f9767d145809e5a98548d4fd3b20fd77318db8774"


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=20)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def ready(check, message):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        try:
            if check():
                return
        except Exception:
            pass
        time.sleep(.25)
    raise RuntimeError(message)


def main():
    import boto3
    from botocore.config import Config
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database-binary", required=True)
    parser.add_argument("--monitor-binary", required=True)
    parser.add_argument("--mode", choices=["journey", "sustain", "fleet"], required=True)
    parser.add_argument("--duration", type=float, default=1800)
    parser.add_argument("--out", required=True)
    parser.add_argument("--accelerated", action="store_true")
    parser.add_argument("--max-p99-ms", type=float, default=None,
                        help="fleet: fail when the 99th-percentile whole-push latency exceeds this (unset: latency is not judged)")
    parser.add_argument("--plain-http", action="store_true",
                        help="serve loopback HTTP without TLS (the default exercises TLS with a private CA)")
    args = parser.parse_args()
    out = Path(args.out).resolve()
    out.mkdir(parents=True, exist_ok=True)
    s3_port, db_port = port(), port()
    access, secret, token = "monitor-test", secrets.token_urlsafe(32), secrets.token_urlsafe(32)
    endpoint = f"http://127.0.0.1:{s3_port}"
    name = "monitor-acceptance-" + secrets.token_hex(6)
    cert, key = out / "server.pem", out / "server.key"
    ca, ca_key = out / "ca.pem", out / "ca.key"
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                    "-keyout", str(ca_key), "-out", str(ca), "-subj", "/CN=Monitor acceptance CA",
                    "-addext", "basicConstraints=critical,CA:TRUE",
                    "-addext", "keyUsage=critical,keyCertSign,cRLSign"],
                   check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    csr = out / "server.csr"
    extensions = out / "server.ext"
    extensions.write_text("subjectAltName=IP:127.0.0.1\nbasicConstraints=critical,CA:FALSE\n"
                          "keyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n")
    subprocess.run(["openssl","req","-newkey","rsa:2048","-nodes","-keyout",str(key),"-out",str(csr),
                    "-subj","/CN=127.0.0.1"],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    subprocess.run(["openssl","x509","-req","-in",str(csr),"-CA",str(ca),"-CAkey",str(ca_key),
                    "-CAcreateserial","-days","1","-out",str(cert),"-extfile",str(extensions)],
                   check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    os.chmod(key, 0o600)
    os.chmod(ca_key, 0o600)
    version = subprocess.run([args.database_binary,"--version"],check=True,text=True,capture_output=True).stdout.strip()
    require(version == "nabedra-db 0.5.1 olap",f"expected production OLAP 0.5.1, got {version}")
    scheme = "http" if args.plain_http else "https"
    fixture_record = dict(database_version="0.5.1", rustfs_image=RUSTFS_IMAGE,
        server_url=f"{scheme}://127.0.0.1:{db_port}", s3_endpoint=endpoint,
        cpu_count=os.cpu_count(), network="same hosted runner, loopback", storage="ephemeral local RustFS",
        database_binary=str(Path(args.database_binary).resolve()), database_cli_version=version)
    write(out / "fixture.json",fixture_record)
    with contextlib.ExitStack() as stack:
        stack.callback(subprocess.run,["docker","rm","-f",name],capture_output=True,timeout=30)
        subprocess.run(["docker","run","-d","--rm","--name",name,"--network","host",
            "-e",f"RUSTFS_ADDRESS=127.0.0.1:{s3_port}","-e","RUSTFS_CONSOLE_ENABLE=false",
            "-e","RUSTFS_REGION=us-east-1","-e",f"RUSTFS_ACCESS_KEY={access}",
            "-e",f"RUSTFS_SECRET_KEY={secret}",RUSTFS_IMAGE],check=True,capture_output=True,timeout=300)
        # Capture before deleting the store even if setup or acceptance fails.
        def capture_store():
            logs = subprocess.run(["docker","logs",name],capture_output=True,timeout=20)
            raw = logs.stdout+logs.stderr
            for credential in (access,secret,token):
                raw = raw.replace(credential.encode(),b"<redacted>")
            (out / "rustfs.log").write_bytes(raw)
        stack.callback(capture_store)
        s3 = boto3.client("s3",endpoint_url=endpoint,region_name="us-east-1",
            aws_access_key_id=access,aws_secret_access_key=secret,
            config=Config(connect_timeout=2,read_timeout=5,retries={"total_max_attempts":1},
                          proxies={},s3={"addressing_style":"path"}))
        stack.callback(s3.close)
        ready(lambda: s3.list_buckets() is not None,"local RustFS not ready")
        bucket = "monitor-acceptance"
        s3.create_bucket(Bucket=bucket)
        initial = s3.put_object(Bucket=bucket,Key="conditional-preflight",Body=b"ok",IfNoneMatch="*")
        try:
            s3.put_object(Bucket=bucket,Key="conditional-preflight",Body=b"bad",IfMatch='"invalid"')
        except s3.exceptions.ClientError as error:
            require(error.response["ResponseMetadata"]["HTTPStatusCode"] == 412,"wrong conditional-write status")
        else:
            raise RuntimeError("RustFS accepted false If-Match")
        s3.put_object(Bucket=bucket,Key="conditional-preflight",Body=b"replacement",IfMatch=initial["ETag"])

        def capture_inventory():
            pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket)
            objects = [obj for page in pages for obj in page.get("Contents", [])]
            write(out / "object-store-summary.json", dict(
                objects=len(objects), bytes=sum(obj["Size"] for obj in objects),
                catalog_objects=[{"key": obj["Key"], "bytes": obj["Size"]}
                                 for obj in objects if "catalog" in obj["Key"]]))

        stack.callback(capture_inventory)
        env = dict(PATH=os.environ["PATH"],AWS_CONFIG_FILE=os.devnull,AWS_SHARED_CREDENTIALS_FILE=os.devnull,
            AWS_EC2_METADATA_DISABLED="true",AWS_REGION="us-east-1",AWS_ACCESS_KEY_ID=access,
            AWS_SECRET_ACCESS_KEY=secret,AWS_ENDPOINT_URL_S3=endpoint,NABEDRA_S3_FORCE_PATH_STYLE="true",
            NABEDRA_S3_BUCKET=bucket,NABEDRA_S3_PREFIX="monitor/",NABEDRA_TOKEN=token)
        log = stack.enter_context((out / "database.log").open("ab"))
        command = [str(Path(args.database_binary).resolve()),"serve","--host","127.0.0.1","--port",str(db_port),
                   "--workers","2"]
        if not args.plain_http:
            command += ["--tls-cert",str(cert),"--tls-key",str(key)]
        connection = argparse.Namespace(url=fixture_record["server_url"],ca=None if args.plain_http else str(ca),compat_ca=False,
                                        token_env="MONITOR_TEST_TOKEN",database=None)
        os.environ["MONITOR_TEST_TOKEN"] = token
        api = API(connection)

        def start():
            process = subprocess.Popen(command,env=env,stdout=log,stderr=log)
            stack.callback(stop,process)
            ready(lambda: process.poll() is None and api.raw("GET","/health/ready")[0] == 200,
                  "production OLAP server did not become ready; inspect database.log")
            return process
        process = start()
        target_out = out / args.mode
        run = [sys.executable,str(Path(__file__).with_name("monitor.py")),args.mode,
            "--binary",str(Path(args.monitor_binary).resolve()),"--url",connection.url,
            "--out",str(target_out),"--duration",str(args.duration)]
        if not args.plain_http:
            run += ["--ca",str(ca)]
        if args.accelerated:
            run.append("--accelerated")
        if args.max_p99_ms is not None:
            run += ["--max-p99-ms",str(args.max_p99_ms)]
        subprocess.run(run,check=True)
        if args.mode == "journey":
            replay_table = api.create("restart_replay", {"id":"utf8","value":"int64"})
            replay_id = replay_table["id"] if isinstance(replay_table,dict) else replay_table
            envelope = api.envelope("table.insert_many",{"table_id":replay_id,"rows":[{"id":"replayed","value":42}]})
            decision = api.send(envelope)
            stop(process)
            # Reopen the same persistent database on a fresh loopback endpoint.
            # Database 0.5.1 needs an explicit cold-start fence for this standalone
            # runtime after the prior process has fully stopped.
            db_port = port()
            command[command.index("--port") + 1] = str(db_port)
            command.append("--cold-start")
            connection.url = f"{scheme}://127.0.0.1:{db_port}"
            api = API(connection)
            fixture_record["restart_url"] = connection.url
            write(out / "fixture.json",fixture_record)
            start()
            require(api.send(envelope) == decision,"restart changed persisted replay decision")
            require(int(api.query(replay_id,count=True)) == 1,"restart replay duplicated stored row")
            report = json.loads((target_out / "report.json").read_text())
            for name, record in report["tables"].items():
                descriptor = api.op("table.describe",{"name":name})
                require(descriptor["id"] == record["id"],"restart changed table identity")
                require(int(api.query(record["id"],count=True)) == record["rows"],
                        "server restart changed stored count")
            report["server_restart_preserved_tables_and_counts"] = True
            report["server_restart_replay_exactly_once"] = True
            report["server_restart_mode"] = "cold-start fence after complete shutdown, same S3 namespace"
            write(target_out / "report.json",report)
    # Keep keys and credentials out of uploaded evidence.
    key.unlink(missing_ok=True)
    ca_key.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
