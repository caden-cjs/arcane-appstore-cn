"""Convert public 1Panel templates into self-contained Arcane templates."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import tempfile
from pathlib import Path

import yaml
from jsonschema import Draft7Validator, FormatChecker

VERSION = re.compile(r"^\d+\.\d+\.\d+$")
VAR = re.compile(r"(?<!\$)\$\{([A-Za-z_][A-Za-z0-9_]*)([^}]*)\}")
SECRET = re.compile(r"PASSWORD|PASSWD|SECRET|TOKEN|API_KEY|PRIVATE_KEY|ACCESS_KEY", re.I)
CORE = {"mysql", "redis", "kafka-apache"}
ADAPTED = {
    "mariadb", "mongodb", "valkey", "qdrant", "meilisearch",
    "rustfs", "n8n", "neo4j", "grafana",
}
# Only application-owned, unseeded directories. Never consume arbitrary host paths.
DATA_DIRS = {
    "data", "db", "database", "storage", "store", "logs", "log", "cache",
    "config", "conf", "work", "uploads", "upload", "downloads", "download",
    "snapshots", "backup", "backups", "media", "plugins", "dumps", "assets",
}

UPSTREAM = "https://github.com/1Panel-dev/appstore"
ALLOWED_SERVICE = {
    "image", "restart", "environment", "ports", "volumes", "networks", "command",
    "entrypoint", "healthcheck", "depends_on", "labels", "expose", "user",
    "working_dir", "init", "stop_grace_period", "read_only", "tmpfs",
    "container_name", "hostname", "platform", "shm_size",
}

class Skip(ValueError):
    pass

def read_yaml(path: Path):
    return yaml.safe_load(path.read_text(encoding="utf-8")) or {}

def version_key(path):
    return tuple(map(int, path.name.split(".")))

def version_dirs(app):
    return sorted((p for p in app.iterdir() if p.is_dir() and VERSION.fullmatch(p.name)
                   and (p / "docker-compose.yml").is_file()), key=version_key, reverse=True)

def label(meta, fallback):
    prop = meta.get("additionalProperties", {})
    name = prop.get("name") or meta.get("name") or fallback
    desc = prop.get("shortDescZh") or meta.get("title") or meta.get("description") or name
    tags = [str(t).lower() for t in prop.get("tags", []) if re.fullmatch(r"[a-zA-Z0-9-]+", str(t))]
    return str(name), str(desc), sorted(set(tags)) or ["selfhosted"]

def compose_core(app, image, ver):
    # Core images are read from upstream; the standalone deployment is independently adapted.
    if app == "mysql":
        if not re.fullmatch(r"mysql:\d+\.\d+\.\d+", image):
            raise Skip("unexpected MySQL image")
        service = {
            "image": image, "restart": "unless-stopped",
            "environment": {
                "TZ": "${TZ:-Asia/Shanghai}",
                "MYSQL_ROOT_PASSWORD": "${MYSQL_ROOT_PASSWORD:?Set a strong MySQL root password}",
            },
            "ports": ["${BIND_IP:-127.0.0.1}:${APP_PORT:-3306}:3306"],
            "volumes": ["data:/var/lib/mysql"],
            "healthcheck": {"test": ["CMD-SHELL", "mysqladmin ping -h 127.0.0.1 --silent"], "interval": "10s", "timeout": "5s", "retries": 10, "start_period": "30s"},
        }
        return {"services": {"mysql": service}, "volumes": {"data": {}}}, {"TZ":"Asia/Shanghai","BIND_IP":"127.0.0.1","APP_PORT":"3306","MYSQL_ROOT_PASSWORD":""}
    if app == "redis":
        if not re.fullmatch(r"redis:\d+\.\d+\.\d+(?:-alpine)?", image):
            raise Skip("unexpected Redis image")
        service = {
            "image": image, "restart": "unless-stopped",
            "command": ["redis-server", "--appendonly", "yes", "--requirepass", "${REDIS_PASSWORD:?Set a strong Redis password}"],
            "environment": {"REDISCLI_AUTH": "${REDIS_PASSWORD:?Set a strong Redis password}"},
            "ports": ["${BIND_IP:-127.0.0.1}:${APP_PORT:-6379}:6379"],
            "volumes": ["data:/data"],
            "healthcheck": {"test": ["CMD", "redis-cli", "ping"], "interval": "10s", "timeout": "5s", "retries": 5},
        }
        return {"services": {"redis": service}, "volumes": {"data": {}}}, {"BIND_IP":"127.0.0.1","APP_PORT":"6379","REDIS_PASSWORD":""}
    if app == "kafka-apache":
        if not re.fullmatch(r"apache/kafka:\d+\.\d+\.\d+", image):
            raise Skip("unexpected Kafka image")
        env = {
            "KAFKA_NODE_ID": "1",
            "KAFKA_PROCESS_ROLES": "broker,controller",
            "KAFKA_LISTENERS": "PLAINTEXT://:19092,PLAINTEXT_HOST://:9092,CONTROLLER://:29093",
            "KAFKA_ADVERTISED_LISTENERS": "PLAINTEXT://kafka:19092,PLAINTEXT_HOST://${KAFKA_ADVERTISED_HOST:-127.0.0.1}:${APP_PORT:-9092}",
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT,CONTROLLER:PLAINTEXT",
            "KAFKA_INTER_BROKER_LISTENER_NAME": "PLAINTEXT",
            "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
            "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@kafka:29093",
            "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
            "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
            "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1",
            "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",
            "KAFKA_LOG_DIRS": "/var/lib/kafka/data",
            "KAFKA_HEAP_OPTS": "-Xms256m -Xmx512m",
        }
        # Unique, stable Cluster ID must be kept after initialization.
        env["CLUSTER_ID"] = "${KAFKA_CLUSTER_ID:?Generate a Kafka cluster ID using kafka-storage.sh random-uuid}"
        service = {"image":image, "restart":"unless-stopped", "environment":env,
                   "ports":["${BIND_IP:-127.0.0.1}:${APP_PORT:-9092}:9092"],
                   "volumes":["data:/var/lib/kafka/data"]}
        return {"services":{"kafka":service},"volumes":{"data":{}}}, {"BIND_IP":"127.0.0.1","APP_PORT":"9092","KAFKA_ADVERTISED_HOST":"127.0.0.1","KAFKA_CLUSTER_ID":""}
    raise Skip("unsupported core")

def compose_adapted(app, image):
    """Standalone recipes reviewed against upstream images and container paths.
    These deliberately do not execute 1Panel's host lifecycle scripts.
    """
    image_patterns = {
        "mariadb": r"mariadb:\d+\.\d+\.\d+",
        "mongodb": r"mongo:\d+\.\d+\.\d+",
        "valkey": r"valkey/valkey:\d+\.\d+\.\d+",
        "qdrant": r"qdrant/qdrant:v\d+\.\d+\.\d+",
        "meilisearch": r"getmeili/meilisearch:v\d+\.\d+\.\d+",
        "rustfs": r"rustfs/rustfs:\d+\.\d+\.\d+",
        "n8n": r"n8nio/n8n:\d+\.\d+\.\d+",
        "neo4j": r"neo4j:\d+\.\d+\.\d+",
        "grafana": r"grafana/grafana:\d+\.\d+\.\d+",
    }
    if not re.fullmatch(image_patterns[app], image):
        raise Skip("unexpected image for standalone adapter")
    env = {"BIND_IP": "127.0.0.1"}
    service = {"image": image, "restart": "unless-stopped"}
    volumes = {}
    settings = {}
    def port(key, number, target=None):
        env[key] = str(number)
        service.setdefault("ports", []).append(f"${{BIND_IP:-127.0.0.1}}:${{{key}:-{number}}}:{target or number}")
    def volume(key, target):
        volumes[key] = {}
        service.setdefault("volumes", []).append(f"{key}:{target}")
    def required(key):
        env[key] = ""
        return f"${{{key}:?Set {key} before deployment}}"
    if app == "mariadb":
        port("APP_PORT",3306); volume("data","/var/lib/mysql")
        settings["MARIADB_ROOT_PASSWORD"] = required("MARIADB_ROOT_PASSWORD")
    elif app == "mongodb":
        port("APP_PORT",27017); volume("data","/data/db")
        env["MONGO_INITDB_ROOT_USERNAME"] = "admin"
        settings["MONGO_INITDB_ROOT_USERNAME"] = "${MONGO_INITDB_ROOT_USERNAME:-admin}"
        settings["MONGO_INITDB_ROOT_PASSWORD"] = required("MONGO_INITDB_ROOT_PASSWORD")
    elif app == "valkey":
        port("APP_PORT",6379); volume("data","/data")
        service["command"] = ["valkey-server","--appendonly","yes","--requirepass", required("VALKEY_PASSWORD")]
    elif app == "qdrant":
        port("APP_PORT",6333); port("GRPC_PORT",6334)
        volume("data","/qdrant/storage"); volume("snapshots","/qdrant/snapshots")
        settings["QDRANT__SERVICE__API_KEY"] = required("QDRANT_API_KEY")
    elif app == "meilisearch":
        port("APP_PORT",7700); volume("data","/meili_data")
        settings.update(MEILI_MASTER_KEY=required("MEILI_MASTER_KEY"), MEILI_ENV="production", MEILI_NO_ANALYTICS="true")
    elif app == "rustfs":
        port("APP_PORT",9000); port("CONSOLE_PORT",9001); volume("data","/data")
        settings.update(RUSTFS_ACCESS_KEY=required("RUSTFS_ACCESS_KEY"), RUSTFS_SECRET_KEY=required("RUSTFS_SECRET_KEY"), RUSTFS_CONSOLE_ENABLE="true")
    elif app == "n8n":
        port("APP_PORT",5678); volume("data","/home/node/.n8n")
        settings["N8N_ENCRYPTION_KEY"] = required("N8N_ENCRYPTION_KEY")
        # Keep upstream application's secure-cookie default; use HTTPS for remote access.
        settings["GENERIC_TIMEZONE"] = "${TZ:-Asia/Shanghai}"
        env["TZ"] = "Asia/Shanghai"
    elif app == "neo4j":
        port("APP_PORT",7474); port("BOLT_PORT",7687)
        volume("data","/data"); volume("logs","/logs")
        settings["NEO4J_AUTH"] = "neo4j/" + required("NEO4J_PASSWORD")
    elif app == "grafana":
        port("APP_PORT",3000); volume("data","/var/lib/grafana")
        settings["GF_SECURITY_ADMIN_PASSWORD"] = required("GRAFANA_ADMIN_PASSWORD")
    if settings:
        service["environment"] = settings
    return {"services": {app: service}, "volumes": volumes}, env


def convert_volumes(doc, service, path, converted):
    declared = doc.setdefault("volumes", {})
    if not isinstance(declared, dict):
        raise Skip("unsupported volume declarations")
    mounts = []
    for mount in service.get("volumes", []):
        if not isinstance(mount, str):
            raise Skip("long volume syntax requires review")
        parts = mount.split(":")
        if len(parts) not in (2,3):
            raise Skip("bind mount or anonymous volume requires review")
        source, target = parts[:2]
        mode = parts[2] if len(parts) == 3 else None
        if mode not in (None, "rw", "ro"):
            raise Skip("nonstandard volume mode")
        if source in declared and re.fullmatch(r"[a-zA-Z0-9_-]+", source):
            mounts.append(mount)
            continue
        # Explicit local directories only, with no traversal or interpolation.
        if not re.fullmatch(r"\./[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)*", source):
            raise Skip("bind mount or anonymous volume requires review")
        relative = Path(source)
        if relative.name.lower() not in DATA_DIRS or not re.fullmatch(r"/[A-Za-z0-9_./-]+", target) or ".." in Path(target).parts or "." in Path(target.rstrip("/")).name:
            raise Skip("bind mount or anonymous volume requires review")
        if target.rstrip("/") in {"/", "/etc", "/usr", "/var", "/run", "/lib", "/bin", "/proc", "/sys", "/dev", "/root", "/home"}:
            raise Skip("sensitive mount target")
        # No symlink parents, seeded files, executable initialization, or file mounts.
        current = path
        for part in relative.parts:
            current = current / part
            if current.is_symlink() or (current.exists() and not current.is_dir()):
                raise Skip("bind source is not a plain directory")
        if current.exists():
            for item in current.rglob("*"):
                if item.is_symlink() or (not item.is_dir() and item.name != ".gitkeep"):
                    raise Skip("seeded directory requires review")
        # Do not split a parent and child directory into independent volumes.
        if any(other != relative and (other in relative.parents or relative in other.parents) for other in converted):
            raise Skip("overlapping bind directories require review")
        if relative not in converted:
            key = "local_" + hashlib.sha256(str(relative).encode()).hexdigest()[:12]
            if key in declared:
                raise Skip("generated volume name collision")
            converted[relative] = key
            declared[key] = {}
        mounts.append(":".join([converted[relative], target] + ([mode] if mode else [])))
    if "volumes" in service:
        service["volumes"] = mounts


def generic(doc, vmeta, path):
    if set(doc) - {"version", "name", "services", "networks", "volumes"}:
        raise Skip("unsupported compose top-level key")
    if not isinstance(doc.get("services"), dict) or not doc["services"]:
        raise Skip("no services")
    if (path / "scripts").exists() and any((path / "scripts").glob("*.sh")):
        raise Skip("requires lifecycle script review")
    converted = {}
    for name, s in doc["services"].items():
        if not isinstance(s, dict) or set(s) - ALLOWED_SERVICE:
            raise Skip("unsupported service options")
        image = s.get("image")
        if not isinstance(image, str) or ":" not in image or image.endswith(":latest") or "$" in image:
            raise Skip("unversioned or dynamic image")
        s.pop("container_name", None)
        s.pop("hostname", None)
        networks = s.get("networks", [])
        if networks == ["1panel-network"] or networks == {"1panel-network": None}:
            s.pop("networks", None)
        elif networks:
            raise Skip("custom networks require review")
        labels = s.get("labels")
        if isinstance(labels, dict):
            labels.pop("createdBy", None)
        elif labels:
            raise Skip("list-style labels require review")
        convert_volumes(doc, s, path, converted)
        # Reject embedded credentials and env-file dependencies; only dedicated adapters
        # handle credentials. Also reject explicit runtime shell entrypoints/commands.
        env_map = s.get("environment", {})
        if isinstance(env_map, dict):
            if any(SECRET.search(str(k)) for k in env_map):
                raise Skip("credential-bearing environment requires review")
        elif isinstance(env_map, list):
            if any(SECRET.search(str(k).split("=", 1)[0]) for k in env_map):
                raise Skip("credential-bearing environment requires review")
        if s.get("entrypoint") or s.get("command"):
            raise Skip("custom command requires review")
        # Default generic published ports to loopback.
        for i, port in enumerate(s.get("ports", [])):
            if not isinstance(port, str) or port.count(":") != 1:
                raise Skip("nonstandard port mapping")
            s["ports"][i] = "${BIND_IP:-127.0.0.1}:" + port
    if set(doc.get("networks", {})) - {"1panel-network"}:
        raise Skip("custom network declaration")
    for name, item in doc.get("volumes", {}).items():
        if item not in (None, {}):
            raise Skip("external or custom volume")
    doc.pop("networks", None)
    doc.pop("name", None)
    doc.pop("version", None)
    fields = vmeta.get("additionalProperties", {}).get("formFields", [])
    defaults = {f.get("envKey"): f for f in fields if isinstance(f, dict) and f.get("envKey")}
    dump = yaml.safe_dump(doc, allow_unicode=True, sort_keys=False)
    if "CONTAINER_NAME" in dump or "1panel-network" in dump:
        raise Skip("remaining panel-specific dependency")
    if re.search(r"(?:^|[^a-zA-Z0-9_])\$(?!\$|\{)[A-Za-z_]", dump):
        raise Skip("unsupported bare variable")
    env = {}
    for var, suffix in VAR.findall(dump):
        if var in env:
            continue
        field = defaults.get(var, {})
        if SECRET.search(var) or field.get("type") == "password" or field.get("random"):
            raise Skip("credentials require dedicated adapter")
        if var == "BIND_IP":
            env[var] = "127.0.0.1"
        elif var in defaults and isinstance(field.get("default"), (str, int, float, bool)):
            val = field["default"]
            if any(c in str(val) for c in "\r\n$#'\""):
                raise Skip("unsafe or complex dotenv default")
            env[var] = str(val).lower() if isinstance(val, bool) else str(val)
        elif suffix.startswith(":-"):
            continue
        else:
            raise Skip("unresolved variable: " + var)
    return doc, env

def validate_compose(folder, env):
    # Render config only: never download images, execute containers or run upstream scripts.
    if not shutil.which("docker"):
        raise RuntimeError("Docker Compose CLI is required for release validation")
    with tempfile.TemporaryDirectory() as td:
        path = Path(td) / "validation.env"
        dummy = {key: value or ("MkU3OEVBNTcwNTJENDM2Qk" if key == "KAFKA_CLUSTER_ID" else "test-only-placeholder") for key, value in env.items()}
        path.write_text("".join(f"{k}={v}\n" for k,v in dummy.items()))
        cmd = ["docker","compose","--project-name","arcane-validation","--env-file",str(path),"-f",str(folder/"compose.yaml"),"config","--quiet"]
        result = subprocess.run(cmd, env={"PATH":os.environ["PATH"], "HOME":os.environ.get("HOME","/tmp")}, capture_output=True, text=True, timeout=45)
        if result.returncode:
            raise Skip("compose config validation failed: "+result.stderr[:500])

def generate(source, output, base, repo, revision, schema, require_compose=False):
    tmp = Path(tempfile.mkdtemp(prefix="arcane-build-", dir=output.parent))
    templates = []
    skipped = []
    try:
        for app in sorted((source / "apps").iterdir()):
            if not app.is_dir() or not re.fullmatch(r"[a-z0-9-]+", app.name):
                continue
            try:
                rootmeta = read_yaml(app / "data.yml")
                name, desc, tags = label(rootmeta, app.name)
                versions = version_dirs(app)
            except (OSError, ValueError, TypeError, AttributeError, yaml.YAMLError) as e:
                skipped.append({"app":app.name,"reason":str(e)})
                continue
            if app.name == "kafka":
                skipped.append({"app": app.name,"reason":"Use kafka-apache adapter; Bitnami variation not reviewed"})
                continue
            selected = []
            if app.name in {"mysql", "redis"}:
                seen = set()
                for version in versions:
                    major_minor = ".".join(version.name.split(".")[:2])
                    if major_minor not in seen:
                        selected.append(version)
                        seen.add(major_minor)
            else:
                selected = versions[:1]
            if not selected:
                skipped.append({"app":app.name,"reason":"no supported numeric version with compose"})
            for ver in selected:
                try:
                    doc = read_yaml(ver / "docker-compose.yml")
                    if app.name in CORE:
                        image = next(iter(doc["services"].values()))["image"]
                        compose, env = compose_core(app.name, image, ver.name)
                    elif app.name in ADAPTED:
                        image = next(iter(doc["services"].values()))["image"]
                        compose, env = compose_adapted(app.name, image)
                    else:
                        compose, env = generic(doc, read_yaml(ver / "data.yml"), ver)
                    slug = app.name + "-" + ver.name.replace(".", "-")
                    # Stable identifier for supported major/minor series, rather than patch.
                    if app.name in {"mysql", "redis"}:
                        slug = app.name + "-" + "-".join(ver.name.split(".")[:2])
                    elif app.name == "kafka-apache":
                        slug = "kafka-apache"
                    else:
                        slug = app.name
                    folder = tmp / "templates" / slug
                    folder.mkdir(parents=True)
                    source_url = f"{UPSTREAM}/tree/{revision}/apps/{app.name}/{ver.name}"
                    cn = f"{name} {ver.name}"
                    notes = "首次使用请修改 .env；默认仅监听 127.0.0.1。需要内网访问时，将 BIND_IP 改为宿主机内网 IP 并限制访问。"
                    if app.name == "mysql" and version_key(ver)[:2] < (8, 0):
                        cn += "（旧版本，仅兼容测试）"
                        notes += " 此 MySQL 系列已停止常规维护，不建议新生产部署。"
                    if app.name in ADAPTED:
                        notes += " 独立部署适配版，使用命名卷；不兼容直接迁移 1Panel 数据目录。"
                    if app.name == "n8n":
                        notes += " 保留加密密钥，远程访问请配置 HTTPS。"
                    if app.name == "meilisearch":
                        notes += " 主密钥至少 16 字节。"
                    if app.name == "neo4j":
                        notes += " 密码至少 8 个字符。"
                    if app.name == "kafka-apache":
                        notes += " 单节点 KRaft、PLAINTEXT 无认证；仅可信网络使用。先生成 Cluster ID 并固定保存，内网客户端需正确设置 advertised host。"
                    compose_text = f"# Adapted from {source_url}\n" + yaml.safe_dump(compose, allow_unicode=True, sort_keys=False)
                    env_text = "# Fill required values before deployment.\n" + "".join(f"{k}={v}\n" for k,v in sorted(env.items()))
                    readme = f"# {cn}\n\n{desc}\n\n{notes}\n\n上游：{source_url}\n\n转换版 GPL-3.0；原作者许可与来源见仓库 LICENSE 和上游目录。\n"
                    if app.name == "kafka-apache":
                        readme += f"\n生成 Cluster ID: `docker run --rm {image} /opt/kafka/bin/kafka-storage.sh random-uuid`\n"
                    for fn, content in [("compose.yaml",compose_text),(".env.example",env_text),("README.md",readme)]:
                        (folder / fn).write_text(content, encoding="utf-8")
                    if require_compose:
                        try:
                            validate_compose(folder, env)
                        except Skip:
                            shutil.rmtree(folder)
                            raise
                    digest = hashlib.sha256((compose_text + "\0" + env_text + "\0" + readme).encode()).hexdigest()
                    url = f"{base}/templates/{slug}"
                    templates.append({"id":slug,"name":cn,"description":desc+"。"+notes,"version":ver.name,
                                      "author":"1Panel-dev / Arcane AppStore CN","compose_url":f"{url}/compose.yaml",
                                      "env_url":f"{url}/.env.example","documentation_url":f"{url}/README.md",
                                      "content_hash":digest,"tags":tags})
                except (Skip, OSError, ValueError, TypeError, KeyError, AttributeError, yaml.YAMLError) as e:
                    skipped.append({"app": app.name, "version":ver.name, "reason":str(e)})
        if not {s["id"] for s in templates} >= {"mysql-8-4","kafka-apache"} or not any(t["id"].startswith("redis-") for t in templates):
            raise RuntimeError("Core template coverage failed; not publishing")
        registry = {"$schema":"https://registry.getarcane.app/schema.json","name":"Arcane 中文应用商店","description":"1Panel 应用模板独立适配，自动同步","version":"1.0.0","author":"Arcane AppStore CN","url":repo,"templates":sorted(templates,key=lambda x:x["id"])}
        Draft7Validator(schema,format_checker=FormatChecker()).validate(registry)
        if len({t["id"] for t in templates})!=len(templates):
            raise RuntimeError("Duplicate IDs")
        (tmp/"registry.json").write_text(json.dumps(registry,ensure_ascii=False,indent=2)+"\n",encoding="utf-8")
        (tmp/"report.json").write_text(json.dumps({"source":UPSTREAM,"revision":revision,"published":len(templates),"skipped":skipped},ensure_ascii=False,indent=2)+"\n",encoding="utf-8")
        # Preserve upstream GPL and source URL; do not copy executable lifecycle scripts.
        if (source/"LICENSE").is_file():
            shutil.copyfile(source/"LICENSE", tmp/"UPSTREAM-LICENSE")
        if output.exists():
            shutil.rmtree(output)
        tmp.rename(output)
        return registry
    finally:
        if tmp.exists():
            shutil.rmtree(tmp)

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--source",type=Path,required=True)
    parser.add_argument("--output",type=Path,default=Path("dist"))
    parser.add_argument("--base-url",required=True)
    parser.add_argument("--repo-url",required=True)
    parser.add_argument("--revision",default=None)
    parser.add_argument("--require-compose",action="store_true")
    args=parser.parse_args()
    revision=args.revision or subprocess.check_output(["git","-C",str(args.source),"rev-parse","HEAD"],text=True).strip()
    args.output.parent.mkdir(parents=True,exist_ok=True)
    schema=json.loads(Path(__file__).with_name("schema.json").read_text())
    result=generate(args.source,args.output,args.base_url.rstrip("/"),args.repo_url,revision,schema,args.require_compose)
    print(f"Published {len(result['templates'])} templates; see {args.output}/report.json")

if __name__=="__main__":
    main()
