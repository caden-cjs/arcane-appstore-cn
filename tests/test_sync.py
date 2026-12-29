import json
import tempfile
import unittest
from pathlib import Path

import yaml

from sync import Skip, compose_core, compose_adapted, generic, generate

class ConversionTests(unittest.TestCase):
    def test_mysql_keeps_version_and_replaces_panel_requirements(self):
        c,e=compose_core("mysql","mysql:8.4.13","8.4.13")
        self.assertEqual(c["services"]["mysql"]["image"],"mysql:8.4.13")
        self.assertEqual(e["MYSQL_ROOT_PASSWORD"],"")
        self.assertNotIn("1panel-network",str(c))
        self.assertIn("127.0.0.1",c["services"]["mysql"]["ports"][0])

    def test_redis_requires_password(self):
        c,e=compose_core("redis","redis:8.12.2","8.12.2")
        self.assertIn("--requirepass",c["services"]["redis"]["command"])
        self.assertEqual(e["REDIS_PASSWORD"],"")

    def test_kafka_single_node(self):
        c,e=compose_core("kafka-apache","apache/kafka:4.4.0","4.4.0")
        self.assertEqual(len(c["services"]),1)
        self.assertEqual(e["KAFKA_CLUSTER_ID"],"")
        self.assertIn("kafka:19092",c["services"]["kafka"]["environment"]["KAFKA_ADVERTISED_LISTENERS"])

    def test_core_rejects_mismatched_image(self):
        with self.assertRaises(Skip):
            compose_core("mysql","unknown/mysql:latest","8.4.0")

    def test_generic_converts_simple_template(self):
        with tempfile.TemporaryDirectory() as d:
            doc={"services":{"web":{"image":"nginx:1.28","container_name":"${CONTAINER_NAME}","networks":["1panel-network"],"ports":["${PORT}:80"],"volumes":["data:/data"]}},"networks":{"1panel-network":{"external":True}},"volumes":{"data":{}}}
            c,e=generic(doc,{"additionalProperties":{"formFields":[{"envKey":"PORT","default":8080}]}},Path(d))
            self.assertNotIn("networks",c)
            self.assertEqual(e["PORT"],"8080")
            self.assertEqual(e["BIND_IP"],"127.0.0.1")

    def test_rejects_unsafe_or_incomplete(self):
        inputs=[
          {"privileged":True},
          {"volumes":["./conf/my.cnf:/etc/my.cnf"]},
          {"volumes":["/var/run/docker.sock:/var/run/docker.sock"]},
          {"environment":{"API_KEY":"abc"}},
          {"environment":{"A":"${UNKNOWN}"}},
          {"build":"."},
          {"network_mode":"host"},
          {"command":"sh -c setup.sh"},
        ]
        with tempfile.TemporaryDirectory() as d:
            for extra in inputs:
                with self.subTest(extra=extra),self.assertRaises(Skip):
                    generic({"services":{"x":{"image":"nginx:1.28",**extra}}},{},Path(d))

    def test_local_empty_directories_become_shared_named_volumes(self):
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)
            (path/"data").mkdir()
            (path/"data"/".gitkeep").touch()
            doc={"services":{"a":{"image":"nginx:1.28","volumes":["./data:/data"]},
                             "b":{"image":"nginx:1.28","volumes":["./data:/storage:ro"]}}}
            c,e=generic(doc,{},path)
            name=next(iter(c["volumes"]))
            self.assertTrue(name.startswith("local_"))
            self.assertEqual(c["services"]["a"]["volumes"],[name+":/data"])
            self.assertEqual(c["services"]["b"]["volumes"],[name+":/storage:ro"])

    def test_bind_conversion_rejects_seeded_symlink_and_overlap(self):
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)
            (path/"config").mkdir()
            (path/"config"/"app.yml").write_text("important: true")
            (path/"data").symlink_to(path/"config",target_is_directory=True)
            for mounts in [["./config:/config"],["./data:/data"],
                           ["./storage:/data","./storage/cache:/cache"],
                           ["./logs:/etc"],["./../data:/data"],
                           ["./cache:/some/file.conf"]]:
                with self.subTest(mounts=mounts),self.assertRaises(Skip):
                    generic({"services":{"a":{"image":"nginx:1.28","volumes":mounts}}},{},path)

    def test_lifecycle_scripts_still_require_review(self):
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)
            (path/"scripts").mkdir()
            (path/"scripts"/"init.sh").write_text("chown -R 1000:1000 data")
            with self.assertRaises(Skip):
                generic({"services":{"a":{"image":"nginx:1.28","volumes":["./data:/data"]}}},{},path)

    def test_adapters_require_credentials_and_keep_pinned_image(self):
        cases=[("mariadb","mariadb:11.8.10","MARIADB_ROOT_PASSWORD"),
               ("mongodb","mongo:8.3.18","MONGO_INITDB_ROOT_PASSWORD"),
               ("valkey","valkey/valkey:9.0.9","VALKEY_PASSWORD"),
               ("qdrant","qdrant/qdrant:v1.21.0","QDRANT_API_KEY"),
               ("meilisearch","getmeili/meilisearch:v1.60.2","MEILI_MASTER_KEY"),
               ("rustfs","rustfs/rustfs:1.1.0","RUSTFS_SECRET_KEY"),
               ("n8n","n8nio/n8n:2.49.9","N8N_ENCRYPTION_KEY"),
               ("neo4j","neo4j:5.26.35","NEO4J_PASSWORD"),
               ("grafana","grafana/grafana:13.4.1","GRAFANA_ADMIN_PASSWORD")]
        for app,image,key in cases:
            with self.subTest(app=app):
                c,e=compose_adapted(app,image)
                self.assertEqual(c["services"][app]["image"],image)
                self.assertEqual(e[key],"")
                self.assertIn(key+":?",str(c))
                self.assertTrue(all("127.0.0.1" in p for p in c["services"][app]["ports"]))
                self.assertFalse(c["services"][app].get("privileged",False))
                with self.assertRaises(Skip):
                    compose_adapted(app,"unknown/image:latest")

    def test_full_generation_and_schema(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            for app,ver,image in [("mysql","8.4.13","mysql:8.4.13"),("mysql","8.4.12","mysql:8.4.12"),("redis","8.12.2","redis:8.12.2"),("kafka-apache","4.4.0","apache/kafka:4.4.0")]:
                p=root/"upstream"/"apps"/app/ver
                p.mkdir(parents=True)
                (p.parent/"data.yml").write_text("name: "+app+"\n")
                (p/"docker-compose.yml").write_text(yaml.safe_dump({"services":{app:{"image":image}}}))
            schema=json.loads(Path("schema.json").read_text())
            output=root/"dist"
            reg=generate(root/"upstream",output,"https://example.org/dist","https://example.org/repo","abc",schema)
            self.assertEqual(len(reg["templates"]),3)
            self.assertEqual(next(t for t in reg["templates"] if t["id"]=="mysql-8-4")["version"],"8.4.13")
            previous=(output/"registry.json").read_bytes()
            generate(root/"upstream",output,"https://example.org/dist","https://example.org/repo","abc",schema)
            self.assertEqual(previous,(output/"registry.json").read_bytes())
            for t in reg["templates"]:
                self.assertTrue((output/"templates"/t["id"]/"compose.yaml").is_file())
            self.assertTrue((output/"report.json").is_file())

if __name__=="__main__": unittest.main()
