# Arcane 中文应用商店

将 1Panel 官方应用商店中的 Docker Compose 应用适配成 Arcane Registry。
这是社区转换工具，不是 1Panel 或 Arcane 官方项目。

## 使用

首次发布成功后，在 Arcane 的项目模板 → 管理注册表中添加：

```text
https://raw.githubusercontent.com/<GitHub-owner>/<repo>/main/dist/registry.json
```

请先在 GitHub Actions 手动运行 **Sync Arcane registry**，确认绿色通过。
仓库应为公开仓库，否则 Arcane 无法匿名读取 raw URL。
Actions 每天 03:23（北京时间）自动同步，也支持手动运行。
无需额外容器、数据库、GitHub Pages 或个人访问令牌。
如仓库策略阻止 Actions 写入 main，需要管理员调整发布方式或授权。

## 安全边界和模板覆盖

- MySQL、Redis 按上游每个 major.minor 系列选择最新补丁版本。
- Apache Kafka 采用官方镜像单节点 KRaft，默认 loopback 访问；不是生产 HA 集群。
- MySQL 旧版只用于遗留兼容测试；密码必须自行填写。
- 独立适配 MariaDB、MongoDB、Valkey、Qdrant、Meilisearch、RustFS、n8n、Neo4j、Grafana，初始化密钥不预填。
- 自动适配其他简单应用：版本固定、简单端口、无外部网络、无自定义生命周期脚本或凭据。允许明确属于应用的空目录转换为项目命名卷，禁止预置配置、宿主机路径、软链接、目录重叠及未知挂载。
- 命名卷不自动继承 1Panel 原有数据目录；镜像实际写权限、初始化与功能仍需部署验证。
- 不兼容的模板记录到 `dist/report.json`，不为了数量强行发布。
- 不执行上游安装脚本、不部署应用、不申请宿主机权限。CI 仅运行 `docker compose config --quiet`，不 pull/up。
- 默认发布端口仅监听 127.0.0.1；需远程访问时修改 BIND_IP 为宿主机内网 IP，并限制访问。
- 请先检查端口、密钥、挂载与镜像版本。配置检查不代表应用已经启动成功。
- 当前只同步 1Panel 官方源，社区源及 CasaOS 需要单独适配、审查和许可确认。

## 本地开发

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python -m unittest discover -s tests -v
git clone --depth 1 --branch dev --filter=blob:none --sparse https://github.com/1Panel-dev/appstore.git upstream
git -C upstream sparse-checkout set apps
python sync.py --source upstream --output dist \
  --base-url https://raw.githubusercontent.com/YOUR_NAME/arcane-appstore-cn/main/dist \
  --repo-url https://github.com/YOUR_NAME/arcane-appstore-cn \
  --require-compose
```

`--require-compose` 启用发布前配置渲染校验；不传则仅做静态转换与 JSON Schema 验证。
`dist/` 为生成目录，重新运行会替换它。

## 来源与许可证

- 上游：<https://github.com/1Panel-dev/appstore>（GPL-3.0）。
- 每个生成模板保留上游 Git 提交和目录链接，并标识为适配版本；原上游许可复制到 `dist/UPSTREAM-LICENSE`。
- 本项目 schema 按以下官方规范独立编写： <https://github.com/getarcaneapp/templates/blob/main/schema.json>，用于验证输出字段。
- 转换器及适配模板按 GPL-3.0 发布，参见 LICENSE。各容器镜像按其自身许可分发。
