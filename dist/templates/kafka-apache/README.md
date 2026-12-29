# Kafka (Apache) 4.4.0

采用 Apache Kafka 官方镜像的事件流平台

首次使用请修改 .env；默认仅监听 127.0.0.1。需要内网访问时，将 BIND_IP 改为宿主机内网 IP 并限制访问。 单节点 KRaft、PLAINTEXT 无认证；仅可信网络使用。先生成 Cluster ID 并固定保存，内网客户端需正确设置 advertised host。

上游：https://github.com/1Panel-dev/appstore/tree/725ec70a07be507f90ff36ea4365462aa560103c/apps/kafka-apache/4.4.0

转换版 GPL-3.0；原作者许可与来源见仓库 LICENSE 和上游目录。

生成 Cluster ID: `docker run --rm apache/kafka:4.4.0 /opt/kafka/bin/kafka-storage.sh random-uuid`
