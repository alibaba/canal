## 编译和更新 RocketMQ 插件

以修改 `CanalRocketMQProducer` 为例，canal server 在 `canal.serverMode=rocketMQ` 时，通过 SPI 加载 `plugin` 目录下的 RocketMQ 插件。

### 编译

切换到与线上 canal server 一致的版本，在 canal 源码根目录执行：

```bash
mvn -pl connector/rocketmq-connector -am -DskipTests -Dmaven.javadoc.skip=true -Dgpg.skip=true package
```

打包时会将带依赖的 jar 复制到 `deployer/target/canal/plugin/`。可以用下面的命令确认 jar 中包含生产者实现和 SPI 配置：

```bash
jar tf deployer/target/canal/plugin/connector.rocketmq-*-jar-with-dependencies.jar | grep -E 'CanalRocketMQProducer.class|spi.CanalMQProducer$'
```

### 更新 canal server

1. 停止 canal server，将安装目录 `plugin/` 下原来的 `connector.rocketmq-版本号-jar-with-dependencies.jar` 备份到其他目录。
2. 将新编译的同名 jar 复制到 `plugin/` 目录。
3. 启动 canal server，在日志中搜索 `extension classpath dir`，确认插件加载目录。

插件加载器会扫描目录下所有以 `.jar` 结尾的文件，备份时注意不要在该目录下保留两份 RocketMQ 插件。
