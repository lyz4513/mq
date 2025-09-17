# 消息队列学习项目

## 项目简介

这是一个完整的Java项目，专门用于学习RabbitMQ和Kafka消息队列技术。项目包含了从基础概念到高级应用的完整示例，适合初学者系统性学习消息队列技术。

## 项目特色

- 🚀 **完整的项目结构**：标准Maven项目，可直接导入IDE运行
- 📚 **丰富的示例代码**：涵盖RabbitMQ和Kafka的各种使用场景
- 🔧 **详细的中文注释**：每个核心类都有详细的中文注释说明
- 📖 **完整的学习文档**：包含技术原理说明和面试题解析
- 🧪 **完整的测试用例**：可以直接运行的测试示例
- 🎯 **渐进式学习路径**：从简单到复杂的学习建议

## 项目结构

```
message-queue-learning/
├── src/
│   ├── main/
│   │   ├── java/
│   │   │   └── com/lyz/learning/
│   │   │       ├── MessageQueueLearningApplication.java  # 主启动类
│   │   │       ├── rabbitmq/                            # RabbitMQ模块
│   │   │       │   ├── config/
│   │   │       │   │   └── RabbitMQConfig.java          # RabbitMQ配置
│   │   │       │   ├── producer/
│   │   │       │   │   └── RabbitMQProducer.java        # RabbitMQ生产者
│   │   │       │   ├── consumer/
│   │   │       │   │   └── RabbitMQConsumer.java        # RabbitMQ消费者
│   │   │       │   └── model/
│   │   │       │       └── MessageData.java             # 消息数据模型
│   │   │       ├── kafka/                               # Kafka模块
│   │   │       │   ├── config/
│   │   │       │   │   └── KafkaConfig.java             # Kafka配置
│   │   │       │   ├── producer/
│   │   │       │   │   └── KafkaProducer.java           # Kafka生产者
│   │   │       │   ├── consumer/
│   │   │       │   │   └── KafkaConsumer.java           # Kafka消费者
│   │   │       │   └── model/
│   │   │       │       └── KafkaMessage.java            # Kafka消息模型
│   │   │       └── examples/
│   │   │           └── MessageQueueExamples.java        # 综合示例
│   │   └── resources/
│   │       └── application.yml                          # 应用配置
│   └── test/
│       └── java/
│           └── com/lyz/learning/
│               ├── rabbitmq/
│               │   └── RabbitMQTest.java                 # RabbitMQ测试
│               └── kafka/
│                   └── KafkaTest.java                    # Kafka测试
├── docs/                                                # 文档目录
│   ├── 技术原理说明.md                                   # 技术原理文档
│   ├── 面试题解析.md                                     # 面试题解析
│   └── 学习路径指南.md                                   # 学习路径指南
├── pom.xml                                              # Maven配置
└── README.md                                            # 项目说明
```

## 环境要求

### 基础环境
- **JDK**: 8 或更高版本
- **Maven**: 3.6 或更高版本
- **IDE**: IntelliJ IDEA 或 Eclipse（推荐IntelliJ IDEA）

### 消息队列环境

#### RabbitMQ安装

**Windows环境：**
1. 下载并安装Erlang：https://www.erlang.org/downloads
2. 下载并安装RabbitMQ：https://www.rabbitmq.com/download.html
3. 启动RabbitMQ服务：
   ```cmd
   rabbitmq-server
   ```
4. 启用管理插件：
   ```cmd
   rabbitmq-plugins enable rabbitmq_management
   ```
5. 访问管理界面：http://localhost:15672 (用户名/密码：guest/guest)

**Docker方式（推荐）：**
```bash
# 启动RabbitMQ容器
docker run -d --name rabbitmq \
  -p 5672:5672 \
  -p 15672:15672 \
  rabbitmq:3-management

# 查看容器状态
docker ps
```

#### Kafka安装

**下载和启动：**
```bash
# 下载Kafka
wget https://downloads.apache.org/kafka/2.8.0/kafka_2.13-2.8.0.tgz
tar -xzf kafka_2.13-2.8.0.tgz
cd kafka_2.13-2.8.0

# 启动ZooKeeper
bin/zookeeper-server-start.sh config/zookeeper.properties

# 启动Kafka
bin/kafka-server-start.sh config/server.properties
```

**Docker方式（推荐）：**
```bash
# 创建docker-compose.yml
version: '3'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:latest
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000

  kafka:
    image: confluentinc/cp-kafka:latest
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1

# 启动服务
docker-compose up -d
```

## 快速开始

### 1. 克隆项目
```bash
git clone <项目地址>
cd message-queue-learning
```

### 2. 导入IDE
- 使用IntelliJ IDEA：File → Open → 选择项目目录
- 使用Eclipse：File → Import → Existing Maven Projects

### 3. 安装依赖
```bash
mvn clean install
```

### 4. 配置连接信息
编辑 `src/main/resources/application.yml`：
```yaml
spring:
  rabbitmq:
    host: localhost
    port: 5672
    username: guest
    password: guest
  kafka:
    bootstrap-servers: localhost:9092
```

### 5. 运行项目
```bash
# 方式1：使用Maven
mvn spring-boot:run

# 方式2：使用IDE
# 直接运行 MessageQueueLearningApplication.java 的main方法
```

### 6. 验证环境
运行测试用例验证环境是否正常：
```bash
# 运行RabbitMQ测试
mvn test -Dtest=RabbitMQTest

# 运行Kafka测试
mvn test -Dtest=KafkaTest
```

## 学习路径

### 第一阶段：基础概念理解（1-2天）

**学习目标：**
- 理解消息队列的基本概念和作用
- 了解RabbitMQ和Kafka的基本架构

**学习内容：**
1. 阅读 `docs/技术原理说明.md`
2. 理解项目结构和代码组织
3. 运行基础示例代码

**实践任务：**
```java
// 1. 运行简单的消息发送和接收
@Test
public void testSimpleMessage() {
    // 查看 RabbitMQTest.testSimpleQueue()
    // 查看 KafkaTest.testSimpleMessage()
}
```

### 第二阶段：RabbitMQ深入学习（3-4天）

**学习目标：**
- 掌握RabbitMQ的各种Exchange类型
- 理解消息确认机制
- 学会处理死信队列

**学习内容：**
1. 学习 `RabbitMQConfig.java` 中的配置
2. 理解 `RabbitMQProducer.java` 中的发送模式
3. 分析 `RabbitMQConsumer.java` 中的消费模式

**实践任务：**
```java
// 1. 实现工作队列模式
@Test
public void testWorkQueue() {
    // 参考 RabbitMQTest.testWorkQueue()
}

// 2. 实现发布订阅模式
@Test
public void testPubSub() {
    // 参考 RabbitMQTest.testPubSub()
}

// 3. 实现路由模式
@Test
public void testRouting() {
    // 参考 RabbitMQTest.testRouting()
}
```

### 第三阶段：Kafka深入学习（3-4天）

**学习目标：**
- 理解Kafka的分区和副本机制
- 掌握消费者组的使用
- 学会偏移量管理

**学习内容：**
1. 学习 `KafkaConfig.java` 中的配置
2. 理解 `KafkaProducer.java` 中的分区策略
3. 分析 `KafkaConsumer.java` 中的消费策略

**实践任务：**
```java
// 1. 实现分区发送
@Test
public void testPartitionSend() {
    // 参考 KafkaTest.testPartitionSend()
}

// 2. 实现消费者组
@Test
public void testConsumerGroup() {
    // 参考 KafkaTest.testConsumerGroup()
}

// 3. 实现手动偏移量管理
@Test
public void testManualOffset() {
    // 参考 KafkaTest.testManualOffsetCommit()
}
```

### 第四阶段：高级特性学习（2-3天）

**学习目标：**
- 掌握消息的可靠性保证
- 理解性能优化策略
- 学会故障处理

**学习内容：**
1. 学习消息确认和重试机制
2. 理解批量处理和压缩
3. 掌握监控和告警

**实践任务：**
```java
// 1. 实现消息确认
@Test
public void testMessageConfirm() {
    // 参考相关测试用例
}

// 2. 实现批量处理
@Test
public void testBatchProcessing() {
    // 参考性能测试用例
}
```

### 第五阶段：实战项目（3-5天）

**学习目标：**
- 设计完整的消息队列架构
- 实现业务场景应用
- 掌握最佳实践

**学习内容：**
1. 学习 `MessageQueueExamples.java` 中的业务场景
2. 设计自己的业务场景
3. 实现完整的解决方案

**实践任务：**
```java
// 1. 设计电商订单处理系统
// 2. 实现日志收集系统
// 3. 设计实时通知系统
```

## 常见问题解决

### 连接问题

**RabbitMQ连接失败：**
```java
// 检查服务是否启动
rabbitmqctl status

// 检查端口是否开放
telnet localhost 5672

// 检查用户权限
rabbitmqctl list_users
```

**Kafka连接失败：**
```bash
# 检查Kafka服务
jps | grep Kafka

# 检查主题列表
kafka-topics.sh --list --bootstrap-server localhost:9092

# 测试连接
kafka-console-producer.sh --topic test --bootstrap-server localhost:9092
```

### 性能问题

**消息积压：**
```java
// 增加消费者数量
// 优化消息处理逻辑
// 调整批量处理参数
```

**内存溢出：**
```java
// 调整JVM参数
-Xms512m -Xmx1024m

// 优化消息大小
// 使用消息压缩
```

### 开发建议

1. **从简单开始**：先运行基础示例，再逐步学习复杂特性
2. **理论结合实践**：阅读文档的同时运行相应的代码
3. **多做实验**：修改参数观察不同的行为
4. **记录笔记**：记录学习过程中的问题和解决方案
5. **参考最佳实践**：学习项目中的代码规范和设计模式

## 学习资源

### 官方文档
- [RabbitMQ官方文档](https://www.rabbitmq.com/documentation.html)
- [Kafka官方文档](https://kafka.apache.org/documentation/)

### 推荐书籍
- 《RabbitMQ实战指南》
- 《Kafka权威指南》
- 《分布式系统概念与设计》

### 在线资源
- [RabbitMQ教程](https://www.rabbitmq.com/getstarted.html)
- [Kafka快速入门](https://kafka.apache.org/quickstart)

## 贡献指南

欢迎提交Issue和Pull Request来改进这个项目：

1. Fork项目
2. 创建特性分支
3. 提交更改
4. 推送到分支
5. 创建Pull Request

## 许可证

本项目采用MIT许可证，详见LICENSE文件。

## 联系方式

如果在学习过程中遇到问题，可以通过以下方式联系：

- 提交GitHub Issue
- 发送邮件至：[your-email@example.com]

---

**祝你学习愉快！🎉**