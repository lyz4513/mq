package com.lyz.learning.kafka.config;

import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka配置类
 * 
 * 配置说明：
 * 1. 生产者配置：序列化器、确认机制、重试策略等
 * 2. 消费者配置：反序列化器、消费者组、偏移量管理等
 * 3. 主题配置：分区数、副本数、压缩策略等
 * 4. 管理配置：主题创建、分区管理等
 * 
 * 学习要点：
 * - 理解Kafka的核心概念：主题、分区、副本、消费者组
 * - 掌握生产者和消费者的关键配置参数
 * - 了解消息序列化和反序列化机制
 * - 学会主题和分区的设计原则
 * 
 * 性能调优要点：
 * - 合理设置批量大小和缓冲区
 * - 选择合适的压缩算法
 * - 配置适当的并发消费者数量
 * - 优化偏移量提交策略
 * 
 * @author lyz
 * @version 1.0.0
 */
@Configuration
@EnableKafka
public class KafkaConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.group-id}")
    private String groupId;

    // ==================== 主题名称常量 ====================
    public static final String SIMPLE_TOPIC = "simple-topic";
    public static final String PARTITIONED_TOPIC = "partitioned-topic";
    public static final String REPLICATED_TOPIC = "replicated-topic";
    public static final String USER_TOPIC = "user-topic";
    public static final String ORDER_TOPIC = "order-topic";
    public static final String LOG_TOPIC = "log-topic";

    // ==================== 生产者配置 ====================

    /**
     * 生产者配置
     * 
     * 关键配置说明：
     * - bootstrap.servers: Kafka集群地址
     * - key.serializer: 键序列化器
     * - value.serializer: 值序列化器
     * - acks: 确认机制（0/1/all）
     * - retries: 重试次数
     * - batch.size: 批量发送大小
     * - linger.ms: 等待时间
     * - buffer.memory: 缓冲区大小
     * - compression.type: 压缩类型
     */
    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> configProps = new HashMap<>();
        
        // 基础配置
        configProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        
        // 可靠性配置
        configProps.put(ProducerConfig.ACKS_CONFIG, "all"); // 等待所有副本确认
        configProps.put(ProducerConfig.RETRIES_CONFIG, 3); // 重试3次
        configProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true); // 启用幂等性
        
        // 性能配置
        configProps.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384); // 16KB批量大小
        configProps.put(ProducerConfig.LINGER_MS_CONFIG, 5); // 等待5ms
        configProps.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 33554432); // 32MB缓冲区
        configProps.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "gzip"); // GZIP压缩
        
        // 超时配置
        configProps.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 30000); // 请求超时30秒
        configProps.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120000); // 交付超时2分钟
        
        return new DefaultKafkaProducerFactory<>(configProps);
    }

    /**
     * KafkaTemplate配置
     * 
     * KafkaTemplate是Spring Kafka提供的高级API，简化了消息发送操作
     */
    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate() {
        KafkaTemplate<String, Object> template = new KafkaTemplate<>(producerFactory());
        
        // 设置默认主题
        template.setDefaultTopic(SIMPLE_TOPIC);
        
        return template;
    }

    // ==================== 消费者配置 ====================

    /**
     * 消费者配置
     * 
     * 关键配置说明：
     * - bootstrap.servers: Kafka集群地址
     * - group.id: 消费者组ID
     * - key.deserializer: 键反序列化器
     * - value.deserializer: 值反序列化器
     * - auto.offset.reset: 偏移量重置策略
     * - enable.auto.commit: 是否自动提交偏移量
     * - max.poll.records: 单次拉取最大记录数
     * - session.timeout.ms: 会话超时时间
     */
    @Bean
    public ConsumerFactory<String, Object> consumerFactory() {
        Map<String, Object> configProps = new HashMap<>();
        
        // 基础配置
        configProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        configProps.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        configProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        configProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        
        // JSON反序列化配置
        configProps.put(JsonDeserializer.TRUSTED_PACKAGES, "*"); // 信任所有包
        configProps.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, false); // 不使用类型信息头
        configProps.put(JsonDeserializer.VALUE_DEFAULT_TYPE, "com.lyz.learning.kafka.model.KafkaMessage");
        
        // 偏移量配置
        configProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"); // 从最早的消息开始消费
        configProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false); // 手动提交偏移量
        
        // 性能配置
        configProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500); // 单次最多拉取500条记录
        configProps.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 1024); // 最小拉取1KB
        configProps.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 500); // 最大等待500ms
        
        // 会话配置
        configProps.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 30000); // 会话超时30秒
        configProps.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 10000); // 心跳间隔10秒
        
        return new DefaultKafkaConsumerFactory<>(configProps);
    }

    /**
     * 消费者监听器容器工厂配置
     * 
     * 配置消费者的并发处理、错误处理、偏移量提交等
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, Object> factory = 
            new ConcurrentKafkaListenerContainerFactory<>();
        
        factory.setConsumerFactory(consumerFactory());
        
        // 并发配置
        factory.setConcurrency(3); // 3个并发消费者
        
        // 确认模式配置
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        
        // 错误处理配置
        factory.setCommonErrorHandler(new org.springframework.kafka.listener.DefaultErrorHandler());
        
        return factory;
    }

    /**
     * 特定消费者组的监听器工厂
     */
    @Bean("userGroupListenerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, Object> userGroupListenerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, Object> factory = 
            new ConcurrentKafkaListenerContainerFactory<>();
        
        // 创建专门的消费者工厂
        Map<String, Object> configProps = new HashMap<>();
        configProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        configProps.put(ConsumerConfig.GROUP_ID_CONFIG, "user-group");
        configProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        configProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        configProps.put(JsonDeserializer.TRUSTED_PACKAGES, "*");
        configProps.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, false);
        configProps.put(JsonDeserializer.VALUE_DEFAULT_TYPE, "com.lyz.learning.kafka.model.KafkaMessage");
        configProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        configProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        
        factory.setConsumerFactory(new DefaultKafkaConsumerFactory<>(configProps));
        factory.setConcurrency(2);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        
        return factory;
    }

    // ==================== 管理配置 ====================

    /**
     * Kafka管理客户端配置
     * 
     * 用于创建主题、管理分区等管理操作
     */
    @Bean
    public KafkaAdmin kafkaAdmin() {
        Map<String, Object> configs = new HashMap<>();
        configs.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        return new KafkaAdmin(configs);
    }

    // ==================== 主题配置 ====================

    /**
     * 简单主题：单分区，单副本
     * 适用于简单的消息传递场景
     */
    @Bean
    public NewTopic simpleTopic() {
        return TopicBuilder.name(SIMPLE_TOPIC)
                .partitions(1) // 1个分区
                .replicas(1) // 1个副本
                .config("cleanup.policy", "delete") // 删除策略
                .config("retention.ms", "604800000") // 保留7天
                .build();
    }

    /**
     * 分区主题：多分区，单副本
     * 适用于需要并行处理的场景
     */
    @Bean
    public NewTopic partitionedTopic() {
        return TopicBuilder.name(PARTITIONED_TOPIC)
                .partitions(3) // 3个分区
                .replicas(1) // 1个副本
                .config("cleanup.policy", "delete")
                .config("retention.ms", "604800000")
                .config("compression.type", "gzip") // 启用压缩
                .build();
    }

    /**
     * 副本主题：多分区，多副本
     * 适用于高可用性要求的场景
     */
    @Bean
    public NewTopic replicatedTopic() {
        return TopicBuilder.name(REPLICATED_TOPIC)
                .partitions(3) // 3个分区
                .replicas(1) // 在单机环境下只能设置1个副本
                .config("cleanup.policy", "delete")
                .config("retention.ms", "604800000")
                .config("min.insync.replicas", "1") // 最小同步副本数
                .build();
    }

    /**
     * 用户主题：用于用户相关消息
     */
    @Bean
    public NewTopic userTopic() {
        return TopicBuilder.name(USER_TOPIC)
                .partitions(2)
                .replicas(1)
                .config("cleanup.policy", "delete")
                .config("retention.ms", "1209600000") // 保留14天
                .build();
    }

    /**
     * 订单主题：用于订单相关消息
     */
    @Bean
    public NewTopic orderTopic() {
        return TopicBuilder.name(ORDER_TOPIC)
                .partitions(4) // 4个分区，支持更高并发
                .replicas(1)
                .config("cleanup.policy", "delete")
                .config("retention.ms", "2592000000") // 保留30天
                .config("segment.ms", "86400000") // 日志段滚动时间24小时
                .build();
    }

    /**
     * 日志主题：用于日志收集
     */
    @Bean
    public NewTopic logTopic() {
        return TopicBuilder.name(LOG_TOPIC)
                .partitions(2)
                .replicas(1)
                .config("cleanup.policy", "delete")
                .config("retention.ms", "259200000") // 保留3天
                .config("compression.type", "lz4") // 使用LZ4压缩，适合日志
                .build();
    }
}