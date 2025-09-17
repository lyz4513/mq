package com.lyz.learning.kafka.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.lyz.learning.kafka.model.KafkaMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.PartitionOffset;
import org.springframework.kafka.annotation.TopicPartition;
import org.springframework.kafka.listener.AcknowledgingMessageListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Kafka消息消费者
 * 
 * 演示Kafka的各种消息消费模式和特性：
 * 1. 简单消费 - 基础消息消费
 * 2. 批量消费 - 批量处理消息
 * 3. 手动确认 - 控制偏移量提交
 * 4. 分区消费 - 指定分区消费
 * 5. 消费者组 - 负载均衡消费
 * 6. 异常处理 - 消费失败处理
 * 
 * 学习要点：
 * - Kafka消费者的配置和使用
 * - 消费者组的概念和作用
 * - 偏移量管理策略
 * - 消息确认机制
 * - 分区分配策略
 * - 消费者重平衡
 * 
 * 性能优化要点：
 * - 批量消费大小（max.poll.records）
 * - 拉取间隔（fetch.min.bytes, fetch.max.wait.ms）
 * - 会话超时（session.timeout.ms）
 * - 心跳间隔（heartbeat.interval.ms）
 * 
 * @author lyz
 * @version 1.0.0
 */
@Component
public class KafkaConsumer {

    private static final Logger logger = LoggerFactory.getLogger(KafkaConsumer.class);

    @Autowired
    private ObjectMapper objectMapper;

    // 消息计数器
    private final AtomicInteger messageCount = new AtomicInteger(0);
    private final AtomicInteger userEventCount = new AtomicInteger(0);
    private final AtomicInteger orderEventCount = new AtomicInteger(0);
    private final AtomicInteger logCount = new AtomicInteger(0);
    private final AtomicInteger metricCount = new AtomicInteger(0);
    private final AtomicInteger notificationCount = new AtomicInteger(0);

    // ==================== 基础消费方法 ====================

    /**
     * 消费学习主题的消息（自动确认）
     * 
     * 这是最基本的消费方式，Spring Boot会自动确认消息
     * 适用于消息处理简单且不需要精确控制的场景
     * 
     * @param message 消息内容
     * @param partition 分区号
     * @param offset 偏移量
     * @param timestamp 时间戳
     */
    @KafkaListener(topics = "learning-topic", groupId = "learning-group")
    public void consumeLearningMessage(
            @Payload String message,
            @Header(KafkaHeaders.RECEIVED_PARTITION_ID) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(KafkaHeaders.RECEIVED_TIMESTAMP) long timestamp) {
        
        int count = messageCount.incrementAndGet();
        logger.info("消费学习消息 [{}] - 分区: {}, 偏移量: {}, 时间戳: {}, 消息: {}", 
                count, partition, offset, timestamp, message);
        
        try {
            // 模拟消息处理
            processLearningMessage(message);
            logger.info("学习消息处理成功");
        } catch (Exception e) {
            logger.error("学习消息处理失败", e);
            // 在自动确认模式下，即使处理失败，消息也会被确认
            // 实际应用中需要考虑错误处理策略
        }
    }

    /**
     * 消费测试主题的消息（手动确认）
     * 
     * 手动确认模式，只有在消息处理成功后才确认
     * 适用于对消息可靠性要求高的场景
     * 
     * @param record 消息记录
     * @param acknowledgment 确认对象
     */
    @KafkaListener(topics = "test-topic", groupId = "test-group", 
                   containerFactory = "kafkaListenerContainerFactory")
    public void consumeTestMessage(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        logger.info("消费测试消息 - 键: {}, 值: {}, 分区: {}, 偏移量: {}", 
                record.key(), record.value(), record.partition(), record.offset());
        
        try {
            // 处理消息
            processTestMessage(record.key(), record.value());
            
            // 手动确认消息
            acknowledgment.acknowledge();
            logger.info("测试消息处理并确认成功");
        } catch (Exception e) {
            logger.error("测试消息处理失败，不确认消息", e);
            // 不调用acknowledge()，消息不会被确认
            // 消费者重启后会重新消费此消息
        }
    }

    // ==================== 批量消费方法 ====================

    /**
     * 批量消费消息
     * 
     * 一次性消费多条消息，提高处理效率
     * 适用于可以批量处理的业务场景
     * 
     * @param records 消息记录列表
     * @param acknowledgment 确认对象
     */
    @KafkaListener(topics = "batch-topic", groupId = "batch-group",
                   containerFactory = "batchKafkaListenerContainerFactory")
    public void consumeBatchMessages(List<ConsumerRecord<String, String>> records, Acknowledgment acknowledgment) {
        logger.info("批量消费消息，数量: {}", records.size());
        
        try {
            for (ConsumerRecord<String, String> record : records) {
                logger.info("处理批量消息 - 键: {}, 值: {}, 分区: {}, 偏移量: {}", 
                        record.key(), record.value(), record.partition(), record.offset());
                
                // 处理单条消息
                processBatchMessage(record.key(), record.value());
            }
            
            // 批量确认所有消息
            acknowledgment.acknowledge();
            logger.info("批量消息处理并确认成功");
        } catch (Exception e) {
            logger.error("批量消息处理失败", e);
            // 可以选择部分确认或全部不确认
            // 这里选择全部不确认
        }
    }

    // ==================== 指定分区消费 ====================

    /**
     * 消费指定分区的消息
     * 
     * 只消费特定分区的消息，适用于需要精确控制的场景
     * 
     * @param message 消息内容
     * @param partition 分区号
     * @param offset 偏移量
     */
    @KafkaListener(
        topicPartitions = @TopicPartition(topic = "partition-topic", partitions = {"0", "1"}),
        groupId = "partition-group"
    )
    public void consumePartitionMessage(
            @Payload String message,
            @Header(KafkaHeaders.RECEIVED_PARTITION_ID) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {
        
        logger.info("消费指定分区消息 - 分区: {}, 偏移量: {}, 消息: {}", partition, offset, message);
        
        try {
            processPartitionMessage(partition, message);
            logger.info("分区消息处理成功");
        } catch (Exception e) {
            logger.error("分区消息处理失败", e);
        }
    }

    /**
     * 从指定偏移量开始消费
     * 
     * 从特定偏移量开始消费消息，适用于数据回放场景
     * 
     * @param message 消息内容
     * @param partition 分区号
     * @param offset 偏移量
     */
    @KafkaListener(
        topicPartitions = @TopicPartition(
            topic = "offset-topic", 
            partitionOffsets = @PartitionOffset(partition = "0", initialOffset = "100")
        ),
        groupId = "offset-group"
    )
    public void consumeFromOffset(
            @Payload String message,
            @Header(KafkaHeaders.RECEIVED_PARTITION_ID) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {
        
        logger.info("从指定偏移量消费消息 - 分区: {}, 偏移量: {}, 消息: {}", partition, offset, message);
        
        try {
            processOffsetMessage(message);
            logger.info("偏移量消息处理成功");
        } catch (Exception e) {
            logger.error("偏移量消息处理失败", e);
        }
    }

    // ==================== 业务场景消费者 ====================

    /**
     * 消费用户事件消息
     * 
     * 业务场景：处理用户相关事件
     * 
     * @param record 消息记录
     * @param acknowledgment 确认对象
     */
    @KafkaListener(topics = "user-events", groupId = "user-event-group")
    public void consumeUserEvent(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        int count = userEventCount.incrementAndGet();
        logger.info("消费用户事件 [{}] - 键: {}, 分区: {}, 偏移量: {}", 
                count, record.key(), record.partition(), record.offset());
        
        try {
            // 解析消息
            KafkaMessage kafkaMessage = objectMapper.readValue(record.value(), KafkaMessage.class);
            
            // 处理用户事件
            processUserEvent(kafkaMessage);
            
            // 确认消息
            acknowledgment.acknowledge();
            logger.info("用户事件处理成功 - 消息ID: {}", kafkaMessage.getMessageId());
        } catch (Exception e) {
            logger.error("用户事件处理失败", e);
            // 可以实现重试逻辑或发送到死信队列
        }
    }

    /**
     * 消费订单事件消息
     * 
     * 业务场景：处理订单相关事件
     * 
     * @param record 消息记录
     * @param acknowledgment 确认对象
     */
    @KafkaListener(topics = "order-events", groupId = "order-event-group")
    public void consumeOrderEvent(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        int count = orderEventCount.incrementAndGet();
        logger.info("消费订单事件 [{}] - 键: {}, 分区: {}, 偏移量: {}", 
                count, record.key(), record.partition(), record.offset());
        
        try {
            // 解析消息
            KafkaMessage kafkaMessage = objectMapper.readValue(record.value(), KafkaMessage.class);
            
            // 检查消息头
            for (Header header : record.headers()) {
                String key = header.key();
                String value = new String(header.value(), StandardCharsets.UTF_8);
                logger.info("消息头 - {}: {}", key, value);
            }
            
            // 处理订单事件
            processOrderEvent(kafkaMessage);
            
            // 确认消息
            acknowledgment.acknowledge();
            logger.info("订单事件处理成功 - 消息ID: {}", kafkaMessage.getMessageId());
        } catch (Exception e) {
            logger.error("订单事件处理失败", e);
        }
    }

    /**
     * 消费系统日志消息
     * 
     * 业务场景：系统日志收集和分析
     * 
     * @param record 消息记录
     */
    @KafkaListener(topics = "system-logs", groupId = "log-group")
    public void consumeLogMessage(ConsumerRecord<String, String> record) {
        int count = logCount.incrementAndGet();
        
        try {
            KafkaMessage kafkaMessage = objectMapper.readValue(record.value(), KafkaMessage.class);
            
            // 处理日志消息（通常是存储到日志系统）
            processLogMessage(kafkaMessage);
            
            // 每处理100条日志输出一次统计
            if (count % 100 == 0) {
                logger.info("已处理日志消息: {} 条", count);
            }
        } catch (Exception e) {
            logger.error("日志消息处理失败", e);
        }
    }

    /**
     * 消费系统指标消息
     * 
     * 业务场景：系统监控指标收集
     * 
     * @param records 消息记录列表（批量消费）
     * @param acknowledgment 确认对象
     */
    @KafkaListener(topics = "system-metrics", groupId = "metric-group",
                   containerFactory = "batchKafkaListenerContainerFactory")
    public void consumeMetricMessages(List<ConsumerRecord<String, String>> records, Acknowledgment acknowledgment) {
        int count = metricCount.addAndGet(records.size());
        logger.info("批量消费指标消息，本批数量: {}, 总计: {}", records.size(), count);
        
        try {
            for (ConsumerRecord<String, String> record : records) {
                KafkaMessage kafkaMessage = objectMapper.readValue(record.value(), KafkaMessage.class);
                processMetricMessage(kafkaMessage);
            }
            
            acknowledgment.acknowledge();
            logger.info("指标消息批量处理成功");
        } catch (Exception e) {
            logger.error("指标消息批量处理失败", e);
        }
    }

    /**
     * 消费用户通知消息
     * 
     * 业务场景：用户通知推送
     * 
     * @param record 消息记录
     * @param acknowledgment 确认对象
     */
    @KafkaListener(topics = "user-notifications", groupId = "notification-group")
    public void consumeNotificationMessage(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        int count = notificationCount.incrementAndGet();
        logger.info("消费通知消息 [{}] - 键: {}, 分区: {}, 偏移量: {}", 
                count, record.key(), record.partition(), record.offset());
        
        try {
            KafkaMessage kafkaMessage = objectMapper.readValue(record.value(), KafkaMessage.class);
            
            // 处理通知消息
            processNotificationMessage(kafkaMessage);
            
            acknowledgment.acknowledge();
            logger.info("通知消息处理成功 - 消息ID: {}", kafkaMessage.getMessageId());
        } catch (Exception e) {
            logger.error("通知消息处理失败", e);
        }
    }

    // ==================== 消息处理方法 ====================

    /**
     * 处理学习消息
     */
    private void processLearningMessage(String message) {
        // 模拟消息处理逻辑
        logger.debug("处理学习消息: {}", message);
        
        // 模拟处理时间
        try {
            Thread.sleep(100);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * 处理测试消息
     */
    private void processTestMessage(String key, String message) {
        logger.debug("处理测试消息 - 键: {}, 消息: {}", key, message);
        
        // 模拟可能的处理异常
        if (message.contains("error")) {
            throw new RuntimeException("模拟处理异常");
        }
    }

    /**
     * 处理批量消息
     */
    private void processBatchMessage(String key, String message) {
        logger.debug("处理批量消息 - 键: {}, 消息: {}", key, message);
    }

    /**
     * 处理分区消息
     */
    private void processPartitionMessage(int partition, String message) {
        logger.debug("处理分区 {} 的消息: {}", partition, message);
    }

    /**
     * 处理偏移量消息
     */
    private void processOffsetMessage(String message) {
        logger.debug("处理偏移量消息: {}", message);
    }

    /**
     * 处理用户事件
     */
    private void processUserEvent(KafkaMessage message) {
        logger.info("处理用户事件 - 类型: {}, 业务类型: {}, 内容: {}", 
                message.getMessageType(), message.getBusinessType(), message.getContent());
        
        String action = (String) message.getProperty("action");
        if ("REGISTER".equals(action)) {
            // 处理用户注册事件
            handleUserRegistration(message);
        } else if ("LOGIN".equals(action)) {
            // 处理用户登录事件
            handleUserLogin(message);
        }
    }

    /**
     * 处理订单事件
     */
    private void processOrderEvent(KafkaMessage message) {
        logger.info("处理订单事件 - 类型: {}, 业务类型: {}, 内容: {}", 
                message.getMessageType(), message.getBusinessType(), message.getContent());
        
        String orderId = (String) message.getProperty("orderId");
        String status = (String) message.getProperty("status");
        
        // 根据订单状态执行不同的业务逻辑
        switch (status) {
            case "CREATED":
                handleOrderCreated(orderId, message);
                break;
            case "PAID":
                handleOrderPaid(orderId, message);
                break;
            case "SHIPPED":
                handleOrderShipped(orderId, message);
                break;
            case "DELIVERED":
                handleOrderDelivered(orderId, message);
                break;
            default:
                logger.warn("未知的订单状态: {}", status);
        }
    }

    /**
     * 处理日志消息
     */
    private void processLogMessage(KafkaMessage message) {
        String level = (String) message.getProperty("level");
        String logger = (String) message.getProperty("logger");
        
        // 根据日志级别进行不同处理
        if ("ERROR".equals(level)) {
            // 错误日志需要特殊处理，可能需要告警
            handleErrorLog(logger, message.getContent());
        }
        
        // 存储日志到日志系统（如ELK）
        storeLogMessage(message);
    }

    /**
     * 处理指标消息
     */
    private void processMetricMessage(KafkaMessage message) {
        String metricName = (String) message.getProperty("metricName");
        Object metricValue = message.getProperty("metricValue");
        
        // 存储指标到监控系统
        storeMetric(metricName, metricValue, message);
    }

    /**
     * 处理通知消息
     */
    private void processNotificationMessage(KafkaMessage message) {
        String userId = message.getReceiver();
        String notificationType = message.getBusinessType();
        String title = (String) message.getProperty("title");
        
        // 发送通知给用户
        sendNotificationToUser(userId, notificationType, title, message.getContent());
    }

    // ==================== 业务处理方法 ====================

    private void handleUserRegistration(KafkaMessage message) {
        logger.info("处理用户注册事件: {}", message.getContent());
        // 实现用户注册后的业务逻辑
        // 例如：发送欢迎邮件、初始化用户数据等
    }

    private void handleUserLogin(KafkaMessage message) {
        logger.info("处理用户登录事件: {}", message.getContent());
        // 实现用户登录后的业务逻辑
        // 例如：记录登录日志、更新最后登录时间等
    }

    private void handleOrderCreated(String orderId, KafkaMessage message) {
        logger.info("处理订单创建事件 - 订单ID: {}", orderId);
        // 实现订单创建后的业务逻辑
        // 例如：库存检查、支付准备等
    }

    private void handleOrderPaid(String orderId, KafkaMessage message) {
        logger.info("处理订单支付事件 - 订单ID: {}", orderId);
        // 实现订单支付后的业务逻辑
        // 例如：库存扣减、发货准备等
    }

    private void handleOrderShipped(String orderId, KafkaMessage message) {
        logger.info("处理订单发货事件 - 订单ID: {}", orderId);
        // 实现订单发货后的业务逻辑
        // 例如：物流跟踪、用户通知等
    }

    private void handleOrderDelivered(String orderId, KafkaMessage message) {
        logger.info("处理订单送达事件 - 订单ID: {}", orderId);
        // 实现订单送达后的业务逻辑
        // 例如：确认收货、评价提醒等
    }

    private void handleErrorLog(String logger, String content) {
        logger.warn("检测到错误日志 - 记录器: {}, 内容: {}", logger, content);
        // 实现错误日志的特殊处理
        // 例如：发送告警、记录到错误跟踪系统等
    }

    private void storeLogMessage(KafkaMessage message) {
        // 模拟存储日志到日志系统
        logger.debug("存储日志消息到日志系统");
    }

    private void storeMetric(String metricName, Object metricValue, KafkaMessage message) {
        // 模拟存储指标到监控系统
        logger.debug("存储指标 {} = {} 到监控系统", metricName, metricValue);
    }

    private void sendNotificationToUser(String userId, String type, String title, String content) {
        // 模拟发送通知给用户
        logger.info("发送通知给用户 {} - 类型: {}, 标题: {}, 内容: {}", userId, type, title, content);
    }

    // ==================== 统计方法 ====================

    /**
     * 获取消费统计信息
     */
    public String getConsumerStats() {
        return String.format(
                "消费统计 - 总消息: %d, 用户事件: %d, 订单事件: %d, 日志: %d, 指标: %d, 通知: %d",
                messageCount.get(), userEventCount.get(), orderEventCount.get(),
                logCount.get(), metricCount.get(), notificationCount.get()
        );
    }

    /**
     * 重置消费统计
     */
    public void resetStats() {
        messageCount.set(0);
        userEventCount.set(0);
        orderEventCount.set(0);
        logCount.set(0);
        metricCount.set(0);
        notificationCount.set(0);
        logger.info("消费统计已重置");
    }
}