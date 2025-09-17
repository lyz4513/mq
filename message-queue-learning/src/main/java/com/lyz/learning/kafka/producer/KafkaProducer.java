package com.lyz.learning.kafka.producer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.lyz.learning.kafka.model.KafkaMessage;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;
import org.springframework.util.concurrent.ListenableFuture;
import org.springframework.util.concurrent.ListenableFutureCallback;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Kafka消息生产者
 * 
 * 演示Kafka的各种消息发送模式和特性：
 * 1. 同步发送 - 等待发送结果
 * 2. 异步发送 - 非阻塞发送
 * 3. 批量发送 - 提高吞吐量
 * 4. 分区发送 - 指定分区
 * 5. 带回调的发送 - 处理发送结果
 * 6. 事务发送 - 保证消息一致性
 * 
 * 学习要点：
 * - Kafka生产者的配置和使用
 * - 消息分区策略的影响
 * - 同步vs异步发送的权衡
 * - 消息确认机制（acks）
 * - 重试机制和幂等性
 * - 事务消息的使用场景
 * 
 * 性能优化要点：
 * - 批量大小（batch.size）
 * - 延迟时间（linger.ms）
 * - 压缩类型（compression.type）
 * - 缓冲区大小（buffer.memory）
 * 
 * @author lyz
 * @version 1.0.0
 */
@Component
public class KafkaProducer {

    private static final Logger logger = LoggerFactory.getLogger(KafkaProducer.class);

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    // ==================== 基础发送方法 ====================

    /**
     * 发送简单消息（异步）
     * 
     * 这是最基本的发送方式，适用于对发送结果不敏感的场景
     * 
     * @param topic 主题名称
     * @param message 消息内容
     */
    public void sendSimpleMessage(String topic, String message) {
        logger.info("发送简单消息到主题: {}, 消息: {}", topic, message);
        
        try {
            kafkaTemplate.send(topic, message);
            logger.info("消息发送成功");
        } catch (Exception e) {
            logger.error("消息发送失败", e);
        }
    }

    /**
     * 发送带键的消息
     * 
     * 消息键用于分区策略，相同键的消息会发送到同一分区
     * 这保证了消息的顺序性
     * 
     * @param topic 主题名称
     * @param key 消息键
     * @param message 消息内容
     */
    public void sendMessageWithKey(String topic, String key, String message) {
        logger.info("发送带键消息到主题: {}, 键: {}, 消息: {}", topic, key, message);
        
        try {
            kafkaTemplate.send(topic, key, message);
            logger.info("带键消息发送成功");
        } catch (Exception e) {
            logger.error("带键消息发送失败", e);
        }
    }

    /**
     * 发送到指定分区
     * 
     * 直接指定分区号，绕过分区策略
     * 适用于需要精确控制消息分布的场景
     * 
     * @param topic 主题名称
     * @param partition 分区号
     * @param key 消息键
     * @param message 消息内容
     */
    public void sendToPartition(String topic, Integer partition, String key, String message) {
        logger.info("发送消息到主题: {}, 分区: {}, 键: {}, 消息: {}", topic, partition, key, message);
        
        try {
            kafkaTemplate.send(topic, partition, key, message);
            logger.info("指定分区消息发送成功");
        } catch (Exception e) {
            logger.error("指定分区消息发送失败", e);
        }
    }

    // ==================== 同步发送方法 ====================

    /**
     * 同步发送消息
     * 
     * 阻塞等待发送结果，适用于对消息可靠性要求高的场景
     * 性能较低，但可以确保消息发送成功
     * 
     * @param topic 主题名称
     * @param key 消息键
     * @param message 消息内容
     * @return 发送结果
     */
    public SendResult<String, String> sendSyncMessage(String topic, String key, String message) {
        logger.info("同步发送消息到主题: {}, 键: {}, 消息: {}", topic, key, message);
        
        try {
            // 同步发送，等待结果
            ListenableFuture<SendResult<String, String>> future = kafkaTemplate.send(topic, key, message);
            SendResult<String, String> result = future.get(10, TimeUnit.SECONDS);
            
            RecordMetadata metadata = result.getRecordMetadata();
            logger.info("同步发送成功 - 主题: {}, 分区: {}, 偏移量: {}, 时间戳: {}", 
                    metadata.topic(), metadata.partition(), metadata.offset(), metadata.timestamp());
            
            return result;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.error("同步发送被中断", e);
            throw new RuntimeException("同步发送被中断", e);
        } catch (ExecutionException | TimeoutException e) {
            logger.error("同步发送失败", e);
            throw new RuntimeException("同步发送失败", e);
        }
    }

    // ==================== 异步发送方法 ====================

    /**
     * 异步发送消息（带回调）
     * 
     * 非阻塞发送，通过回调处理发送结果
     * 适用于高吞吐量场景
     * 
     * @param topic 主题名称
     * @param key 消息键
     * @param message 消息内容
     */
    public void sendAsyncMessage(String topic, String key, String message) {
        logger.info("异步发送消息到主题: {}, 键: {}, 消息: {}", topic, key, message);
        
        ListenableFuture<SendResult<String, String>> future = kafkaTemplate.send(topic, key, message);
        
        future.addCallback(new ListenableFutureCallback<SendResult<String, String>>() {
            @Override
            public void onSuccess(SendResult<String, String> result) {
                RecordMetadata metadata = result.getRecordMetadata();
                logger.info("异步发送成功 - 主题: {}, 分区: {}, 偏移量: {}, 时间戳: {}", 
                        metadata.topic(), metadata.partition(), metadata.offset(), metadata.timestamp());
            }

            @Override
            public void onFailure(Throwable ex) {
                logger.error("异步发送失败 - 主题: {}, 键: {}, 消息: {}", topic, key, message, ex);
            }
        });
    }

    // ==================== 对象消息发送 ====================

    /**
     * 发送对象消息
     * 
     * 将Java对象序列化为JSON后发送
     * 
     * @param topic 主题名称
     * @param kafkaMessage 消息对象
     */
    public void sendObjectMessage(String topic, KafkaMessage kafkaMessage) {
        logger.info("发送对象消息到主题: {}, 消息ID: {}", topic, kafkaMessage.getMessageId());
        
        try {
            String jsonMessage = objectMapper.writeValueAsString(kafkaMessage);
            String key = kafkaMessage.getMessageKey() != null ? kafkaMessage.getMessageKey() : kafkaMessage.getMessageId();
            
            kafkaTemplate.send(topic, key, jsonMessage);
            logger.info("对象消息发送成功");
        } catch (Exception e) {
            logger.error("对象消息发送失败", e);
        }
    }

    /**
     * 异步发送对象消息（带回调）
     * 
     * @param topic 主题名称
     * @param kafkaMessage 消息对象
     */
    public void sendObjectMessageAsync(String topic, KafkaMessage kafkaMessage) {
        logger.info("异步发送对象消息到主题: {}, 消息ID: {}", topic, kafkaMessage.getMessageId());
        
        try {
            String jsonMessage = objectMapper.writeValueAsString(kafkaMessage);
            String key = kafkaMessage.getMessageKey() != null ? kafkaMessage.getMessageKey() : kafkaMessage.getMessageId();
            
            ListenableFuture<SendResult<String, String>> future = kafkaTemplate.send(topic, key, jsonMessage);
            
            future.addCallback(new ListenableFutureCallback<SendResult<String, String>>() {
                @Override
                public void onSuccess(SendResult<String, String> result) {
                    RecordMetadata metadata = result.getRecordMetadata();
                    logger.info("对象消息异步发送成功 - 消息ID: {}, 主题: {}, 分区: {}, 偏移量: {}", 
                            kafkaMessage.getMessageId(), metadata.topic(), metadata.partition(), metadata.offset());
                }

                @Override
                public void onFailure(Throwable ex) {
                    logger.error("对象消息异步发送失败 - 消息ID: {}", kafkaMessage.getMessageId(), ex);
                }
            });
        } catch (Exception e) {
            logger.error("对象消息序列化失败", e);
        }
    }

    // ==================== 批量发送方法 ====================

    /**
     * 批量发送消息
     * 
     * 批量发送可以提高吞吐量，减少网络开销
     * 
     * @param topic 主题名称
     * @param messages 消息列表
     */
    public void sendBatchMessages(String topic, List<KafkaMessage> messages) {
        logger.info("批量发送消息到主题: {}, 消息数量: {}", topic, messages.size());
        
        List<CompletableFuture<SendResult<String, String>>> futures = new ArrayList<>();
        
        for (KafkaMessage message : messages) {
            try {
                String jsonMessage = objectMapper.writeValueAsString(message);
                String key = message.getMessageKey() != null ? message.getMessageKey() : message.getMessageId();
                
                ListenableFuture<SendResult<String, String>> future = kafkaTemplate.send(topic, key, jsonMessage);
                
                // 转换为CompletableFuture以便批量处理
                CompletableFuture<SendResult<String, String>> completableFuture = new CompletableFuture<>();
                future.addCallback(
                    completableFuture::complete,
                    completableFuture::completeExceptionally
                );
                futures.add(completableFuture);
                
            } catch (Exception e) {
                logger.error("批量消息序列化失败 - 消息ID: {}", message.getMessageId(), e);
            }
        }
        
        // 等待所有消息发送完成
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
            .thenRun(() -> logger.info("批量消息发送完成"))
            .exceptionally(throwable -> {
                logger.error("批量消息发送失败", throwable);
                return null;
            });
    }

    // ==================== 带消息头的发送 ====================

    /**
     * 发送带消息头的消息
     * 
     * 消息头可以携带元数据，不影响消息体
     * 
     * @param topic 主题名称
     * @param key 消息键
     * @param message 消息内容
     * @param headers 消息头
     */
    public void sendMessageWithHeaders(String topic, String key, String message, 
                                     List<Header> headers) {
        logger.info("发送带消息头的消息到主题: {}, 键: {}, 消息: {}", topic, key, message);
        
        try {
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, null, key, message, headers);
            kafkaTemplate.send(record);
            logger.info("带消息头的消息发送成功");
        } catch (Exception e) {
            logger.error("带消息头的消息发送失败", e);
        }
    }

    // ==================== 业务场景示例 ====================

    /**
     * 发送用户注册消息
     * 
     * 业务场景：用户注册成功后发送消息
     * 
     * @param userId 用户ID
     * @param username 用户名
     * @param email 邮箱
     */
    public void sendUserRegistrationMessage(String userId, String username, String email) {
        logger.info("发送用户注册消息 - 用户ID: {}, 用户名: {}", userId, username);
        
        KafkaMessage message = KafkaMessage.createUserMessage(userId, "REGISTER", 
                String.format("用户注册成功: %s (%s)", username, email));
        message.addProperty("username", username);
        message.addProperty("email", email);
        message.addProperty("registrationTime", System.currentTimeMillis());
        
        sendObjectMessageAsync("user-events", message);
    }

    /**
     * 发送订单状态变更消息
     * 
     * 业务场景：订单状态发生变化时发送消息
     * 
     * @param orderId 订单ID
     * @param userId 用户ID
     * @param oldStatus 原状态
     * @param newStatus 新状态
     */
    public void sendOrderStatusChangeMessage(String orderId, String userId, String oldStatus, String newStatus) {
        logger.info("发送订单状态变更消息 - 订单ID: {}, 状态: {} -> {}", orderId, oldStatus, newStatus);
        
        KafkaMessage message = KafkaMessage.createOrderMessage(orderId, userId, newStatus,
                String.format("订单状态从 %s 变更为 %s", oldStatus, newStatus));
        message.addProperty("oldStatus", oldStatus);
        message.addProperty("changeTime", System.currentTimeMillis());
        
        // 添加消息头
        List<Header> headers = new ArrayList<>();
        headers.add(new RecordHeader("eventType", "ORDER_STATUS_CHANGE".getBytes(StandardCharsets.UTF_8)));
        headers.add(new RecordHeader("version", "1.0".getBytes(StandardCharsets.UTF_8)));
        
        try {
            String jsonMessage = objectMapper.writeValueAsString(message);
            sendMessageWithHeaders("order-events", orderId, jsonMessage, headers);
        } catch (Exception e) {
            logger.error("订单状态变更消息发送失败", e);
        }
    }

    /**
     * 发送系统日志消息
     * 
     * 业务场景：系统日志收集
     * 
     * @param level 日志级别
     * @param logger 日志记录器
     * @param message 日志消息
     */
    public void sendLogMessage(String level, String logger, String message) {
        KafkaMessage logMessage = KafkaMessage.createLogMessage(level, logger, message);
        sendObjectMessage("system-logs", logMessage);
    }

    /**
     * 发送指标数据
     * 
     * 业务场景：系统监控指标收集
     * 
     * @param metricName 指标名称
     * @param metricValue 指标值
     * @param source 数据源
     */
    public void sendMetricMessage(String metricName, Object metricValue, String source) {
        KafkaMessage metricMessage = KafkaMessage.createMetricMessage(metricName, metricValue, source);
        sendObjectMessage("system-metrics", metricMessage);
    }

    /**
     * 发送通知消息
     * 
     * 业务场景：用户通知
     * 
     * @param userId 用户ID
     * @param notificationType 通知类型
     * @param title 通知标题
     * @param content 通知内容
     */
    public void sendNotificationMessage(String userId, String notificationType, String title, String content) {
        logger.info("发送通知消息 - 用户ID: {}, 类型: {}, 标题: {}", userId, notificationType, title);
        
        KafkaMessage message = KafkaMessage.createNotificationMessage(userId, notificationType, content);
        message.addProperty("title", title);
        message.addProperty("priority", "NORMAL");
        message.addProperty("channel", "SYSTEM");
        
        sendObjectMessageAsync("user-notifications", message);
    }

    // ==================== 工具方法 ====================

    /**
     * 刷新生产者缓冲区
     * 
     * 强制发送缓冲区中的所有消息
     */
    public void flush() {
        logger.info("刷新Kafka生产者缓冲区");
        kafkaTemplate.flush();
    }

    /**
     * 获取生产者指标
     * 
     * @return 生产者指标信息
     */
    public String getProducerMetrics() {
        return kafkaTemplate.getProducerFactory().getMetrics().toString();
    }
}