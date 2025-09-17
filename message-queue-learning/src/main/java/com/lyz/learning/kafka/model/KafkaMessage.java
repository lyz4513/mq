package com.lyz.learning.kafka.model;

import com.fasterxml.jackson.annotation.JsonFormat;

import java.io.Serializable;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.Map;

/**
 * Kafka消息数据模型
 * 
 * 用于在Kafka中传输的消息对象
 * 包含消息的基本信息和扩展属性
 * 
 * 学习要点：
 * - Kafka消息的结构设计
 * - 消息键的作用和分区策略
 * - 消息头的使用场景
 * - 序列化和反序列化的注意事项
 * 
 * 设计原则：
 * - 消息应该包含足够的上下文信息
 * - 避免消息过大影响性能
 * - 考虑消息的向前和向后兼容性
 * - 合理设计消息键以实现负载均衡
 * 
 * @author lyz
 * @version 1.0.0
 */
public class KafkaMessage implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * 消息ID（唯一标识）
     */
    private String messageId;

    /**
     * 消息键（用于分区策略）
     */
    private String messageKey;

    /**
     * 消息内容
     */
    private String content;

    /**
     * 消息类型
     */
    private String messageType;

    /**
     * 业务类型
     */
    private String businessType;

    /**
     * 发送者
     */
    private String sender;

    /**
     * 接收者
     */
    private String receiver;

    /**
     * 创建时间
     */
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private LocalDateTime createTime;

    /**
     * 业务时间（可能与创建时间不同）
     */
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private LocalDateTime businessTime;

    /**
     * 消息版本
     */
    private String version;

    /**
     * 消息来源
     */
    private String source;

    /**
     * 目标主题
     */
    private String targetTopic;

    /**
     * 分区键（用于指定分区）
     */
    private String partitionKey;

    /**
     * 扩展属性
     */
    private Map<String, Object> properties;

    // ==================== 构造方法 ====================

    public KafkaMessage() {
        this.createTime = LocalDateTime.now();
        this.businessTime = LocalDateTime.now();
        this.version = "1.0";
        this.properties = new HashMap<>();
    }

    public KafkaMessage(String content) {
        this();
        this.content = content;
        this.messageId = generateMessageId();
    }

    public KafkaMessage(String messageKey, String content, String messageType) {
        this(content);
        this.messageKey = messageKey;
        this.messageType = messageType;
    }

    public KafkaMessage(String messageKey, String content, String messageType, String businessType) {
        this(messageKey, content, messageType);
        this.businessType = businessType;
    }

    // ==================== Getter和Setter方法 ====================

    public String getMessageId() {
        return messageId;
    }

    public void setMessageId(String messageId) {
        this.messageId = messageId;
    }

    public String getMessageKey() {
        return messageKey;
    }

    public void setMessageKey(String messageKey) {
        this.messageKey = messageKey;
    }

    public String getContent() {
        return content;
    }

    public void setContent(String content) {
        this.content = content;
    }

    public String getMessageType() {
        return messageType;
    }

    public void setMessageType(String messageType) {
        this.messageType = messageType;
    }

    public String getBusinessType() {
        return businessType;
    }

    public void setBusinessType(String businessType) {
        this.businessType = businessType;
    }

    public String getSender() {
        return sender;
    }

    public void setSender(String sender) {
        this.sender = sender;
    }

    public String getReceiver() {
        return receiver;
    }

    public void setReceiver(String receiver) {
        this.receiver = receiver;
    }

    public LocalDateTime getCreateTime() {
        return createTime;
    }

    public void setCreateTime(LocalDateTime createTime) {
        this.createTime = createTime;
    }

    public LocalDateTime getBusinessTime() {
        return businessTime;
    }

    public void setBusinessTime(LocalDateTime businessTime) {
        this.businessTime = businessTime;
    }

    public String getVersion() {
        return version;
    }

    public void setVersion(String version) {
        this.version = version;
    }

    public String getSource() {
        return source;
    }

    public void setSource(String source) {
        this.source = source;
    }

    public String getTargetTopic() {
        return targetTopic;
    }

    public void setTargetTopic(String targetTopic) {
        this.targetTopic = targetTopic;
    }

    public String getPartitionKey() {
        return partitionKey;
    }

    public void setPartitionKey(String partitionKey) {
        this.partitionKey = partitionKey;
    }

    public Map<String, Object> getProperties() {
        return properties;
    }

    public void setProperties(Map<String, Object> properties) {
        this.properties = properties;
    }

    // ==================== 工具方法 ====================

    /**
     * 添加扩展属性
     */
    public void addProperty(String key, Object value) {
        if (this.properties == null) {
            this.properties = new HashMap<>();
        }
        this.properties.put(key, value);
    }

    /**
     * 获取扩展属性
     */
    public Object getProperty(String key) {
        return this.properties != null ? this.properties.get(key) : null;
    }

    /**
     * 生成消息ID
     */
    private String generateMessageId() {
        return "KAFKA_" + System.currentTimeMillis() + "_" + Thread.currentThread().getId();
    }

    @Override
    public String toString() {
        return "KafkaMessage{" +
                "messageId='" + messageId + '\'' +
                ", messageKey='" + messageKey + '\'' +
                ", content='" + content + '\'' +
                ", messageType='" + messageType + '\'' +
                ", businessType='" + businessType + '\'' +
                ", sender='" + sender + '\'' +
                ", receiver='" + receiver + '\'' +
                ", createTime=" + createTime +
                ", businessTime=" + businessTime +
                ", version='" + version + '\'' +
                ", source='" + source + '\'' +
                ", targetTopic='" + targetTopic + '\'' +
                ", partitionKey='" + partitionKey + '\'' +
                ", properties=" + properties +
                '}';
    }

    // ==================== 静态工厂方法 ====================

    /**
     * 创建简单消息
     */
    public static KafkaMessage createSimpleMessage(String content) {
        KafkaMessage message = new KafkaMessage(content);
        message.setMessageType("SIMPLE");
        message.setSource("LEARNING_SYSTEM");
        return message;
    }

    /**
     * 创建用户消息
     */
    public static KafkaMessage createUserMessage(String userId, String action, String content) {
        KafkaMessage message = new KafkaMessage(userId, content, "USER", "USER_ACTION");
        message.setSender(userId);
        message.setPartitionKey(userId); // 使用用户ID作为分区键，确保同一用户的消息在同一分区
        message.addProperty("action", action);
        message.addProperty("userId", userId);
        return message;
    }

    /**
     * 创建订单消息
     */
    public static KafkaMessage createOrderMessage(String orderId, String userId, String status, String content) {
        KafkaMessage message = new KafkaMessage(orderId, content, "ORDER", "ORDER_STATUS");
        message.setSender("ORDER_SYSTEM");
        message.setPartitionKey(orderId); // 使用订单ID作为分区键
        message.addProperty("orderId", orderId);
        message.addProperty("userId", userId);
        message.addProperty("status", status);
        return message;
    }

    /**
     * 创建日志消息
     */
    public static KafkaMessage createLogMessage(String level, String logger, String content) {
        KafkaMessage message = new KafkaMessage(logger, content, "LOG", "SYSTEM_LOG");
        message.setSource("LOG_SYSTEM");
        message.setPartitionKey(level); // 使用日志级别作为分区键
        message.addProperty("level", level);
        message.addProperty("logger", logger);
        return message;
    }

    /**
     * 创建事件消息
     */
    public static KafkaMessage createEventMessage(String eventType, String entityId, String content) {
        KafkaMessage message = new KafkaMessage(entityId, content, "EVENT", eventType);
        message.setSource("EVENT_SYSTEM");
        message.setPartitionKey(entityId); // 使用实体ID作为分区键
        message.addProperty("eventType", eventType);
        message.addProperty("entityId", entityId);
        return message;
    }

    /**
     * 创建通知消息
     */
    public static KafkaMessage createNotificationMessage(String userId, String notificationType, String content) {
        KafkaMessage message = new KafkaMessage(userId, content, "NOTIFICATION", notificationType);
        message.setReceiver(userId);
        message.setPartitionKey(userId); // 使用用户ID作为分区键
        message.addProperty("notificationType", notificationType);
        message.addProperty("targetUserId", userId);
        return message;
    }

    /**
     * 创建指标消息
     */
    public static KafkaMessage createMetricMessage(String metricName, Object metricValue, String source) {
        KafkaMessage message = new KafkaMessage(metricName, metricValue.toString(), "METRIC", "SYSTEM_METRIC");
        message.setSource(source);
        message.setPartitionKey(metricName); // 使用指标名称作为分区键
        message.addProperty("metricName", metricName);
        message.addProperty("metricValue", metricValue);
        message.addProperty("timestamp", System.currentTimeMillis());
        return message;
    }
}