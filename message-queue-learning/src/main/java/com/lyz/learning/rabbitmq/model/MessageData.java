package com.lyz.learning.rabbitmq.model;

import com.fasterxml.jackson.annotation.JsonFormat;

import java.io.Serializable;
import java.time.LocalDateTime;

/**
 * 消息数据模型
 * 
 * 用于在RabbitMQ中传输的消息对象
 * 实现Serializable接口以支持序列化
 * 
 * 学习要点：
 * - 消息对象的设计原则
 * - JSON序列化和反序列化
 * - 消息的元数据管理
 * 
 * @author lyz
 * @version 1.0.0
 */
public class MessageData implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * 消息ID
     */
    private String messageId;

    /**
     * 消息内容
     */
    private String content;

    /**
     * 消息类型
     */
    private String messageType;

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
     * 消息优先级（0-255）
     */
    private Integer priority;

    /**
     * 是否需要确认
     */
    private Boolean needAck;

    /**
     * 扩展属性
     */
    private String extra;

    // ==================== 构造方法 ====================

    public MessageData() {
        this.createTime = LocalDateTime.now();
        this.needAck = true;
        this.priority = 0;
    }

    public MessageData(String content) {
        this();
        this.content = content;
    }

    public MessageData(String messageId, String content, String messageType) {
        this();
        this.messageId = messageId;
        this.content = content;
        this.messageType = messageType;
    }

    public MessageData(String messageId, String content, String messageType, String sender) {
        this(messageId, content, messageType);
        this.sender = sender;
    }

    // ==================== Getter和Setter方法 ====================

    public String getMessageId() {
        return messageId;
    }

    public void setMessageId(String messageId) {
        this.messageId = messageId;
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

    public Integer getPriority() {
        return priority;
    }

    public void setPriority(Integer priority) {
        this.priority = priority;
    }

    public Boolean getNeedAck() {
        return needAck;
    }

    public void setNeedAck(Boolean needAck) {
        this.needAck = needAck;
    }

    public String getExtra() {
        return extra;
    }

    public void setExtra(String extra) {
        this.extra = extra;
    }

    // ==================== 工具方法 ====================

    @Override
    public String toString() {
        return "MessageData{" +
                "messageId='" + messageId + '\'' +
                ", content='" + content + '\'' +
                ", messageType='" + messageType + '\'' +
                ", sender='" + sender + '\'' +
                ", receiver='" + receiver + '\'' +
                ", createTime=" + createTime +
                ", priority=" + priority +
                ", needAck=" + needAck +
                ", extra='" + extra + '\'' +
                '}';
    }

    /**
     * 创建简单消息的静态工厂方法
     */
    public static MessageData createSimpleMessage(String content) {
        return new MessageData(
                "MSG_" + System.currentTimeMillis(),
                content,
                "SIMPLE"
        );
    }

    /**
     * 创建日志消息的静态工厂方法
     */
    public static MessageData createLogMessage(String level, String content) {
        MessageData message = new MessageData(
                "LOG_" + System.currentTimeMillis(),
                content,
                "LOG"
        );
        message.setExtra("level=" + level);
        return message;
    }

    /**
     * 创建用户消息的静态工厂方法
     */
    public static MessageData createUserMessage(String userId, String action, String content) {
        MessageData message = new MessageData(
                "USER_" + System.currentTimeMillis(),
                content,
                "USER_ACTION"
        );
        message.setSender(userId);
        message.setExtra("action=" + action);
        return message;
    }

    /**
     * 创建订单消息的静态工厂方法
     */
    public static MessageData createOrderMessage(String orderId, String status, String content) {
        MessageData message = new MessageData(
                "ORDER_" + System.currentTimeMillis(),
                content,
                "ORDER_STATUS"
        );
        message.setExtra("orderId=" + orderId + ",status=" + status);
        return message;
    }
}