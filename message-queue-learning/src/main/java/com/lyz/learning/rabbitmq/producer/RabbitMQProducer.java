package com.lyz.learning.rabbitmq.producer;

import com.lyz.learning.rabbitmq.config.RabbitMQConfig;
import com.lyz.learning.rabbitmq.model.MessageData;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.UUID;

/**
 * RabbitMQ消息生产者
 * 
 * 功能说明：
 * 1. 简单队列消息发送
 * 2. 工作队列消息发送
 * 3. 发布/订阅模式消息发送
 * 4. 路由模式消息发送
 * 5. 主题模式消息发送
 * 6. 死信队列消息发送
 * 
 * 学习要点：
 * - 掌握不同消息模式的发送方法
 * - 理解消息确认机制的重要性
 * - 学会处理消息发送失败的情况
 * - 了解消息属性的设置方法
 * 
 * 注意事项：
 * - 生产环境中应该添加重试机制
 * - 重要消息应该持久化存储
 * - 需要监控消息发送的成功率
 * 
 * @author lyz
 * @version 1.0.0
 */
@Component
public class RabbitMQProducer {

    private static final Logger logger = LoggerFactory.getLogger(RabbitMQProducer.class);

    @Autowired
    private RabbitTemplate rabbitTemplate;

    // ==================== 1. 简单队列模式 ====================

    /**
     * 发送简单队列消息
     * 
     * 特点：
     * - 最基本的消息发送方式
     * - 一个生产者对应一个消费者
     * - 消息直接发送到队列
     * 
     * @param message 消息内容
     */
    public void sendSimpleMessage(String message) {
        try {
            MessageData messageData = MessageData.createSimpleMessage(message);
            
            // 创建关联数据用于消息确认
            CorrelationData correlationData = new CorrelationData(UUID.randomUUID().toString());
            
            logger.info("发送简单队列消息: {}", messageData);
            
            // 直接发送到队列（不通过交换机）
            rabbitTemplate.convertAndSend(RabbitMQConfig.SIMPLE_QUEUE, messageData, correlationData);
            
            logger.info("简单队列消息发送完成");
            
        } catch (Exception e) {
            logger.error("发送简单队列消息失败: {}", e.getMessage(), e);
        }
    }

    /**
     * 发送带优先级的简单消息
     */
    public void sendSimpleMessageWithPriority(String message, int priority) {
        try {
            MessageData messageData = MessageData.createSimpleMessage(message);
            messageData.setPriority(priority);
            
            CorrelationData correlationData = new CorrelationData(UUID.randomUUID().toString());
            
            logger.info("发送优先级消息: {}, 优先级: {}", messageData, priority);
            
            // 设置消息属性
            rabbitTemplate.convertAndSend(RabbitMQConfig.SIMPLE_QUEUE, messageData, 
                messageProcessor -> {
                    MessageProperties properties = messageProcessor.getMessageProperties();
                    properties.setPriority(priority);
                    return messageProcessor;
                }, correlationData);
                
        } catch (Exception e) {
            logger.error("发送优先级消息失败: {}", e.getMessage(), e);
        }
    }

    // ==================== 2. 工作队列模式 ====================

    /**
     * 发送工作队列消息
     * 
     * 特点：
     * - 多个消费者竞争消费
     * - 消息轮询分发给消费者
     * - 适用于任务分发场景
     * 
     * @param message 消息内容
     */
    public void sendWorkMessage(String message) {
        try {
            MessageData messageData = MessageData.createSimpleMessage(message);
            messageData.setMessageType("WORK");
            
            CorrelationData correlationData = new CorrelationData(UUID.randomUUID().toString());
            
            logger.info("发送工作队列消息: {}", messageData);
            
            rabbitTemplate.convertAndSend(RabbitMQConfig.WORK_QUEUE, messageData, correlationData);
            
            logger.info("工作队列消息发送完成");
            
        } catch (Exception e) {
            logger.error("发送工作队列消息失败: {}", e.getMessage(), e);
        }
    }

    /**
     * 批量发送工作队列消息
     */
    public void sendBatchWorkMessages(String messagePrefix, int count) {
        for (int i = 1; i <= count; i++) {
            sendWorkMessage(messagePrefix + " - 任务" + i);
            
            // 添加小延迟，便于观察消费者处理过程
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    // ==================== 3. 发布/订阅模式 ====================

    /**
     * 发送广播消息（Fanout模式）
     * 
     * 特点：
     * - 消息广播给所有绑定的队列
     * - 忽略routing key
     * - 适用于通知、公告等场景
     * 
     * @param message 消息内容
     */
    public void sendFanoutMessage(String message) {
        try {
            MessageData messageData = MessageData.createSimpleMessage(message);
            messageData.setMessageType("FANOUT");
            
            CorrelationData correlationData = new CorrelationData(UUID.randomUUID().toString());
            
            logger.info("发送广播消息: {}", messageData);
            
            // 发送到fanout交换机，routing key为空字符串
            rabbitTemplate.convertAndSend(RabbitMQConfig.FANOUT_EXCHANGE, "", messageData, correlationData);
            
            logger.info("广播消息发送完成");
            
        } catch (Exception e) {
            logger.error("发送广播消息失败: {}", e.getMessage(), e);
        }
    }

    // ==================== 4. 路由模式 ====================

    /**
     * 发送路由消息（Direct模式）
     * 
     * 特点：
     * - 根据routing key精确匹配
     * - 消息只发送到匹配的队列
     * - 适用于日志分级等场景
     * 
     * @param level 日志级别（routing key）
     * @param message 消息内容
     */
    public void sendDirectMessage(String level, String message) {
        try {
            MessageData messageData = MessageData.createLogMessage(level, message);
            
            CorrelationData correlationData = new CorrelationData(UUID.randomUUID().toString());
            
            String routingKey = "log." + level.toLowerCase();
            
            logger.info("发送路由消息: {}, routing key: {}", messageData, routingKey);
            
            rabbitTemplate.convertAndSend(RabbitMQConfig.DIRECT_EXCHANGE, routingKey, messageData, correlationData);
            
            logger.info("路由消息发送完成");
            
        } catch (Exception e) {
            logger.error("发送路由消息失败: {}", e.getMessage(), e);
        }
    }

    /**
     * 发送信息级别日志
     */
    public void sendInfoLog(String message) {
        sendDirectMessage("INFO", message);
    }

    /**
     * 发送警告级别日志
     */
    public void sendWarningLog(String message) {
        sendDirectMessage("WARNING", message);
    }

    /**
     * 发送错误级别日志
     */
    public void sendErrorLog(String message) {
        sendDirectMessage("ERROR", message);
    }

    // ==================== 5. 主题模式 ====================

    /**
     * 发送主题消息（Topic模式）
     * 
     * 特点：
     * - 支持通配符匹配routing key
     * - * 匹配一个单词，# 匹配零个或多个单词
     * - 灵活的消息路由方式
     * 
     * @param routingKey 路由键
     * @param message 消息内容
     */
    public void sendTopicMessage(String routingKey, String message) {
        try {
            MessageData messageData = MessageData.createSimpleMessage(message);
            messageData.setMessageType("TOPIC");
            messageData.setExtra("routingKey=" + routingKey);
            
            CorrelationData correlationData = new CorrelationData(UUID.randomUUID().toString());
            
            logger.info("发送主题消息: {}, routing key: {}", messageData, routingKey);
            
            rabbitTemplate.convertAndSend(RabbitMQConfig.TOPIC_EXCHANGE, routingKey, messageData, correlationData);
            
            logger.info("主题消息发送完成");
            
        } catch (Exception e) {
            logger.error("发送主题消息失败: {}", e.getMessage(), e);
        }
    }

    /**
     * 发送用户相关消息
     */
    public void sendUserMessage(String action, String userId, String content) {
        String routingKey = "user." + action;
        MessageData messageData = MessageData.createUserMessage(userId, action, content);
        
        try {
            CorrelationData correlationData = new CorrelationData(UUID.randomUUID().toString());
            
            logger.info("发送用户消息: {}, routing key: {}", messageData, routingKey);
            
            rabbitTemplate.convertAndSend(RabbitMQConfig.TOPIC_EXCHANGE, routingKey, messageData, correlationData);
            
        } catch (Exception e) {
            logger.error("发送用户消息失败: {}", e.getMessage(), e);
        }
    }

    /**
     * 发送订单相关消息
     */
    public void sendOrderMessage(String action, String orderId, String status, String content) {
        String routingKey = "order." + action + "." + status;
        MessageData messageData = MessageData.createOrderMessage(orderId, status, content);
        
        try {
            CorrelationData correlationData = new CorrelationData(UUID.randomUUID().toString());
            
            logger.info("发送订单消息: {}, routing key: {}", messageData, routingKey);
            
            rabbitTemplate.convertAndSend(RabbitMQConfig.TOPIC_EXCHANGE, routingKey, messageData, correlationData);
            
        } catch (Exception e) {
            logger.error("发送订单消息失败: {}", e.getMessage(), e);
        }
    }

    // ==================== 6. 死信队列测试 ====================

    /**
     * 发送会进入死信队列的消息
     * 
     * 用于测试死信队列机制：
     * 1. TTL过期
     * 2. 队列长度超限
     * 3. 消息被拒绝
     * 
     * @param message 消息内容
     */
    public void sendBusinessMessage(String message) {
        try {
            MessageData messageData = MessageData.createSimpleMessage(message);
            messageData.setMessageType("BUSINESS");
            
            CorrelationData correlationData = new CorrelationData(UUID.randomUUID().toString());
            
            logger.info("发送业务消息（可能进入死信队列）: {}", messageData);
            
            rabbitTemplate.convertAndSend(RabbitMQConfig.BUSINESS_QUEUE, messageData, correlationData);
            
            logger.info("业务消息发送完成");
            
        } catch (Exception e) {
            logger.error("发送业务消息失败: {}", e.getMessage(), e);
        }
    }

    /**
     * 发送带TTL的消息
     */
    public void sendMessageWithTTL(String message, long ttl) {
        try {
            MessageData messageData = MessageData.createSimpleMessage(message);
            messageData.setMessageType("TTL_TEST");
            
            CorrelationData correlationData = new CorrelationData(UUID.randomUUID().toString());
            
            logger.info("发送TTL消息: {}, TTL: {}ms", messageData, ttl);
            
            rabbitTemplate.convertAndSend(RabbitMQConfig.BUSINESS_QUEUE, messageData, 
                messageProcessor -> {
                    MessageProperties properties = messageProcessor.getMessageProperties();
                    properties.setExpiration(String.valueOf(ttl));
                    return messageProcessor;
                }, correlationData);
                
        } catch (Exception e) {
            logger.error("发送TTL消息失败: {}", e.getMessage(), e);
        }
    }
}