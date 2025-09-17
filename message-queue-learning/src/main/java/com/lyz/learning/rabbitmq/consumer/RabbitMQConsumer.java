package com.lyz.learning.rabbitmq.consumer;

import com.lyz.learning.rabbitmq.config.RabbitMQConfig;
import com.lyz.learning.rabbitmq.model.MessageData;
import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * RabbitMQ消息消费者
 * 
 * 功能说明：
 * 1. 简单队列消息消费
 * 2. 工作队列消息消费（多个消费者）
 * 3. 发布/订阅模式消息消费
 * 4. 路由模式消息消费
 * 5. 主题模式消息消费
 * 6. 死信队列消息处理
 * 
 * 学习要点：
 * - 掌握@RabbitListener注解的使用
 * - 理解消息确认机制（ACK/NACK）
 * - 学会处理消费异常和重试
 * - 了解消费者的并发处理
 * 
 * 注意事项：
 * - 消费者应该具备幂等性
 * - 重要业务需要手动确认消息
 * - 异常处理要考虑重试和死信队列
 * - 避免消费者阻塞影响整体性能
 * 
 * @author lyz
 * @version 1.0.0
 */
@Component
public class RabbitMQConsumer {

    private static final Logger logger = LoggerFactory.getLogger(RabbitMQConsumer.class);

    // 用于统计消费数量的计数器
    private final AtomicInteger simpleCounter = new AtomicInteger(0);
    private final AtomicInteger workCounter1 = new AtomicInteger(0);
    private final AtomicInteger workCounter2 = new AtomicInteger(0);

    // ==================== 1. 简单队列模式消费者 ====================

    /**
     * 简单队列消费者
     * 
     * 特点：
     * - 一对一消费模式
     * - 自动确认消息
     * - 适用于简单的消息处理场景
     * 
     * @param messageData 消息数据
     * @param message 原始消息对象
     * @param channel 通道对象
     * @param deliveryTag 消息标签
     */
    @RabbitListener(queues = RabbitMQConfig.SIMPLE_QUEUE)
    public void handleSimpleMessage(@Payload MessageData messageData,
                                   Message message,
                                   Channel channel,
                                   @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) {
        try {
            int count = simpleCounter.incrementAndGet();
            
            logger.info("简单队列消费者接收到消息 [{}]: {}", count, messageData);
            
            // 模拟业务处理
            processMessage(messageData, "简单队列处理");
            
            // 手动确认消息
            channel.basicAck(deliveryTag, false);
            
            logger.info("简单队列消息处理完成 [{}]", count);
            
        } catch (Exception e) {
            logger.error("简单队列消息处理失败: {}", e.getMessage(), e);
            
            try {
                // 拒绝消息，不重新入队
                channel.basicNack(deliveryTag, false, false);
            } catch (IOException ioException) {
                logger.error("消息确认失败: {}", ioException.getMessage());
            }
        }
    }

    // ==================== 2. 工作队列模式消费者 ====================

    /**
     * 工作队列消费者1
     * 
     * 特点：
     * - 多个消费者竞争消费
     * - 消息轮询分发
     * - 模拟处理速度较快的消费者
     */
    @RabbitListener(queues = RabbitMQConfig.WORK_QUEUE)
    public void handleWorkMessage1(@Payload MessageData messageData,
                                  Message message,
                                  Channel channel,
                                  @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) {
        try {
            int count = workCounter1.incrementAndGet();
            
            logger.info("工作队列消费者1接收到消息 [{}]: {}", count, messageData);
            
            // 模拟快速处理（1秒）
            Thread.sleep(1000);
            processMessage(messageData, "工作队列消费者1处理");
            
            channel.basicAck(deliveryTag, false);
            
            logger.info("工作队列消费者1处理完成 [{}]", count);
            
        } catch (Exception e) {
            logger.error("工作队列消费者1处理失败: {}", e.getMessage(), e);
            handleConsumerException(channel, deliveryTag, e);
        }
    }

    /**
     * 工作队列消费者2
     * 
     * 模拟处理速度较慢的消费者
     */
    @RabbitListener(queues = RabbitMQConfig.WORK_QUEUE)
    public void handleWorkMessage2(@Payload MessageData messageData,
                                  Message message,
                                  Channel channel,
                                  @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) {
        try {
            int count = workCounter2.incrementAndGet();
            
            logger.info("工作队列消费者2接收到消息 [{}]: {}", count, messageData);
            
            // 模拟慢速处理（3秒）
            Thread.sleep(3000);
            processMessage(messageData, "工作队列消费者2处理");
            
            channel.basicAck(deliveryTag, false);
            
            logger.info("工作队列消费者2处理完成 [{}]", count);
            
        } catch (Exception e) {
            logger.error("工作队列消费者2处理失败: {}", e.getMessage(), e);
            handleConsumerException(channel, deliveryTag, e);
        }
    }

    // ==================== 3. 发布/订阅模式消费者 ====================

    /**
     * Fanout队列1消费者
     */
    @RabbitListener(queues = RabbitMQConfig.FANOUT_QUEUE_1)
    public void handleFanoutMessage1(@Payload MessageData messageData,
                                    Message message,
                                    Channel channel,
                                    @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) {
        try {
            logger.info("Fanout队列1消费者接收到广播消息: {}", messageData);
            
            processMessage(messageData, "Fanout队列1处理");
            
            channel.basicAck(deliveryTag, false);
            
            logger.info("Fanout队列1消息处理完成");
            
        } catch (Exception e) {
            logger.error("Fanout队列1消息处理失败: {}", e.getMessage(), e);
            handleConsumerException(channel, deliveryTag, e);
        }
    }

    /**
     * Fanout队列2消费者
     */
    @RabbitListener(queues = RabbitMQConfig.FANOUT_QUEUE_2)
    public void handleFanoutMessage2(@Payload MessageData messageData,
                                    Message message,
                                    Channel channel,
                                    @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) {
        try {
            logger.info("Fanout队列2消费者接收到广播消息: {}", messageData);
            
            processMessage(messageData, "Fanout队列2处理");
            
            channel.basicAck(deliveryTag, false);
            
            logger.info("Fanout队列2消息处理完成");
            
        } catch (Exception e) {
            logger.error("Fanout队列2消息处理失败: {}", e.getMessage(), e);
            handleConsumerException(channel, deliveryTag, e);
        }
    }

    // ==================== 4. 路由模式消费者 ====================

    /**
     * 信息级别日志消费者
     */
    @RabbitListener(queues = RabbitMQConfig.DIRECT_QUEUE_INFO)
    public void handleInfoLog(@Payload MessageData messageData,
                             Message message,
                             Channel channel,
                             @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) {
        try {
            logger.info("INFO日志消费者接收到消息: {}", messageData);
            
            processMessage(messageData, "INFO日志处理");
            
            channel.basicAck(deliveryTag, false);
            
        } catch (Exception e) {
            logger.error("INFO日志处理失败: {}", e.getMessage(), e);
            handleConsumerException(channel, deliveryTag, e);
        }
    }

    /**
     * 警告级别日志消费者
     */
    @RabbitListener(queues = RabbitMQConfig.DIRECT_QUEUE_WARNING)
    public void handleWarningLog(@Payload MessageData messageData,
                                Message message,
                                Channel channel,
                                @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) {
        try {
            logger.warn("WARNING日志消费者接收到消息: {}", messageData);
            
            processMessage(messageData, "WARNING日志处理");
            
            channel.basicAck(deliveryTag, false);
            
        } catch (Exception e) {
            logger.error("WARNING日志处理失败: {}", e.getMessage(), e);
            handleConsumerException(channel, deliveryTag, e);
        }
    }

    /**
     * 错误级别日志消费者
     */
    @RabbitListener(queues = RabbitMQConfig.DIRECT_QUEUE_ERROR)
    public void handleErrorLog(@Payload MessageData messageData,
                              Message message,
                              Channel channel,
                              @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) {
        try {
            logger.error("ERROR日志消费者接收到消息: {}", messageData);
            
            processMessage(messageData, "ERROR日志处理");
            
            channel.basicAck(deliveryTag, false);
            
        } catch (Exception e) {
            logger.error("ERROR日志处理失败: {}", e.getMessage(), e);
            handleConsumerException(channel, deliveryTag, e);
        }
    }

    // ==================== 5. 主题模式消费者 ====================

    /**
     * 用户相关消息消费者
     * 匹配 user.* 的所有消息
     */
    @RabbitListener(queues = RabbitMQConfig.TOPIC_QUEUE_USER)
    public void handleUserMessage(@Payload MessageData messageData,
                                 Message message,
                                 Channel channel,
                                 @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) {
        try {
            String routingKey = message.getMessageProperties().getReceivedRoutingKey();
            
            logger.info("用户消息消费者接收到消息: {}, routing key: {}", messageData, routingKey);
            
            processMessage(messageData, "用户消息处理");
            
            channel.basicAck(deliveryTag, false);
            
        } catch (Exception e) {
            logger.error("用户消息处理失败: {}", e.getMessage(), e);
            handleConsumerException(channel, deliveryTag, e);
        }
    }

    /**
     * 订单相关消息消费者
     * 匹配 order.# 的所有消息
     */
    @RabbitListener(queues = RabbitMQConfig.TOPIC_QUEUE_ORDER)
    public void handleOrderMessage(@Payload MessageData messageData,
                                  Message message,
                                  Channel channel,
                                  @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) {
        try {
            String routingKey = message.getMessageProperties().getReceivedRoutingKey();
            
            logger.info("订单消息消费者接收到消息: {}, routing key: {}", messageData, routingKey);
            
            processMessage(messageData, "订单消息处理");
            
            channel.basicAck(deliveryTag, false);
            
        } catch (Exception e) {
            logger.error("订单消息处理失败: {}", e.getMessage(), e);
            handleConsumerException(channel, deliveryTag, e);
        }
    }

    // ==================== 6. 死信队列消费者 ====================

    /**
     * 死信队列消费者
     * 
     * 处理无法正常消费的消息：
     * 1. TTL过期的消息
     * 2. 被拒绝的消息
     * 3. 队列满了的消息
     */
    @RabbitListener(queues = RabbitMQConfig.DEAD_LETTER_QUEUE)
    public void handleDeadLetterMessage(@Payload MessageData messageData,
                                       Message message,
                                       Channel channel,
                                       @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) {
        try {
            logger.warn("死信队列消费者接收到消息: {}", messageData);
            
            // 分析死信原因
            String reason = analyzeDeadLetterReason(message);
            logger.warn("死信原因: {}", reason);
            
            // 处理死信消息（记录日志、发送告警、人工处理等）
            processDeadLetterMessage(messageData, reason);
            
            channel.basicAck(deliveryTag, false);
            
            logger.warn("死信消息处理完成");
            
        } catch (Exception e) {
            logger.error("死信消息处理失败: {}", e.getMessage(), e);
            
            try {
                // 死信队列的消息处理失败，直接拒绝，避免无限循环
                channel.basicNack(deliveryTag, false, false);
            } catch (IOException ioException) {
                logger.error("死信消息确认失败: {}", ioException.getMessage());
            }
        }
    }

    /**
     * 业务队列消费者（用于测试死信队列）
     * 
     * 故意制造一些消费失败的情况来测试死信队列
     */
    @RabbitListener(queues = RabbitMQConfig.BUSINESS_QUEUE)
    public void handleBusinessMessage(@Payload MessageData messageData,
                                     Message message,
                                     Channel channel,
                                     @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) {
        try {
            logger.info("业务队列消费者接收到消息: {}", messageData);
            
            // 模拟业务处理失败的情况（用于测试死信队列）
            if (messageData.getContent().contains("error")) {
                throw new RuntimeException("模拟业务处理失败");
            }
            
            processMessage(messageData, "业务队列处理");
            
            channel.basicAck(deliveryTag, false);
            
            logger.info("业务消息处理完成");
            
        } catch (Exception e) {
            logger.error("业务消息处理失败: {}", e.getMessage(), e);
            
            try {
                // 拒绝消息，不重新入队，让消息进入死信队列
                channel.basicNack(deliveryTag, false, false);
            } catch (IOException ioException) {
                logger.error("业务消息确认失败: {}", ioException.getMessage());
            }
        }
    }

    // ==================== 工具方法 ====================

    /**
     * 通用消息处理方法
     */
    private void processMessage(MessageData messageData, String processor) {
        logger.info("{}开始处理消息: {}", processor, messageData.getMessageId());
        
        // 模拟业务处理时间
        try {
            Thread.sleep(500);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        
        logger.info("{}处理消息完成: {}", processor, messageData.getMessageId());
    }

    /**
     * 处理消费者异常
     */
    private void handleConsumerException(Channel channel, long deliveryTag, Exception e) {
        try {
            // 根据异常类型决定是否重新入队
            boolean requeue = shouldRequeue(e);
            
            if (requeue) {
                logger.info("消息将重新入队处理");
                channel.basicNack(deliveryTag, false, true);
            } else {
                logger.info("消息将被拒绝，不重新入队");
                channel.basicNack(deliveryTag, false, false);
            }
            
        } catch (IOException ioException) {
            logger.error("消息确认失败: {}", ioException.getMessage());
        }
    }

    /**
     * 判断是否应该重新入队
     */
    private boolean shouldRequeue(Exception e) {
        // 这里可以根据异常类型判断是否需要重试
        // 例如：网络异常可以重试，业务逻辑异常不重试
        return e instanceof InterruptedException;
    }

    /**
     * 分析死信原因
     */
    private String analyzeDeadLetterReason(Message message) {
        // 检查消息头中的死信信息
        Object reason = message.getMessageProperties().getHeaders().get("x-first-death-reason");
        Object queue = message.getMessageProperties().getHeaders().get("x-first-death-queue");
        
        if (reason != null && queue != null) {
            return String.format("原因: %s, 原队列: %s", reason, queue);
        }
        
        return "未知原因";
    }

    /**
     * 处理死信消息
     */
    private void processDeadLetterMessage(MessageData messageData, String reason) {
        logger.warn("处理死信消息: {}, 原因: {}", messageData.getMessageId(), reason);
        
        // 这里可以实现具体的死信处理逻辑：
        // 1. 记录到数据库
        // 2. 发送告警通知
        // 3. 转发给人工处理队列
        // 4. 重新发送到原队列（需要谨慎）
        
        // 示例：记录死信日志
        logger.warn("死信消息详情: messageId={}, content={}, reason={}", 
                   messageData.getMessageId(), messageData.getContent(), reason);
    }
}