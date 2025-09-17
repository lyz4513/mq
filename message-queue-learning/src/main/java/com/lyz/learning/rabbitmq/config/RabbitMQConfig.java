package com.lyz.learning.rabbitmq.config;

import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * RabbitMQ配置类
 * 
 * 配置说明：
 * 1. 简单队列模式：一个生产者对应一个消费者
 * 2. 工作队列模式：一个生产者对应多个消费者，消息轮询分发
 * 3. 发布/订阅模式：使用fanout交换机，消息广播给所有绑定的队列
 * 4. 路由模式：使用direct交换机，根据routing key精确匹配
 * 5. 主题模式：使用topic交换机，支持通配符匹配
 * 6. 死信队列：处理消费失败的消息
 * 
 * 学习要点：
 * - 理解不同交换机类型的特点和使用场景
 * - 掌握队列、交换机、绑定的关系
 * - 了解消息确认机制和死信队列的作用
 * 
 * @author lyz
 * @version 1.0.0
 */
@Configuration
public class RabbitMQConfig {

    // ==================== 队列名称常量 ====================
    public static final String SIMPLE_QUEUE = "simple.queue";
    public static final String WORK_QUEUE = "work.queue";
    public static final String FANOUT_QUEUE_1 = "fanout.queue1";
    public static final String FANOUT_QUEUE_2 = "fanout.queue2";
    public static final String DIRECT_QUEUE_INFO = "direct.queue.info";
    public static final String DIRECT_QUEUE_WARNING = "direct.queue.warning";
    public static final String DIRECT_QUEUE_ERROR = "direct.queue.error";
    public static final String TOPIC_QUEUE_USER = "topic.queue.user";
    public static final String TOPIC_QUEUE_ORDER = "topic.queue.order";
    public static final String DEAD_LETTER_QUEUE = "dead.letter.queue";
    public static final String BUSINESS_QUEUE = "business.queue";

    // ==================== 交换机名称常量 ====================
    public static final String FANOUT_EXCHANGE = "fanout.exchange";
    public static final String DIRECT_EXCHANGE = "direct.exchange";
    public static final String TOPIC_EXCHANGE = "topic.exchange";
    public static final String DEAD_LETTER_EXCHANGE = "dead.letter.exchange";

    // ==================== 路由键常量 ====================
    public static final String ROUTING_KEY_INFO = "log.info";
    public static final String ROUTING_KEY_WARNING = "log.warning";
    public static final String ROUTING_KEY_ERROR = "log.error";

    /**
     * 配置RabbitTemplate，设置消息转换器和确认机制
     */
    @Bean
    public RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        
        // 设置JSON消息转换器
        template.setMessageConverter(new Jackson2JsonMessageConverter());
        
        // 设置发布确认回调
        template.setConfirmCallback((correlationData, ack, cause) -> {
            if (ack) {
                System.out.println("消息发送成功：" + correlationData);
            } else {
                System.err.println("消息发送失败：" + cause);
            }
        });
        
        // 设置返回回调（当消息无法路由到队列时触发）
        template.setReturnsCallback(returned -> {
            System.err.println("消息路由失败：" + returned.getMessage());
            System.err.println("回复码：" + returned.getReplyCode());
            System.err.println("回复文本：" + returned.getReplyText());
        });
        
        return template;
    }

    /**
     * 配置消息监听器容器工厂
     */
    @Bean
    public SimpleRabbitListenerContainerFactory rabbitListenerContainerFactory(ConnectionFactory connectionFactory) {
        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        factory.setConnectionFactory(connectionFactory);
        factory.setMessageConverter(new Jackson2JsonMessageConverter());
        
        // 设置并发消费者数量
        factory.setConcurrentConsumers(1);
        factory.setMaxConcurrentConsumers(5);
        
        // 设置预取数量（每个消费者一次性获取的消息数量）
        factory.setPrefetchCount(1);
        
        return factory;
    }

    // ==================== 1. 简单队列模式 ====================
    
    /**
     * 简单队列：最基本的消息队列模式
     * 特点：一个生产者，一个队列，一个消费者
     */
    @Bean
    public Queue simpleQueue() {
        return QueueBuilder.durable(SIMPLE_QUEUE)
                .withArgument("x-message-ttl", 60000) // 消息TTL：60秒
                .build();
    }

    // ==================== 2. 工作队列模式 ====================
    
    /**
     * 工作队列：多个消费者竞争消费同一个队列的消息
     * 特点：一个生产者，一个队列，多个消费者（轮询分发）
     */
    @Bean
    public Queue workQueue() {
        return QueueBuilder.durable(WORK_QUEUE)
                .withArgument("x-message-ttl", 120000) // 消息TTL：2分钟
                .build();
    }

    // ==================== 3. 发布/订阅模式（Fanout Exchange） ====================
    
    /**
     * Fanout交换机：广播模式，忽略routing key
     * 特点：消息会被发送到所有绑定的队列
     */
    @Bean
    public FanoutExchange fanoutExchange() {
        return new FanoutExchange(FANOUT_EXCHANGE, true, false);
    }

    @Bean
    public Queue fanoutQueue1() {
        return QueueBuilder.durable(FANOUT_QUEUE_1).build();
    }

    @Bean
    public Queue fanoutQueue2() {
        return QueueBuilder.durable(FANOUT_QUEUE_2).build();
    }

    @Bean
    public Binding fanoutBinding1() {
        return BindingBuilder.bind(fanoutQueue1()).to(fanoutExchange());
    }

    @Bean
    public Binding fanoutBinding2() {
        return BindingBuilder.bind(fanoutQueue2()).to(fanoutExchange());
    }

    // ==================== 4. 路由模式（Direct Exchange） ====================
    
    /**
     * Direct交换机：精确匹配routing key
     * 特点：消息只会发送到routing key完全匹配的队列
     */
    @Bean
    public DirectExchange directExchange() {
        return new DirectExchange(DIRECT_EXCHANGE, true, false);
    }

    @Bean
    public Queue directQueueInfo() {
        return QueueBuilder.durable(DIRECT_QUEUE_INFO).build();
    }

    @Bean
    public Queue directQueueWarning() {
        return QueueBuilder.durable(DIRECT_QUEUE_WARNING).build();
    }

    @Bean
    public Queue directQueueError() {
        return QueueBuilder.durable(DIRECT_QUEUE_ERROR).build();
    }

    @Bean
    public Binding directBindingInfo() {
        return BindingBuilder.bind(directQueueInfo()).to(directExchange()).with(ROUTING_KEY_INFO);
    }

    @Bean
    public Binding directBindingWarning() {
        return BindingBuilder.bind(directQueueWarning()).to(directExchange()).with(ROUTING_KEY_WARNING);
    }

    @Bean
    public Binding directBindingError() {
        return BindingBuilder.bind(directQueueError()).to(directExchange()).with(ROUTING_KEY_ERROR);
    }

    // ==================== 5. 主题模式（Topic Exchange） ====================
    
    /**
     * Topic交换机：支持通配符的routing key匹配
     * 通配符规则：
     * * : 匹配一个单词
     * # : 匹配零个或多个单词
     */
    @Bean
    public TopicExchange topicExchange() {
        return new TopicExchange(TOPIC_EXCHANGE, true, false);
    }

    @Bean
    public Queue topicQueueUser() {
        return QueueBuilder.durable(TOPIC_QUEUE_USER).build();
    }

    @Bean
    public Queue topicQueueOrder() {
        return QueueBuilder.durable(TOPIC_QUEUE_ORDER).build();
    }

    @Bean
    public Binding topicBindingUser() {
        // 匹配 user.* 的所有消息
        return BindingBuilder.bind(topicQueueUser()).to(topicExchange()).with("user.*");
    }

    @Bean
    public Binding topicBindingOrder() {
        // 匹配 order.# 的所有消息
        return BindingBuilder.bind(topicQueueOrder()).to(topicExchange()).with("order.#");
    }

    // ==================== 6. 死信队列 ====================
    
    /**
     * 死信交换机：处理无法正常消费的消息
     * 死信产生的情况：
     * 1. 消息被拒绝且不重新入队
     * 2. 消息TTL过期
     * 3. 队列达到最大长度
     */
    @Bean
    public DirectExchange deadLetterExchange() {
        return new DirectExchange(DEAD_LETTER_EXCHANGE, true, false);
    }

    @Bean
    public Queue deadLetterQueue() {
        return QueueBuilder.durable(DEAD_LETTER_QUEUE).build();
    }

    @Bean
    public Binding deadLetterBinding() {
        return BindingBuilder.bind(deadLetterQueue()).to(deadLetterExchange()).with("dead");
    }

    /**
     * 业务队列：配置死信队列
     * 当消息在此队列中无法正常处理时，会被发送到死信队列
     */
    @Bean
    public Queue businessQueue() {
        return QueueBuilder.durable(BUSINESS_QUEUE)
                .withArgument("x-dead-letter-exchange", DEAD_LETTER_EXCHANGE)
                .withArgument("x-dead-letter-routing-key", "dead")
                .withArgument("x-message-ttl", 30000) // 30秒TTL
                .withArgument("x-max-length", 10) // 最大队列长度
                .build();
    }
}