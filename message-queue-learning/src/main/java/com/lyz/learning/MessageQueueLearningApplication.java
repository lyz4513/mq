package com.lyz.learning;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;

/**
 * 消息队列学习项目主应用程序
 * 
 * 本项目用于学习和演示RabbitMQ和Kafka消息队列技术
 * 包含以下主要功能：
 * 1. RabbitMQ各种消息模式的实现
 * 2. Kafka生产者和消费者的使用
 * 3. 消息确认机制和错误处理
 * 4. 分区和消费者组管理
 * 
 * @author lyz
 * @version 1.0.0
 * @since 2024-01-01
 */
@SpringBootApplication
@EnableKafka
public class MessageQueueLearningApplication {

    public static void main(String[] args) {
        SpringApplication.run(MessageQueueLearningApplication.class, args);
        System.out.println("=================================");
        System.out.println("消息队列学习项目启动成功！");
        System.out.println("RabbitMQ和Kafka示例已准备就绪");
        System.out.println("=================================");
    }
}