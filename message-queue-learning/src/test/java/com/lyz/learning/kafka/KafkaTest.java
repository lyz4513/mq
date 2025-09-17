package com.lyz.learning.kafka;

import com.lyz.learning.MessageQueueLearningApplication;
import com.lyz.learning.kafka.consumer.KafkaConsumer;
import com.lyz.learning.kafka.model.KafkaMessage;
import com.lyz.learning.kafka.producer.KafkaProducer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Kafka测试类
 * 
 * 测试Kafka的各种消息发送和消费模式：
 * 1. 简单消息发送测试
 * 2. 同步/异步发送测试
 * 3. 分区消息测试
 * 4. 批量消息测试
 * 5. 对象消息测试
 * 6. 业务场景测试
 * 7. 性能测试
 * 8. 消费者组测试
 * 9. 偏移量管理测试
 * 
 * 学习要点：
 * - 理解Kafka的分区机制和消息顺序
 * - 掌握生产者的各种发送模式
 * - 学习消费者组的负载均衡
 * - 了解偏移量管理的重要性
 * - 掌握Kafka的性能优化技巧
 * 
 * 注意事项：
 * - 运行测试前确保Kafka服务已启动
 * - 确保相关主题已创建或配置了自动创建
 * - 测试方法之间有延迟，便于观察消息处理过程
 * - 可以通过Kafka工具查看主题和消费者状态
 * 
 * @author lyz
 * @version 1.0.0
 */
@SpringBootTest(classes = MessageQueueLearningApplication.class)
@ActiveProfiles("test")
public class KafkaTest {

    @Autowired
    private KafkaProducer kafkaProducer;

    @Autowired
    private KafkaConsumer kafkaConsumer;

    /**
     * 测试简单消息发送
     * 
     * 特点：基础的消息发送功能
     * 场景：简单的消息传递
     */
    @Test
    public void testSimpleMessage() throws InterruptedException {
        System.out.println("\n========== 测试简单消息发送 ==========");
        
        // 发送简单消息
        for (int i = 1; i <= 5; i++) {
            String message = "简单消息 " + i + " - 时间戳: " + System.currentTimeMillis();
            kafkaProducer.sendSimpleMessage("learning-topic", message);
            System.out.println("发送消息: " + message);
            
            TimeUnit.MILLISECONDS.sleep(500);
        }
        
        // 等待消息处理
        System.out.println("等待消息处理...");
        TimeUnit.SECONDS.sleep(5);
        
        System.out.println("简单消息测试完成\n");
    }

    /**
     * 测试带键的消息发送
     * 
     * 特点：使用消息键进行分区
     * 场景：需要保证消息顺序的场景
     */
    @Test
    public void testMessageWithKey() throws InterruptedException {
        System.out.println("\n========== 测试带键消息发送 ==========");
        
        // 发送带不同键的消息
        String[] keys = {"user1", "user2", "user1", "user3", "user2", "user1"};
        
        for (int i = 0; i < keys.length; i++) {
            String message = "用户 " + keys[i] + " 的消息 " + (i + 1);
            kafkaProducer.sendMessageWithKey("learning-topic", keys[i], message);
            System.out.println("发送消息 [键: " + keys[i] + "]: " + message);
            
            TimeUnit.MILLISECONDS.sleep(300);
        }
        
        // 等待消息处理
        System.out.println("等待消息处理...");
        TimeUnit.SECONDS.sleep(5);
        
        System.out.println("带键消息测试完成\n");
    }

    /**
     * 测试指定分区发送
     * 
     * 特点：直接指定消息发送到的分区
     * 场景：需要精确控制消息分布的场景
     */
    @Test
    public void testPartitionMessage() throws InterruptedException {
        System.out.println("\n========== 测试指定分区发送 ==========");
        
        // 发送到不同分区
        for (int partition = 0; partition < 3; partition++) {
            for (int i = 1; i <= 3; i++) {
                String key = "partition-" + partition;
                String message = "分区 " + partition + " 的消息 " + i;
                kafkaProducer.sendToPartition("partition-topic", partition, key, message);
                System.out.println("发送到分区 " + partition + ": " + message);
                
                TimeUnit.MILLISECONDS.sleep(200);
            }
        }
        
        // 等待消息处理
        System.out.println("等待消息处理...");
        TimeUnit.SECONDS.sleep(5);
        
        System.out.println("指定分区发送测试完成\n");
    }

    /**
     * 测试同步发送
     * 
     * 特点：阻塞等待发送结果
     * 场景：对消息可靠性要求高的场景
     */
    @Test
    public void testSyncMessage() throws InterruptedException {
        System.out.println("\n========== 测试同步发送 ==========");
        
        for (int i = 1; i <= 3; i++) {
            String key = "sync-" + i;
            String message = "同步消息 " + i;
            
            try {
                var result = kafkaProducer.sendSyncMessage("test-topic", key, message);
                System.out.println("同步发送成功: " + message);
                System.out.println("  - 分区: " + result.getRecordMetadata().partition());
                System.out.println("  - 偏移量: " + result.getRecordMetadata().offset());
            } catch (Exception e) {
                System.err.println("同步发送失败: " + e.getMessage());
            }
            
            TimeUnit.SECONDS.sleep(1);
        }
        
        // 等待消息处理
        System.out.println("等待消息处理...");
        TimeUnit.SECONDS.sleep(3);
        
        System.out.println("同步发送测试完成\n");
    }

    /**
     * 测试异步发送
     * 
     * 特点：非阻塞发送，通过回调处理结果
     * 场景：高吞吐量的消息发送
     */
    @Test
    public void testAsyncMessage() throws InterruptedException {
        System.out.println("\n========== 测试异步发送 ==========");
        
        for (int i = 1; i <= 5; i++) {
            String key = "async-" + i;
            String message = "异步消息 " + i;
            kafkaProducer.sendAsyncMessage("test-topic", key, message);
            System.out.println("发送异步消息: " + message);
            
            TimeUnit.MILLISECONDS.sleep(100);
        }
        
        // 等待异步发送完成和消息处理
        System.out.println("等待异步发送完成和消息处理...");
        TimeUnit.SECONDS.sleep(5);
        
        System.out.println("异步发送测试完成\n");
    }

    /**
     * 测试对象消息发送
     * 
     * 特点：发送Java对象，自动序列化为JSON
     * 场景：复杂数据结构的传输
     */
    @Test
    public void testObjectMessage() throws InterruptedException {
        System.out.println("\n========== 测试对象消息发送 ==========");
        
        // 创建不同类型的消息对象
        KafkaMessage[] messages = {
            KafkaMessage.createSimpleMessage("这是一个简单的对象消息"),
            KafkaMessage.createUserMessage("user123", "LOGIN", "用户登录成功"),
            KafkaMessage.createOrderMessage("order456", "user123", "CREATED", "订单创建成功"),
            KafkaMessage.createLogMessage("INFO", "TestLogger", "这是一条测试日志"),
            KafkaMessage.createNotificationMessage("user123", "EMAIL", "您有新的订单通知")
        };
        
        for (KafkaMessage message : messages) {
            kafkaProducer.sendObjectMessage("learning-topic", message);
            System.out.println("发送对象消息: " + message.getMessageType() + " - " + message.getContent());
            
            TimeUnit.MILLISECONDS.sleep(500);
        }
        
        // 等待消息处理
        System.out.println("等待消息处理...");
        TimeUnit.SECONDS.sleep(5);
        
        System.out.println("对象消息测试完成\n");
    }

    /**
     * 测试异步对象消息发送
     * 
     * 特点：异步发送对象消息，带回调处理
     * 场景：高性能的对象消息传输
     */
    @Test
    public void testAsyncObjectMessage() throws InterruptedException {
        System.out.println("\n========== 测试异步对象消息发送 ==========");
        
        for (int i = 1; i <= 5; i++) {
            KafkaMessage message = KafkaMessage.createUserMessage(
                "user" + i, 
                "REGISTER", 
                "用户 " + i + " 注册成功"
            );
            message.addProperty("registrationTime", System.currentTimeMillis());
            message.addProperty("source", "TEST");
            
            kafkaProducer.sendObjectMessageAsync("user-events", message);
            System.out.println("异步发送对象消息: " + message.getContent());
            
            TimeUnit.MILLISECONDS.sleep(200);
        }
        
        // 等待异步发送完成和消息处理
        System.out.println("等待异步发送完成和消息处理...");
        TimeUnit.SECONDS.sleep(5);
        
        System.out.println("异步对象消息测试完成\n");
    }

    /**
     * 测试批量消息发送
     * 
     * 特点：一次性发送多条消息
     * 场景：批量数据处理，提高吞吐量
     */
    @Test
    public void testBatchMessage() throws InterruptedException {
        System.out.println("\n========== 测试批量消息发送 ==========");
        
        // 创建批量消息
        List<KafkaMessage> messages = new ArrayList<>();
        for (int i = 1; i <= 10; i++) {
            KafkaMessage message = KafkaMessage.createSimpleMessage("批量消息 " + i);
            message.setMessageKey("batch-" + (i % 3)); // 分配到不同分区
            message.addProperty("batchId", "BATCH_001");
            message.addProperty("sequenceNumber", i);
            messages.add(message);
        }
        
        System.out.println("开始批量发送 " + messages.size() + " 条消息...");
        kafkaProducer.sendBatchMessages("batch-topic", messages);
        
        // 等待批量发送完成和消息处理
        System.out.println("等待批量发送完成和消息处理...");
        TimeUnit.SECONDS.sleep(8);
        
        System.out.println("批量消息测试完成\n");
    }

    /**
     * 测试业务场景消息
     * 
     * 模拟真实业务场景的消息发送
     */
    @Test
    public void testBusinessScenarios() throws InterruptedException {
        System.out.println("\n========== 测试业务场景消息 ==========");
        
        // 用户注册场景
        System.out.println("--- 用户注册场景 ---");
        kafkaProducer.sendUserRegistrationMessage("user001", "张三", "zhangsan@example.com");
        TimeUnit.SECONDS.sleep(1);
        
        // 订单状态变更场景
        System.out.println("--- 订单状态变更场景 ---");
        kafkaProducer.sendOrderStatusChangeMessage("order001", "user001", "CREATED", "PAID");
        TimeUnit.SECONDS.sleep(1);
        
        kafkaProducer.sendOrderStatusChangeMessage("order001", "user001", "PAID", "SHIPPED");
        TimeUnit.SECONDS.sleep(1);
        
        kafkaProducer.sendOrderStatusChangeMessage("order001", "user001", "SHIPPED", "DELIVERED");
        TimeUnit.SECONDS.sleep(1);
        
        // 系统日志场景
        System.out.println("--- 系统日志场景 ---");
        kafkaProducer.sendLogMessage("INFO", "UserService", "用户服务启动成功");
        kafkaProducer.sendLogMessage("WARN", "OrderService", "订单处理队列积压");
        kafkaProducer.sendLogMessage("ERROR", "PaymentService", "支付服务连接超时");
        TimeUnit.SECONDS.sleep(1);
        
        // 系统指标场景
        System.out.println("--- 系统指标场景 ---");
        kafkaProducer.sendMetricMessage("cpu.usage", 85.5, "server-01");
        kafkaProducer.sendMetricMessage("memory.usage", 78.2, "server-01");
        kafkaProducer.sendMetricMessage("disk.usage", 65.8, "server-01");
        TimeUnit.SECONDS.sleep(1);
        
        // 用户通知场景
        System.out.println("--- 用户通知场景 ---");
        kafkaProducer.sendNotificationMessage("user001", "ORDER_UPDATE", 
                "订单状态更新", "您的订单 order001 已发货");
        kafkaProducer.sendNotificationMessage("user001", "PROMOTION", 
                "优惠活动", "新用户专享9折优惠券");
        
        // 等待业务消息处理
        System.out.println("等待业务消息处理...");
        TimeUnit.SECONDS.sleep(10);
        
        System.out.println("业务场景测试完成\n");
    }

    /**
     * 测试消费者统计
     * 
     * 查看消费者的处理统计信息
     */
    @Test
    public void testConsumerStats() throws InterruptedException {
        System.out.println("\n========== 测试消费者统计 ==========");
        
        // 发送一些测试消息
        for (int i = 1; i <= 10; i++) {
            kafkaProducer.sendSimpleMessage("learning-topic", "统计测试消息 " + i);
        }
        
        // 等待消息处理
        TimeUnit.SECONDS.sleep(5);
        
        // 输出消费统计
        System.out.println("消费者统计信息:");
        System.out.println(kafkaConsumer.getConsumerStats());
        
        System.out.println("消费者统计测试完成\n");
    }

    /**
     * 测试多主题消息发送
     * 
     * 向不同主题发送消息，测试消费者的处理
     */
    @Test
    public void testMultiTopicMessage() throws InterruptedException {
        System.out.println("\n========== 测试多主题消息发送 ==========");
        
        // 向不同主题发送消息
        String[] topics = {"learning-topic", "test-topic", "user-events", "order-events", "system-logs"};
        
        for (String topic : topics) {
            for (int i = 1; i <= 3; i++) {
                String message = "主题 " + topic + " 的消息 " + i;
                kafkaProducer.sendSimpleMessage(topic, message);
                System.out.println("发送到 " + topic + ": " + message);
                
                TimeUnit.MILLISECONDS.sleep(200);
            }
        }
        
        // 等待消息处理
        System.out.println("等待消息处理...");
        TimeUnit.SECONDS.sleep(8);
        
        System.out.println("多主题消息测试完成\n");
    }

    /**
     * 性能测试
     * 
     * 测试Kafka的消息发送性能
     */
    @Test
    public void testPerformance() throws InterruptedException {
        System.out.println("\n========== 性能测试 ==========");
        
        int messageCount = 1000;
        String topic = "performance-test";
        
        // 测试简单消息发送性能
        System.out.println("测试简单消息发送性能...");
        long startTime = System.currentTimeMillis();
        
        for (int i = 1; i <= messageCount; i++) {
            kafkaProducer.sendSimpleMessage(topic, "性能测试消息 " + i);
            
            if (i % 100 == 0) {
                System.out.println("已发送 " + i + " 条消息");
            }
        }
        
        long endTime = System.currentTimeMillis();
        long duration = endTime - startTime;
        
        System.out.println("简单消息发送性能测试结果:");
        System.out.println("  总消息数: " + messageCount);
        System.out.println("  总耗时: " + duration + " 毫秒");
        System.out.println("  平均每条消息耗时: " + (duration / (double) messageCount) + " 毫秒");
        System.out.println("  每秒发送消息数: " + (messageCount * 1000.0 / duration) + " 条/秒");
        
        // 测试对象消息发送性能
        System.out.println("\n测试对象消息发送性能...");
        List<KafkaMessage> objectMessages = new ArrayList<>();
        for (int i = 1; i <= 100; i++) {
            KafkaMessage message = KafkaMessage.createSimpleMessage("对象性能测试消息 " + i);
            message.addProperty("testId", i);
            message.addProperty("timestamp", System.currentTimeMillis());
            objectMessages.add(message);
        }
        
        startTime = System.currentTimeMillis();
        kafkaProducer.sendBatchMessages(topic, objectMessages);
        endTime = System.currentTimeMillis();
        duration = endTime - startTime;
        
        System.out.println("对象消息批量发送性能测试结果:");
        System.out.println("  总消息数: " + objectMessages.size());
        System.out.println("  总耗时: " + duration + " 毫秒");
        System.out.println("  平均每条消息耗时: " + (duration / (double) objectMessages.size()) + " 毫秒");
        
        // 等待消息处理完成
        System.out.println("\n等待消息处理完成...");
        TimeUnit.SECONDS.sleep(10);
        
        System.out.println("性能测试完成\n");
    }

    /**
     * 综合测试
     * 
     * 同时测试多种Kafka功能
     */
    @Test
    public void testComprehensive() throws InterruptedException {
        System.out.println("\n========== 综合测试 ==========");
        
        System.out.println("开始综合测试，将同时发送各种类型的消息...");
        
        // 重置消费者统计
        kafkaConsumer.resetStats();
        
        // 1. 简单消息
        kafkaProducer.sendSimpleMessage("learning-topic", "综合测试 - 简单消息");
        
        // 2. 带键消息
        kafkaProducer.sendMessageWithKey("learning-topic", "comprehensive", "综合测试 - 带键消息");
        
        // 3. 指定分区消息
        kafkaProducer.sendToPartition("partition-topic", 1, "comp-test", "综合测试 - 指定分区消息");
        
        // 4. 同步消息
        try {
            kafkaProducer.sendSyncMessage("test-topic", "sync-comp", "综合测试 - 同步消息");
        } catch (Exception e) {
            System.err.println("同步发送失败: " + e.getMessage());
        }
        
        // 5. 异步消息
        kafkaProducer.sendAsyncMessage("test-topic", "async-comp", "综合测试 - 异步消息");
        
        // 6. 对象消息
        KafkaMessage objMessage = KafkaMessage.createUserMessage("comp-user", "TEST", "综合测试 - 对象消息");
        kafkaProducer.sendObjectMessage("user-events", objMessage);
        
        // 7. 批量消息
        List<KafkaMessage> batchMessages = new ArrayList<>();
        for (int i = 1; i <= 5; i++) {
            KafkaMessage msg = KafkaMessage.createSimpleMessage("综合测试 - 批量消息 " + i);
            batchMessages.add(msg);
        }
        kafkaProducer.sendBatchMessages("batch-topic", batchMessages);
        
        // 8. 业务场景消息
        kafkaProducer.sendUserRegistrationMessage("comp-user", "综合测试用户", "test@example.com");
        kafkaProducer.sendOrderStatusChangeMessage("comp-order", "comp-user", "CREATED", "PAID");
        kafkaProducer.sendLogMessage("INFO", "ComprehensiveTest", "综合测试日志消息");
        kafkaProducer.sendMetricMessage("test.metric", 99.9, "comprehensive-test");
        kafkaProducer.sendNotificationMessage("comp-user", "TEST", "测试通知", "综合测试通知消息");
        
        System.out.println("所有消息已发送，等待处理...");
        TimeUnit.SECONDS.sleep(15);
        
        // 输出最终统计
        System.out.println("\n最终消费统计:");
        System.out.println(kafkaConsumer.getConsumerStats());
        
        System.out.println("综合测试完成\n");
    }

    /**
     * 错误处理测试
     * 
     * 测试各种错误情况的处理
     */
    @Test
    public void testErrorHandling() throws InterruptedException {
        System.out.println("\n========== 错误处理测试 ==========");
        
        // 测试发送到不存在的主题（如果没有自动创建）
        try {
            kafkaProducer.sendSimpleMessage("non-existent-topic", "测试消息");
            System.out.println("发送到不存在主题成功（可能自动创建了主题）");
        } catch (Exception e) {
            System.err.println("发送到不存在主题失败: " + e.getMessage());
        }
        
        // 测试发送空消息
        try {
            kafkaProducer.sendSimpleMessage("test-topic", null);
            System.out.println("发送空消息成功");
        } catch (Exception e) {
            System.err.println("发送空消息失败: " + e.getMessage());
        }
        
        // 测试发送到无效分区
        try {
            kafkaProducer.sendToPartition("test-topic", 999, "test", "测试消息");
            System.out.println("发送到无效分区成功");
        } catch (Exception e) {
            System.err.println("发送到无效分区失败: " + e.getMessage());
        }
        
        // 等待错误处理
        TimeUnit.SECONDS.sleep(3);
        
        System.out.println("错误处理测试完成\n");
    }
}