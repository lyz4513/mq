package com.lyz.learning.examples;

import com.lyz.learning.kafka.model.KafkaMessage;
import com.lyz.learning.kafka.producer.KafkaProducer;
import com.lyz.learning.rabbitmq.model.MessageData;
import com.lyz.learning.rabbitmq.producer.RabbitMQProducer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * 消息队列综合示例类
 * 
 * 本类展示了RabbitMQ和Kafka在实际业务场景中的使用方法，包括：
 * 
 * 1. 电商系统场景：
 *    - 用户注册流程
 *    - 订单处理流程
 *    - 库存管理
 *    - 支付处理
 *    - 物流跟踪
 * 
 * 2. 日志系统场景：
 *    - 应用日志收集
 *    - 错误日志处理
 *    - 性能监控数据
 * 
 * 3. 实时通知场景：
 *    - 用户通知
 *    - 系统告警
 *    - 状态更新
 * 
 * 4. 数据同步场景：
 *    - 数据库同步
 *    - 缓存更新
 *    - 搜索索引更新
 * 
 * 学习要点：
 * - 理解不同消息队列的适用场景
 * - 掌握消息队列在微服务架构中的作用
 * - 学习消息的可靠性保证机制
 * - 了解消息队列的性能优化策略
 * 
 * 使用说明：
 * - 启动应用后会自动运行示例
 * - 可以通过配置文件控制是否运行示例
 * - 建议先启动RabbitMQ和Kafka服务
 * 
 * @author lyz
 * @version 1.0.0
 */
@Component
public class MessageQueueExamples implements CommandLineRunner {

    @Autowired
    private RabbitMQProducer rabbitMQProducer;

    @Autowired
    private KafkaProducer kafkaProducer;

    /**
     * 应用启动后自动运行示例
     */
    @Override
    public void run(String... args) throws Exception {
        System.out.println("\n" + "=".repeat(60));
        System.out.println("消息队列学习项目启动成功！");
        System.out.println("=".repeat(60));
        
        // 等待服务完全启动
        TimeUnit.SECONDS.sleep(2);
        
        // 运行示例（可以通过配置控制）
        boolean runExamples = true; // 可以从配置文件读取
        
        if (runExamples) {
            System.out.println("\n开始运行消息队列示例...\n");
            
            // 运行各种示例
            runECommerceExample();
            runLoggingExample();
            runNotificationExample();
            runDataSyncExample();
            runPerformanceExample();
            
            System.out.println("\n" + "=".repeat(60));
            System.out.println("所有示例运行完成！");
            System.out.println("=".repeat(60));
        }
    }

    /**
     * 电商系统示例
     * 
     * 模拟完整的电商业务流程，展示消息队列在业务解耦中的作用
     */
    private void runECommerceExample() throws InterruptedException {
        System.out.println("🛒 电商系统示例");
        System.out.println("-".repeat(40));
        
        // 1. 用户注册流程
        System.out.println("1. 用户注册流程");
        
        // RabbitMQ: 用户注册事件（需要可靠性保证）
        MessageData userRegisterMsg = MessageData.createUserMessage(
            "user123", "REGISTER", "用户注册成功"
        );
        userRegisterMsg.addProperty("email", "user123@example.com");
        userRegisterMsg.addProperty("phone", "13800138000");
        
        rabbitMQProducer.sendToDirectExchange("user.register", userRegisterMsg);
        System.out.println("  ✓ 发送用户注册事件到RabbitMQ");
        
        // Kafka: 用户行为数据（高吞吐量）
        KafkaMessage userBehaviorMsg = KafkaMessage.createUserMessage(
            "user123", "REGISTER", "用户注册行为数据"
        );
        userBehaviorMsg.addProperty("source", "web");
        userBehaviorMsg.addProperty("userAgent", "Chrome/91.0");
        
        kafkaProducer.sendUserRegistrationMessage("user123", "张三", "user123@example.com");
        System.out.println("  ✓ 发送用户行为数据到Kafka");
        
        TimeUnit.SECONDS.sleep(1);
        
        // 2. 订单处理流程
        System.out.println("2. 订单处理流程");
        
        // RabbitMQ: 订单创建（需要事务保证）
        MessageData orderCreateMsg = MessageData.createOrderMessage(
            "order001", "user123", "CREATED", "订单创建成功"
        );
        orderCreateMsg.addProperty("totalAmount", "299.99");
        orderCreateMsg.addProperty("productCount", "3");
        
        rabbitMQProducer.sendToDirectExchange("order.created", orderCreateMsg);
        System.out.println("  ✓ 发送订单创建事件到RabbitMQ");
        
        // Kafka: 订单状态变更（需要顺序保证）
        kafkaProducer.sendOrderStatusChangeMessage("order001", "user123", "CREATED", "PAID");
        System.out.println("  ✓ 发送订单状态变更到Kafka");
        
        TimeUnit.SECONDS.sleep(1);
        
        // 3. 库存管理
        System.out.println("3. 库存管理");
        
        // RabbitMQ: 库存扣减（需要可靠性）
        MessageData inventoryMsg = MessageData.createSystemMessage(
            "INVENTORY", "库存扣减", "商品库存扣减成功"
        );
        inventoryMsg.addProperty("productId", "prod001");
        inventoryMsg.addProperty("quantity", "2");
        inventoryMsg.addProperty("remainingStock", "98");
        
        rabbitMQProducer.sendToTopicExchange("inventory.update", inventoryMsg);
        System.out.println("  ✓ 发送库存扣减事件到RabbitMQ");
        
        TimeUnit.SECONDS.sleep(1);
        
        // 4. 支付处理
        System.out.println("4. 支付处理");
        
        // RabbitMQ: 支付结果（需要可靠性和顺序）
        MessageData paymentMsg = MessageData.createSystemMessage(
            "PAYMENT", "支付成功", "订单支付处理成功"
        );
        paymentMsg.addProperty("orderId", "order001");
        paymentMsg.addProperty("paymentMethod", "ALIPAY");
        paymentMsg.addProperty("amount", "299.99");
        
        rabbitMQProducer.sendToDirectExchange("payment.success", paymentMsg);
        System.out.println("  ✓ 发送支付成功事件到RabbitMQ");
        
        // 更新订单状态
        kafkaProducer.sendOrderStatusChangeMessage("order001", "user123", "PAID", "PROCESSING");
        System.out.println("  ✓ 更新订单状态到Kafka");
        
        TimeUnit.SECONDS.sleep(1);
        
        // 5. 物流跟踪
        System.out.println("5. 物流跟踪");
        
        // Kafka: 物流信息（高频更新）
        kafkaProducer.sendOrderStatusChangeMessage("order001", "user123", "PROCESSING", "SHIPPED");
        System.out.println("  ✓ 发送发货状态到Kafka");
        
        kafkaProducer.sendOrderStatusChangeMessage("order001", "user123", "SHIPPED", "DELIVERED");
        System.out.println("  ✓ 发送配送完成状态到Kafka");
        
        System.out.println("电商系统示例完成\n");
        TimeUnit.SECONDS.sleep(2);
    }

    /**
     * 日志系统示例
     * 
     * 展示日志收集和处理的消息队列应用
     */
    private void runLoggingExample() throws InterruptedException {
        System.out.println("📝 日志系统示例");
        System.out.println("-".repeat(40));
        
        // 1. 应用日志收集
        System.out.println("1. 应用日志收集");
        
        // Kafka: 高吞吐量日志收集
        kafkaProducer.sendLogMessage("INFO", "UserService", "用户服务启动成功");
        kafkaProducer.sendLogMessage("INFO", "OrderService", "订单服务启动成功");
        kafkaProducer.sendLogMessage("INFO", "PaymentService", "支付服务启动成功");
        System.out.println("  ✓ 发送应用启动日志到Kafka");
        
        TimeUnit.SECONDS.sleep(1);
        
        // 2. 错误日志处理
        System.out.println("2. 错误日志处理");
        
        // RabbitMQ: 重要错误日志（需要可靠处理）
        MessageData errorMsg = MessageData.createLogMessage(
            "ERROR", "PaymentService", "支付服务连接数据库失败"
        );
        errorMsg.addProperty("errorCode", "DB_CONNECTION_FAILED");
        errorMsg.addProperty("retryCount", "3");
        
        rabbitMQProducer.sendToTopicExchange("log.error", errorMsg);
        System.out.println("  ✓ 发送错误日志到RabbitMQ");
        
        // Kafka: 一般错误日志
        kafkaProducer.sendLogMessage("ERROR", "OrderService", "订单查询超时");
        kafkaProducer.sendLogMessage("WARN", "UserService", "用户登录频率过高");
        System.out.println("  ✓ 发送一般错误日志到Kafka");
        
        TimeUnit.SECONDS.sleep(1);
        
        // 3. 性能监控数据
        System.out.println("3. 性能监控数据");
        
        // Kafka: 高频性能指标
        kafkaProducer.sendMetricMessage("cpu.usage", 85.5, "server-01");
        kafkaProducer.sendMetricMessage("memory.usage", 78.2, "server-01");
        kafkaProducer.sendMetricMessage("disk.usage", 65.8, "server-01");
        kafkaProducer.sendMetricMessage("network.in", 1024.5, "server-01");
        kafkaProducer.sendMetricMessage("network.out", 2048.3, "server-01");
        System.out.println("  ✓ 发送性能指标到Kafka");
        
        System.out.println("日志系统示例完成\n");
        TimeUnit.SECONDS.sleep(2);
    }

    /**
     * 实时通知示例
     * 
     * 展示实时通知系统的消息队列应用
     */
    private void runNotificationExample() throws InterruptedException {
        System.out.println("🔔 实时通知示例");
        System.out.println("-".repeat(40));
        
        // 1. 用户通知
        System.out.println("1. 用户通知");
        
        // RabbitMQ: 重要通知（需要可靠送达）
        MessageData importantNotification = MessageData.createNotificationMessage(
            "user123", "SYSTEM", "系统维护通知", "系统将于今晚22:00-24:00进行维护"
        );
        importantNotification.addProperty("priority", "HIGH");
        importantNotification.addProperty("channels", "EMAIL,SMS,PUSH");
        
        rabbitMQProducer.sendToFanoutExchange(importantNotification);
        System.out.println("  ✓ 发送重要系统通知到RabbitMQ");
        
        // Kafka: 一般通知
        kafkaProducer.sendNotificationMessage("user123", "ORDER_UPDATE", 
                "订单状态更新", "您的订单已发货");
        kafkaProducer.sendNotificationMessage("user123", "PROMOTION", 
                "优惠活动", "新用户专享9折优惠券");
        System.out.println("  ✓ 发送一般通知到Kafka");
        
        TimeUnit.SECONDS.sleep(1);
        
        // 2. 系统告警
        System.out.println("2. 系统告警");
        
        // RabbitMQ: 紧急告警（需要立即处理）
        MessageData alertMsg = MessageData.createSystemMessage(
            "ALERT", "系统告警", "服务器CPU使用率超过90%"
        );
        alertMsg.addProperty("severity", "CRITICAL");
        alertMsg.addProperty("server", "server-01");
        alertMsg.addProperty("threshold", "90%");
        alertMsg.addProperty("current", "95.2%");
        
        rabbitMQProducer.sendToDirectExchange("system.alert", alertMsg);
        System.out.println("  ✓ 发送系统告警到RabbitMQ");
        
        TimeUnit.SECONDS.sleep(1);
        
        // 3. 状态更新通知
        System.out.println("3. 状态更新通知");
        
        // Kafka: 状态变更通知（高频）
        for (int i = 1; i <= 5; i++) {
            kafkaProducer.sendNotificationMessage("user" + i, "STATUS_UPDATE", 
                    "账户状态更新", "您的账户状态已更新为活跃状态");
        }
        System.out.println("  ✓ 发送批量状态更新通知到Kafka");
        
        System.out.println("实时通知示例完成\n");
        TimeUnit.SECONDS.sleep(2);
    }

    /**
     * 数据同步示例
     * 
     * 展示数据同步场景的消息队列应用
     */
    private void runDataSyncExample() throws InterruptedException {
        System.out.println("🔄 数据同步示例");
        System.out.println("-".repeat(40));
        
        // 1. 数据库同步
        System.out.println("1. 数据库同步");
        
        // RabbitMQ: 关键数据同步（需要事务保证）
        MessageData dbSyncMsg = MessageData.createSystemMessage(
            "DB_SYNC", "数据库同步", "用户数据同步到从库"
        );
        dbSyncMsg.addProperty("operation", "UPDATE");
        dbSyncMsg.addProperty("table", "users");
        dbSyncMsg.addProperty("userId", "user123");
        dbSyncMsg.addProperty("fields", "email,phone,lastLoginTime");
        
        rabbitMQProducer.sendToDirectExchange("db.sync", dbSyncMsg);
        System.out.println("  ✓ 发送数据库同步事件到RabbitMQ");
        
        TimeUnit.SECONDS.sleep(1);
        
        // 2. 缓存更新
        System.out.println("2. 缓存更新");
        
        // Kafka: 缓存失效通知（高频）
        KafkaMessage cacheMsg = KafkaMessage.createSystemMessage(
            "CACHE_INVALIDATE", "缓存失效", "用户缓存需要更新"
        );
        cacheMsg.addProperty("cacheKey", "user:user123");
        cacheMsg.addProperty("operation", "DELETE");
        
        kafkaProducer.sendObjectMessage("cache-events", cacheMsg);
        System.out.println("  ✓ 发送缓存更新事件到Kafka");
        
        TimeUnit.SECONDS.sleep(1);
        
        // 3. 搜索索引更新
        System.out.println("3. 搜索索引更新");
        
        // Kafka: 搜索索引同步
        KafkaMessage searchMsg = KafkaMessage.createSystemMessage(
            "SEARCH_INDEX", "搜索索引更新", "商品索引需要更新"
        );
        searchMsg.addProperty("indexName", "products");
        searchMsg.addProperty("operation", "UPDATE");
        searchMsg.addProperty("documentId", "prod001");
        
        kafkaProducer.sendObjectMessage("search-events", searchMsg);
        System.out.println("  ✓ 发送搜索索引更新事件到Kafka");
        
        // 4. 数据仓库同步
        System.out.println("4. 数据仓库同步");
        
        // Kafka: 数据仓库ETL
        for (int i = 1; i <= 3; i++) {
            KafkaMessage etlMsg = KafkaMessage.createSystemMessage(
                "ETL", "数据仓库同步", "业务数据同步到数据仓库 " + i
            );
            etlMsg.addProperty("batchId", "BATCH_" + System.currentTimeMillis());
            etlMsg.addProperty("recordCount", String.valueOf(1000 + i * 100));
            
            kafkaProducer.sendObjectMessage("etl-events", etlMsg);
        }
        System.out.println("  ✓ 发送数据仓库同步事件到Kafka");
        
        System.out.println("数据同步示例完成\n");
        TimeUnit.SECONDS.sleep(2);
    }

    /**
     * 性能测试示例
     * 
     * 展示消息队列的性能特点
     */
    private void runPerformanceExample() throws InterruptedException {
        System.out.println("⚡ 性能测试示例");
        System.out.println("-".repeat(40));
        
        // 1. RabbitMQ性能测试
        System.out.println("1. RabbitMQ性能测试");
        
        long startTime = System.currentTimeMillis();
        
        // 发送100条消息测试RabbitMQ性能
        for (int i = 1; i <= 100; i++) {
            MessageData perfMsg = MessageData.createSimpleMessage("RabbitMQ性能测试消息 " + i);
            perfMsg.addProperty("testId", i);
            perfMsg.addProperty("timestamp", System.currentTimeMillis());
            
            rabbitMQProducer.sendToSimpleQueue(perfMsg);
            
            if (i % 20 == 0) {
                System.out.println("  已发送 " + i + " 条RabbitMQ消息");
            }
        }
        
        long rabbitMQTime = System.currentTimeMillis() - startTime;
        System.out.println("  ✓ RabbitMQ发送100条消息耗时: " + rabbitMQTime + "ms");
        
        TimeUnit.SECONDS.sleep(1);
        
        // 2. Kafka性能测试
        System.out.println("2. Kafka性能测试");
        
        startTime = System.currentTimeMillis();
        
        // 发送100条消息测试Kafka性能
        for (int i = 1; i <= 100; i++) {
            kafkaProducer.sendSimpleMessage("performance-test", "Kafka性能测试消息 " + i);
            
            if (i % 20 == 0) {
                System.out.println("  已发送 " + i + " 条Kafka消息");
            }
        }
        
        long kafkaTime = System.currentTimeMillis() - startTime;
        System.out.println("  ✓ Kafka发送100条消息耗时: " + kafkaTime + "ms");
        
        // 3. 批量发送性能测试
        System.out.println("3. 批量发送性能测试");
        
        List<KafkaMessage> batchMessages = new ArrayList<>();
        for (int i = 1; i <= 50; i++) {
            KafkaMessage msg = KafkaMessage.createSimpleMessage("批量性能测试消息 " + i);
            msg.addProperty("batchTest", true);
            batchMessages.add(msg);
        }
        
        startTime = System.currentTimeMillis();
        kafkaProducer.sendBatchMessages("performance-test", batchMessages);
        long batchTime = System.currentTimeMillis() - startTime;
        
        System.out.println("  ✓ Kafka批量发送50条消息耗时: " + batchTime + "ms");
        
        // 4. 性能对比总结
        System.out.println("4. 性能对比总结");
        System.out.println("  RabbitMQ单条发送平均耗时: " + (rabbitMQTime / 100.0) + "ms");
        System.out.println("  Kafka单条发送平均耗时: " + (kafkaTime / 100.0) + "ms");
        System.out.println("  Kafka批量发送平均耗时: " + (batchTime / 50.0) + "ms");
        
        System.out.println("性能测试示例完成\n");
        TimeUnit.SECONDS.sleep(2);
    }
}