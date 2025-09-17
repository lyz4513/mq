package com.lyz.learning.rabbitmq;

import com.lyz.learning.MessageQueueLearningApplication;
import com.lyz.learning.rabbitmq.model.MessageData;
import com.lyz.learning.rabbitmq.producer.RabbitMQProducer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import java.util.concurrent.TimeUnit;

/**
 * RabbitMQ测试类
 * 
 * 测试RabbitMQ的各种消息模式和功能：
 * 1. 简单队列模式测试
 * 2. 工作队列模式测试
 * 3. 发布/订阅模式测试
 * 4. 路由模式测试
 * 5. 主题模式测试
 * 6. 死信队列测试
 * 7. 消息确认测试
 * 8. 优先级队列测试
 * 9. 延迟消息测试
 * 
 * 学习要点：
 * - 理解不同消息模式的特点和使用场景
 * - 掌握消息确认机制的重要性
 * - 学习死信队列的处理方式
 * - 了解消息优先级和延迟的实现
 * 
 * 注意事项：
 * - 运行测试前确保RabbitMQ服务已启动
 * - 测试方法之间有延迟，便于观察消息处理过程
 * - 可以通过RabbitMQ管理界面查看队列状态
 * 
 * @author lyz
 * @version 1.0.0
 */
@SpringBootTest(classes = MessageQueueLearningApplication.class)
@ActiveProfiles("test")
public class RabbitMQTest {

    @Autowired
    private RabbitMQProducer rabbitMQProducer;

    /**
     * 测试简单队列模式
     * 
     * 特点：一对一的消息传递
     * 场景：简单的任务分发
     */
    @Test
    public void testSimpleQueue() throws InterruptedException {
        System.out.println("\n========== 测试简单队列模式 ==========");
        
        // 发送多条消息
        for (int i = 1; i <= 5; i++) {
            String message = "简单队列消息 " + i;
            rabbitMQProducer.sendSimpleMessage(message);
            System.out.println("发送消息: " + message);
        }
        
        // 等待消息处理
        System.out.println("等待消息处理...");
        TimeUnit.SECONDS.sleep(3);
        
        System.out.println("简单队列测试完成\n");
    }

    /**
     * 测试工作队列模式
     * 
     * 特点：多个消费者竞争消费消息
     * 场景：任务分发，负载均衡
     */
    @Test
    public void testWorkQueue() throws InterruptedException {
        System.out.println("\n========== 测试工作队列模式 ==========");
        
        // 发送多条工作任务
        for (int i = 1; i <= 10; i++) {
            String task = "工作任务 " + i + " - 处理时间: " + (i % 3 + 1) + "秒";
            rabbitMQProducer.sendWorkQueueMessage(task);
            System.out.println("发送任务: " + task);
            
            // 模拟任务产生间隔
            TimeUnit.MILLISECONDS.sleep(200);
        }
        
        // 等待任务处理
        System.out.println("等待任务处理...");
        TimeUnit.SECONDS.sleep(15);
        
        System.out.println("工作队列测试完成\n");
    }

    /**
     * 测试发布/订阅模式
     * 
     * 特点：一条消息发送给多个消费者
     * 场景：广播消息，事件通知
     */
    @Test
    public void testPublishSubscribe() throws InterruptedException {
        System.out.println("\n========== 测试发布/订阅模式 ==========");
        
        // 发送广播消息
        for (int i = 1; i <= 3; i++) {
            String news = "重要新闻 " + i + ": 系统升级通知";
            rabbitMQProducer.sendFanoutMessage(news);
            System.out.println("发布新闻: " + news);
            
            TimeUnit.SECONDS.sleep(1);
        }
        
        // 等待消息处理
        System.out.println("等待消息处理...");
        TimeUnit.SECONDS.sleep(5);
        
        System.out.println("发布/订阅测试完成\n");
    }

    /**
     * 测试路由模式
     * 
     * 特点：根据路由键精确匹配
     * 场景：日志分级处理，消息分类
     */
    @Test
    public void testRouting() throws InterruptedException {
        System.out.println("\n========== 测试路由模式 ==========");
        
        // 发送不同级别的日志消息
        String[] levels = {"info", "warning", "error"};
        String[] messages = {
            "系统正常运行",
            "内存使用率较高",
            "数据库连接失败"
        };
        
        for (int i = 0; i < levels.length; i++) {
            rabbitMQProducer.sendDirectMessage(levels[i], messages[i]);
            System.out.println("发送 " + levels[i] + " 级别消息: " + messages[i]);
            
            TimeUnit.SECONDS.sleep(1);
        }
        
        // 发送多条error消息测试
        for (int i = 1; i <= 3; i++) {
            String errorMsg = "严重错误 " + i + ": 系统异常";
            rabbitMQProducer.sendDirectMessage("error", errorMsg);
            System.out.println("发送error消息: " + errorMsg);
        }
        
        // 等待消息处理
        System.out.println("等待消息处理...");
        TimeUnit.SECONDS.sleep(5);
        
        System.out.println("路由模式测试完成\n");
    }

    /**
     * 测试主题模式
     * 
     * 特点：根据模式匹配路由键
     * 场景：复杂的消息路由，多维度分类
     */
    @Test
    public void testTopic() throws InterruptedException {
        System.out.println("\n========== 测试主题模式 ==========");
        
        // 发送不同主题的消息
        String[][] topicMessages = {
            {"user.register", "用户注册: 张三"},
            {"user.login", "用户登录: 李四"},
            {"user.logout", "用户登出: 王五"},
            {"order.create", "订单创建: ORDER001"},
            {"order.pay", "订单支付: ORDER001"},
            {"order.ship", "订单发货: ORDER001"},
            {"system.start", "系统启动"},
            {"system.stop", "系统停止"},
            {"payment.success", "支付成功: 1000元"},
            {"payment.fail", "支付失败: 余额不足"}
        };
        
        for (String[] topicMessage : topicMessages) {
            rabbitMQProducer.sendTopicMessage(topicMessage[0], topicMessage[1]);
            System.out.println("发送主题消息 [" + topicMessage[0] + "]: " + topicMessage[1]);
            
            TimeUnit.MILLISECONDS.sleep(500);
        }
        
        // 等待消息处理
        System.out.println("等待消息处理...");
        TimeUnit.SECONDS.sleep(8);
        
        System.out.println("主题模式测试完成\n");
    }

    /**
     * 测试消息确认机制
     * 
     * 特点：确保消息被正确处理
     * 场景：重要消息的可靠传递
     */
    @Test
    public void testMessageConfirmation() throws InterruptedException {
        System.out.println("\n========== 测试消息确认机制 ==========");
        
        // 发送需要确认的消息
        for (int i = 1; i <= 5; i++) {
            MessageData messageData = MessageData.createSimpleMessage("确认消息 " + i);
            messageData.setRequireConfirmation(true);
            messageData.setPriority(i % 3); // 设置不同优先级
            
            rabbitMQProducer.sendConfirmMessage(messageData);
            System.out.println("发送确认消息: " + messageData.getContent() + 
                             " (优先级: " + messageData.getPriority() + ")");
            
            TimeUnit.MILLISECONDS.sleep(300);
        }
        
        // 等待确认处理
        System.out.println("等待确认处理...");
        TimeUnit.SECONDS.sleep(5);
        
        System.out.println("消息确认测试完成\n");
    }

    /**
     * 测试死信队列
     * 
     * 特点：处理失败或过期的消息
     * 场景：消息重试，异常处理
     */
    @Test
    public void testDeadLetterQueue() throws InterruptedException {
        System.out.println("\n========== 测试死信队列 ==========");
        
        // 发送会导致处理失败的消息
        String[] failMessages = {
            "FAIL_MESSAGE_1",
            "FAIL_MESSAGE_2", 
            "NORMAL_MESSAGE",
            "FAIL_MESSAGE_3"
        };
        
        for (String message : failMessages) {
            rabbitMQProducer.sendMessageToDLQ(message);
            System.out.println("发送消息: " + message);
            
            TimeUnit.SECONDS.sleep(1);
        }
        
        // 等待消息处理和死信队列处理
        System.out.println("等待消息处理和死信队列处理...");
        TimeUnit.SECONDS.sleep(10);
        
        System.out.println("死信队列测试完成\n");
    }

    /**
     * 测试优先级队列
     * 
     * 特点：高优先级消息优先处理
     * 场景：紧急消息处理
     */
    @Test
    public void testPriorityQueue() throws InterruptedException {
        System.out.println("\n========== 测试优先级队列 ==========");
        
        // 发送不同优先级的消息
        int[] priorities = {1, 5, 3, 9, 2, 8, 4, 7, 6};
        
        for (int priority : priorities) {
            MessageData messageData = MessageData.createSimpleMessage("优先级消息 (优先级: " + priority + ")");
            messageData.setPriority(priority);
            
            rabbitMQProducer.sendPriorityMessage(messageData);
            System.out.println("发送优先级消息: " + messageData.getContent());
        }
        
        // 等待消息处理
        System.out.println("等待消息处理（观察处理顺序）...");
        TimeUnit.SECONDS.sleep(8);
        
        System.out.println("优先级队列测试完成\n");
    }

    /**
     * 测试延迟消息
     * 
     * 特点：消息延迟一定时间后才被消费
     * 场景：定时任务，延迟通知
     */
    @Test
    public void testDelayedMessage() throws InterruptedException {
        System.out.println("\n========== 测试延迟消息 ==========");
        
        // 发送不同延迟时间的消息
        int[] delays = {5000, 10000, 3000, 15000}; // 毫秒
        
        for (int i = 0; i < delays.length; i++) {
            MessageData messageData = MessageData.createSimpleMessage(
                "延迟消息 " + (i + 1) + " (延迟 " + (delays[i] / 1000) + " 秒)");
            
            rabbitMQProducer.sendDelayedMessage(messageData, delays[i]);
            System.out.println("发送延迟消息: " + messageData.getContent() + 
                             " - 当前时间: " + System.currentTimeMillis());
        }
        
        // 等待延迟消息处理
        System.out.println("等待延迟消息处理（最长等待20秒）...");
        TimeUnit.SECONDS.sleep(20);
        
        System.out.println("延迟消息测试完成\n");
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
        rabbitMQProducer.sendUserRegistrationMessage("USER001", "张三", "zhangsan@example.com");
        TimeUnit.SECONDS.sleep(1);
        
        // 订单处理场景
        System.out.println("--- 订单处理场景 ---");
        rabbitMQProducer.sendOrderCreatedMessage("ORDER001", "USER001", "1000.00");
        TimeUnit.SECONDS.sleep(1);
        
        rabbitMQProducer.sendOrderPaidMessage("ORDER001", "USER001", "支付宝");
        TimeUnit.SECONDS.sleep(1);
        
        rabbitMQProducer.sendOrderShippedMessage("ORDER001", "SF001", "顺丰快递");
        TimeUnit.SECONDS.sleep(1);
        
        // 系统监控场景
        System.out.println("--- 系统监控场景 ---");
        rabbitMQProducer.sendSystemAlertMessage("HIGH_CPU", "CPU使用率超过90%", "CRITICAL");
        TimeUnit.SECONDS.sleep(1);
        
        rabbitMQProducer.sendSystemAlertMessage("LOW_MEMORY", "内存使用率超过85%", "WARNING");
        TimeUnit.SECONDS.sleep(1);
        
        // 等待业务消息处理
        System.out.println("等待业务消息处理...");
        TimeUnit.SECONDS.sleep(8);
        
        System.out.println("业务场景测试完成\n");
    }

    /**
     * 综合测试
     * 
     * 同时测试多种消息模式
     */
    @Test
    public void testComprehensive() throws InterruptedException {
        System.out.println("\n========== 综合测试 ==========");
        
        // 并发发送不同类型的消息
        System.out.println("开始并发发送各种类型的消息...");
        
        // 简单消息
        rabbitMQProducer.sendSimpleMessage("综合测试 - 简单消息");
        
        // 工作队列消息
        rabbitMQProducer.sendWorkQueueMessage("综合测试 - 工作任务");
        
        // 广播消息
        rabbitMQProducer.sendFanoutMessage("综合测试 - 广播消息");
        
        // 路由消息
        rabbitMQProducer.sendDirectMessage("info", "综合测试 - 路由消息");
        
        // 主题消息
        rabbitMQProducer.sendTopicMessage("test.comprehensive", "综合测试 - 主题消息");
        
        // 确认消息
        MessageData confirmMsg = MessageData.createSimpleMessage("综合测试 - 确认消息");
        confirmMsg.setRequireConfirmation(true);
        rabbitMQProducer.sendConfirmMessage(confirmMsg);
        
        // 优先级消息
        MessageData priorityMsg = MessageData.createSimpleMessage("综合测试 - 高优先级消息");
        priorityMsg.setPriority(9);
        rabbitMQProducer.sendPriorityMessage(priorityMsg);
        
        // 延迟消息
        MessageData delayMsg = MessageData.createSimpleMessage("综合测试 - 延迟消息");
        rabbitMQProducer.sendDelayedMessage(delayMsg, 5000);
        
        System.out.println("所有消息已发送，等待处理...");
        TimeUnit.SECONDS.sleep(15);
        
        System.out.println("综合测试完成\n");
    }

    /**
     * 性能测试
     * 
     * 测试消息发送和处理的性能
     */
    @Test
    public void testPerformance() throws InterruptedException {
        System.out.println("\n========== 性能测试 ==========");
        
        int messageCount = 1000;
        long startTime = System.currentTimeMillis();
        
        System.out.println("开始发送 " + messageCount + " 条消息...");
        
        for (int i = 1; i <= messageCount; i++) {
            rabbitMQProducer.sendSimpleMessage("性能测试消息 " + i);
            
            // 每100条消息输出一次进度
            if (i % 100 == 0) {
                System.out.println("已发送 " + i + " 条消息");
            }
        }
        
        long endTime = System.currentTimeMillis();
        long duration = endTime - startTime;
        
        System.out.println("发送完成！");
        System.out.println("总耗时: " + duration + " 毫秒");
        System.out.println("平均每条消息耗时: " + (duration / (double) messageCount) + " 毫秒");
        System.out.println("每秒发送消息数: " + (messageCount * 1000.0 / duration) + " 条/秒");
        
        // 等待消息处理完成
        System.out.println("等待消息处理完成...");
        TimeUnit.SECONDS.sleep(30);
        
        System.out.println("性能测试完成\n");
    }
}