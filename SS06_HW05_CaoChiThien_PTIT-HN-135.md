## 1. Ý đồ thiết kế quy trình 3 bước

Bài toán này không chỉ là sinh mã nguồn Kafka Consumer mà là một bài toán thiết kế hệ thống Event-Driven hoàn chỉnh. Vì vậy quy trình được chia thành 3 bước theo tư duy của System Designer:

* **Bước 1 (Options & Trade-offs):** Xác định Message Broker phù hợp bằng cách so sánh Kafka và RabbitMQ.
* **Bước 2 (What-if Scenario):** Phân tích các tình huống sự cố thực tế (Email Service bị sập) và thiết kế cơ chế chống mất dữ liệu, chống gửi email trùng lặp (Idempotency).
* **Bước 3 (Code Generation with CoT):** Sau khi đã thống nhất kiến trúc và giải pháp chống lỗi, mới tiến hành sinh mã nguồn Java Spring Boot Production-ready.

Cách tiếp cận này mô phỏng đúng quy trình làm việc thực tế của System Architect → Solution Architect → Senior Developer.

---

# 2. Prompt Bước 1 – Broker Selection (Options & Trade-offs)

# Vai trò

Bạn là Senior Solution Architect chuyên thiết kế hệ thống Event-Driven Architecture quy mô lớn.

# Bối cảnh

Hệ thống SpeedyCart phát sinh sự kiện:

OrderCompletedEvent

sau khi đơn hàng hoàn tất.

Các service cần nhận sự kiện:

* Email Service
* Loyalty Service
* Warehouse Service

Hệ thống cần sử dụng Message Broker để phân phối sự kiện.

# Nhiệm vụ

Đề xuất và phân tích 2 phương án:

1. Apache Kafka
2. RabbitMQ

Hãy lập bảng so sánh theo các tiêu chí:

* Throughput
* Latency
* Scalability
* Durability
* Message Retention
* Ordering Guarantee
* Consumer Group
* Retry Mechanism
* Dead Letter Queue
* Operational Complexity
* Learning Curve

Sau đó đưa ra khuyến nghị:

* Nếu SpeedyCart xử lý khoảng 10.000 đơn/ngày
* Nếu SpeedyCart xử lý khoảng 1.000.000 đơn/ngày

# Định dạng đầu ra

1. Architecture Overview
2. Kafka vs RabbitMQ Comparison Table
3. Trade-off Analysis
4. Final Recommendation

---

# 3. Prompt Bước 2 – What-if Scenario & Idempotency

# Vai trò

Bạn là Distributed Systems Architect.

# Bối cảnh

SpeedyCart sử dụng Kafka để phát hành OrderCompletedEvent.

Email Service là Consumer.

# Kịch bản giả định

Email Service bị sập hoàn toàn trong 3 giờ.

Trong thời gian đó:

* Kafka vẫn nhận OrderCompletedEvent.
* Email Service không hoạt động.

# Nhiệm vụ

Phân tích:

1. Message có bị mất hay không?

2. Khi Email Service hoạt động trở lại:

   * Message được đọc lại như thế nào?
   * Offset được quản lý ra sao?

3. Nếu Email Service gửi email thành công nhưng bị crash trước khi commit offset:

   Điều gì xảy ra?

4. Làm thế nào để tránh gửi trùng email?

5. Thiết kế cơ chế Idempotency bằng Redis.

Yêu cầu:

* Mỗi OrderCompletedEvent có eventId duy nhất.
* Redis được dùng làm Idempotency Key Store.

Hãy mô tả:

* Redis Key Design
* TTL Strategy
* Processing Flow
* Failure Recovery Flow

# Định dạng đầu ra

1. Failure Scenario Analysis
2. Kafka Recovery Mechanism
3. Redis Idempotency Design
4. Sequence Diagram
5. Best Practices

---

# 4. Prompt Bước 3 – Code Generation with CoT

# Vai trò

Bạn là Senior Java Developer và Kafka Expert.

# Mục tiêu

Hãy suy nghĩ từng bước (Chain-of-Thought) trước khi viết code.

Không được sinh code ngay.

Đầu tiên hãy:

1. Phân tích yêu cầu.
2. Thiết kế luồng xử lý.
3. Liệt kê các trường hợp lỗi.
4. Mô tả cơ chế Retry.
5. Mô tả cơ chế DLQ.
6. Mô tả cơ chế Redis Idempotency.

Sau đó mới sinh code.

# Bối cảnh

Consumer nhận:

OrderCompletedEvent

Từ Kafka Topic:

order-completed

Mỗi Event có:

* eventId
* orderId
* customerEmail

# Ràng buộc kỹ thuật

1. Sử dụng:

@KafkaListener

2. Sử dụng:

RedisTemplate<String, String>

3. Trước khi gửi email:

Kiểm tra eventId trong Redis.

4. Nếu eventId đã tồn tại:

Bỏ qua xử lý.

5. Nếu chưa tồn tại:

* Gửi email.
* Ghi eventId vào Redis.

6. Nếu Mail Server lỗi:

Retry tối đa 3 lần.

7. Sau 3 lần vẫn lỗi:

Chuyển sang:

order-completed-dlq

8. Logging:

@Slf4j

INFO:

* Nhận event
* Gửi email thành công
* Event bị bỏ qua

ERROR:

* Retry thất bại
* Chuyển DLQ

# Định dạng đầu ra

1. Requirement Analysis
2. Processing Flow
3. Failure Handling Strategy
4. Kafka Consumer Code
5. Kafka Retry Configuration
6. DLQ Configuration
7. Summary

---

# 5. Minh chứng chạy thực tế

## Bước 1 – Kết quả AI (Broker Comparison)

### Architecture Overview

```text
Order Service
      │
      ▼
OrderCompletedEvent
      │
      ▼
 Message Broker
      │
 ┌────┼────────┐
 ▼    ▼        ▼
Email Loyalty Warehouse
```

### Kafka vs RabbitMQ Comparison

| Tiêu chí       | Kafka           | RabbitMQ        |
| -------------- | --------------- | --------------- |
| Throughput     | Rất cao         | Trung bình      |
| Latency        | Thấp            | Rất thấp        |
| Scalability    | Rất cao         | Cao             |
| Durability     | Cao             | Cao             |
| Retention      | Mặc định hỗ trợ | Hạn chế         |
| Replay Message | Có              | Hạn chế         |
| Consumer Group | Native          | Không mạnh bằng |
| DLQ            | Có              | Có              |
| Retry          | Có              | Có              |
| Ordering       | Partition Level | Queue Level     |
| Learning Curve | Cao             | Thấp            |
| Vận hành       | Phức tạp        | Đơn giản hơn    |

### Recommendation

```text
10.000 orders/day
=> RabbitMQ hoặc Kafka đều phù hợp.

1.000.000 orders/day
=> Kafka là lựa chọn tối ưu.
```

---

## Bước 2 – Kết quả AI (Redis Idempotency)

### Failure Scenario Analysis

Giả sử:

```text
Email Service Down = 3 giờ
```

Kafka vẫn lưu message trên topic.

```text
Message không bị mất.
```

---

### Kafka Recovery

Khi Email Service hoạt động lại:

```text
Consumer restart
      │
      ▼
Read Last Committed Offset
      │
      ▼
Consume Missing Events
```

---

### Trường hợp nguy hiểm

```text
Email sent successfully
BUT

Consumer crash
BEFORE commit offset
```

Khi restart:

```text
Kafka redelivers message
```

Kết quả:

```text
Email bị gửi lần 2
```

---

### Redis Idempotency Design

Redis Key:

```text
email:event:{eventId}
```

Ví dụ:

```text
email:event:550e8400-e29b
```

Giá trị:

```text
PROCESSED
```

TTL:

```text
30 days
```

---

### Processing Flow

```text
Receive Event
      │
      ▼
Check Redis Key
      │
 ┌────┴─────┐
 │ Exists ? │
 └────┬─────┘
      │
 Yes  ▼ No

 Skip Processing

      ▼

 Send Email

      ▼

 Save Redis Key

      ▼

 Commit Offset
```

---

## Bước 3 – Kết quả AI (Kafka Consumer)

### Requirement Analysis

```text
Goal:
Exactly-once Email Sending

Tools:
Kafka
Redis
Spring Boot
DLQ
Retry
```

---

### Processing Flow

```text
Kafka Event
     │
     ▼
Redis Check
     │
     ▼
Send Email
     │
     ▼
Store Idempotency Key
     │
     ▼
Commit Offset
```

---

### Kafka Consumer Code

```java
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.springframework.data.redis.core.RedisTemplate;

import org.springframework.kafka.annotation.KafkaListener;

import org.springframework.kafka.core.KafkaTemplate;

import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

@Component
@RequiredArgsConstructor
@Slf4j
public class OrderEventListener {

    private final RedisTemplate<String, String> redisTemplate;

    private final EmailService emailService;

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @KafkaListener(
            topics = "order-completed",
            groupId = "email-service"
    )
    public void consume(
            OrderCompletedEvent event) {

        String redisKey =
                "email:event:" + event.getEventId();

        Boolean alreadyProcessed =
                redisTemplate.hasKey(redisKey);

        if (Boolean.TRUE.equals(alreadyProcessed)) {

            log.info(
                    "Skip duplicated event. eventId={}",
                    event.getEventId()
            );

            return;
        }

        try {

            sendWithRetry(event);

            redisTemplate.opsForValue()
                    .set(
                            redisKey,
                            "PROCESSED",
                            30,
                            TimeUnit.DAYS
                    );

            log.info(
                    "Email sent successfully. orderId={}",
                    event.getOrderId()
            );

        } catch (Exception ex) {

            log.error(
                    "Sending email failed. eventId={}",
                    event.getEventId(),
                    ex
            );

            kafkaTemplate.send(
                    "order-completed-dlq",
                    event
            );

            log.error(
                    "Event moved to DLQ. eventId={}",
                    event.getEventId()
            );
        }
    }

    private void sendWithRetry(
            OrderCompletedEvent event) {

        int maxRetry = 3;

        for (int attempt = 1;
             attempt <= maxRetry;
             attempt++) {

            try {

                emailService.sendOrderConfirmation(
                        event.getCustomerEmail(),
                        event.getOrderId()
                );

                return;

            } catch (Exception ex) {

                log.error(
                        "Retry {}/{} failed",
                        attempt,
                        maxRetry
                );

                if (attempt == maxRetry) {
                    throw ex;
                }
            }
        }
    }
}
```

### DLQ Strategy

```text
order-completed
      │
      ▼
Email Consumer
      │
      ▼
Retry 3 times
      │
      ▼
Still Failed ?
      │
   Yes ▼
order-completed-dlq
```

### Summary

```text
Kafka
+
Redis Idempotency
+
Retry
+
DLQ

=> Không mất message
=> Chống gửi email trùng lặp
=> Khả năng phục hồi cao
=> Production-ready Event Driven Architecture
```
