# Event-Driven Architecture in .NET: Real-World Patterns with AWS

![.NET 8](https://img.shields.io/badge/.NET-8.0-blue)
![AWS](https://img.shields.io/badge/AWS-SNS%2BSQS%2BS3-orange)
![License](https://img.shields.io/badge/license-MIT-green)

> 🚀 **Production-ready patterns** for building resilient event-driven systems in .NET with AWS messaging services.

This repository contains a comprehensive **Proof of Concept (POC)** that demonstrates real-world challenges and battle-tested solutions when implementing event-driven architecture using .NET 8 and AWS services. Each pattern includes both the problem it solves and a practical implementation.

## 📖 Blog Series

This code accompanies the blog post: **["Event-Driven Architecture in .NET: Lessons Learned with AWS Lambda, SNS & SQS"](your-blog-url)**

Hard-won insights on the wins, pitfalls, and fixes when implementing event-driven design in production environments.

## 🏗️ Architecture Overview

The POC simulates an **e-commerce inventory management system** built with:

- **AWS SNS** - Event publishing and fan-out
- **AWS SQS** - Message queuing (Standard & FIFO)  
- **AWS S3** - Large payload storage
- **.NET 8** - Modern C# with minimal APIs and dependency injection

### Core Components

```
src/
├── Examples/               # Main console application
│   ├── Idempotency/       # Duplicate event handling
│   ├── Ordering/          # Message ordering with FIFO
│   ├── SchemaEvolution/   # Backward compatibility
│   ├── DeadLetterQueue/   # Poison pill handling
│   ├── Tracing/           # Distributed observability
│   ├── EventReplay/       # Historical data recovery
│   ├── LargePayloads/     # S3 pointer pattern
│   ├── EventFiltering/    # SNS attribute filtering
│   └── Configuration/     # AWS service setup
└── Shared/
    ├── Models/            # Event definitions
    └── Interfaces/        # Service contracts
```

## 🚀 Quick Start

### Prerequisites

- **.NET 8 SDK** 
- **AWS Account** with permissions for SNS, SQS, S3
- **AWS CLI** configured with credentials

### 1. Clone and Setup

```bash
git clone https://github.com/your-org/event-driven-net-aws.git
cd event-driven-net-aws
dotnet restore
```

### 2. Configure AWS Resources

Update `src/Examples/appsettings.json` with your AWS resource ARNs:

```json
{
  "AWS": {
    "SNS": {
      "OrdersTopicArn": "arn:aws:sns:us-east-1:123456789012:orders"
    },
    "SQS": {
      "OrdersQueueUrl": "https://sqs.us-east-1.amazonaws.com/123456789012/orders",
      "OrdersFifoQueueUrl": "https://sqs.us-east-1.amazonaws.com/123456789012/orders.fifo",
      "OrdersDeadLetterQueueUrl": "https://sqs.us-east-1.amazonaws.com/123456789012/orders-dlq"
    },
    "S3": {
      "EventPayloadsBucketName": "orders-event-payloads"
    },
    "Region": "us-east-1"
  }
}
```

### 3. Run Examples

```bash
cd src/Examples
dotnet run
```

**Interactive Mode**: Choose from 8 different patterns
```
📚 Available Examples:
  idempotency   - 🔄 Prevent Duplicate Event Processing
  ordering      - 📋 Message Ordering with FIFO Queues
  schema        - 🔄 Event Schema Evolution & Compatibility
  dlq           - ☠️  Dead Letter Queues for Failed Messages
  tracing       - 🔍 Distributed Tracing & Observability
  replay        - ⏮️  Event Replay from Historical Data
  largepayloads - 📦 Handle Large Payloads with S3
  filtering     - 🎯 Event Filtering with SNS Attributes
```

**Direct Example**: Run specific pattern
```bash
dotnet run idempotency
dotnet run largepayloads
dotnet run filtering
```

## 🎯 Real-World Patterns

### 1. 🔄 Idempotency Pattern
**Problem**: AWS guarantees *at-least-once* delivery, causing duplicate processing
**Solution**: Check-then-write pattern with idempotency store

```csharp
public async Task HandleAsync(OrderCreatedEvent order)
{
    // Check if we've already processed this event
    if (await _idempotencyStore.ExistsAsync(order.OrderId))
        return; // Duplicate event – skip

    // Process the event (e.g., charge payment)
    await _paymentService.ChargeAsync(order);
    
    // Mark as processed to prevent future duplicates
    await _idempotencyStore.MarkProcessedAsync(order.OrderId);
}
```

### 2. 📋 Message Ordering Pattern
**Problem**: Standard SQS doesn't guarantee order; FIFO breaks with parallel processing
**Solution**: FIFO queues with MessageGroupId per entity

```csharp
await _sqsClient.SendMessageAsync(new SendMessageRequest
{
    QueueUrl = FifoQueueUrl,
    MessageBody = JsonSerializer.Serialize(order),
    MessageGroupId = order.OrderId.ToString(), // Ensures per-order ordering
    MessageDeduplicationId = Guid.NewGuid().ToString()
});
```

### 3. 🔄 Schema Evolution Pattern
**Problem**: Event schemas evolve; old consumers break with new fields
**Solution**: Versioned events with backward compatibility

```csharp
// V1: Original schema
public record OrderCreatedEvent(Guid OrderId, decimal Total);

// V2: Evolved schema with optional field
public record OrderCreatedEventV2(Guid OrderId, decimal Total, string? CouponCode = null);
```

### 4. ☠️ Dead Letter Queue Pattern
**Problem**: Poison pill messages cause infinite retries
**Solution**: DLQ monitoring with quarantine process

```csharp
public async Task ProcessDeadLetterQueueAsync()
{
    var response = await _sqsClient.ReceiveMessageAsync(new ReceiveMessageRequest
    {
        QueueUrl = DlqUrl,
        MaxNumberOfMessages = 10,
        WaitTimeSeconds = 20 // Long polling
    });
    
    foreach (var message in response.Messages)
    {
        await LogPoisonPillMessageAsync(message);
        await _sqsClient.DeleteMessageAsync(DlqUrl, message.ReceiptHandle);
    }
}
```

### 5. 🔍 Distributed Tracing Pattern
**Problem**: Hard to trace requests across distributed services
**Solution**: Propagate trace IDs through message attributes

```csharp
var publishRequest = new PublishRequest
{
    TopicArn = TopicArn,
    Message = JsonSerializer.Serialize(order),
    MessageAttributes = new Dictionary<string, MessageAttributeValue>
    {
        ["TraceId"] = new() { DataType = "String", StringValue = traceId },
        ["ServiceName"] = new() { DataType = "String", StringValue = "OrderService" },
        ["Timestamp"] = new() { DataType = "String", StringValue = DateTimeOffset.UtcNow.ToString("O") }
    }
};
```

### 6. ⏮️ Event Replay Pattern
**Problem**: Need to reprocess historical events after bug fixes
**Solution**: Archive events to S3; replay with idempotency protection

```csharp
var publishRequest = new PublishRequest
{
    TopicArn = TopicArn,
    Message = archivedEvent.JsonPayload,
    MessageAttributes = new Dictionary<string, MessageAttributeValue>
    {
        ["ReplayedEvent"] = new() { DataType = "String", StringValue = "true" },
        ["OriginalTimestamp"] = new() { DataType = "String", StringValue = archivedEvent.Timestamp.ToString("O") }
    }
};
```

### 7. 📦 Large Payload Pattern (S3 Pointer)
**Problem**: Payloads exceed 256KB SNS/SQS limit
**Solution**: Store payload in S3; publish lightweight pointer

```csharp
if (payloadSize > 200000) // Use S3 for large payloads
{
    var s3Key = $"orders/{largeOrder.OrderId}.json";
    await _s3Client.PutObjectAsync(new PutObjectRequest
    {
        BucketName = BucketName,
        Key = s3Key,
        ContentBody = payloadJson
    });

    var pointer = new S3PayloadPointer(largeOrder.OrderId, "LargeOrder", BucketName, s3Key, largeOrder.Total);
    await _snsClient.PublishAsync(new PublishRequest
    {
        TopicArn = TopicArn,
        Message = JsonSerializer.Serialize(pointer)
    });
}
```

### 8. 🎯 Event Filtering Pattern
**Problem**: Consumers process irrelevant events, wasting resources
**Solution**: SNS message filtering with subscription attributes

```csharp
await _snsClient.PublishAsync(new PublishRequest
{
    TopicArn = TopicArn,
    Message = JsonSerializer.Serialize(order),
    MessageAttributes = new Dictionary<string, MessageAttributeValue>
    {
        ["CustomerTier"] = new() { DataType = "String", StringValue = customerTier },
        ["OrderValue"] = new() { DataType = "String", StringValue = orderValue },
        ["OrderAmount"] = new() { DataType = "Number", StringValue = order.Total.ToString("F2") }
    }
});
```

## 🏗️ AWS Infrastructure Setup

### Required AWS Resources

#### SNS Topics
```bash
# Standard topic for general events
aws sns create-topic --name orders --region us-east-1
```

#### SQS Queues
```bash
# Dead Letter Queue
aws sqs create-queue --queue-name orders-dlq --region us-east-1

# Standard Queue with DLQ
aws sqs create-queue --queue-name orders \
  --attributes '{
    "MessageRetentionPeriod": "1209600",
    "RedrivePolicy": "{\"deadLetterTargetArn\":\"arn:aws:sqs:us-east-1:123456789012:orders-dlq\",\"maxReceiveCount\":5}"
  }' --region us-east-1

# FIFO Queue
aws sqs create-queue --queue-name orders.fifo \
  --attributes '{
    "FifoQueue": "true",
    "ContentBasedDeduplication": "true"
  }' --region us-east-1
```

#### S3 Bucket
```bash
# Bucket for large payloads
aws s3 mb s3://orders-event-payloads --region us-east-1
aws s3api put-bucket-versioning --bucket orders-event-payloads --versioning-configuration Status=Enabled
```

### 🔐 IAM Permissions

Your AWS credentials need these permissions:
```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "sns:Publish",
        "sqs:SendMessage",
        "sqs:ReceiveMessage", 
        "sqs:DeleteMessage",
        "s3:GetObject",
        "s3:PutObject"
      ],
      "Resource": "*"
    }
  ]
}
```

## 💡 Key Learnings

### Production Gotchas
- **Idempotency is non-negotiable** - Build it from day 0
- **DLQ monitoring is production-critical** - Set up CloudWatch alarms
- **Schema evolution requires discipline** - Version events early
- **Observability can't be an afterthought** - Implement tracing in parallel

### Performance Tips
- Use **long polling** (20s) for SQS to reduce costs
- Enable **content-based deduplication** for FIFO queues
- **Batch** SQS operations when possible (up to 10 messages)
- **Archive** events to S3 for replay scenarios

### Cost Optimization
- **SNS message filtering** reduces unnecessary Lambda invocations
- **SQS FIFO** costs more but may be required for ordering
- **S3 storage** is cheaper than enlarging message limits
- **CloudWatch metrics** help identify optimization opportunities

## 🔄 Alternatives & Trade-offs

| Aspect | AWS SNS/SQS | Apache Kafka | Azure Service Bus |
|--------|-------------|--------------|-------------------|
| **Operational Overhead** | ✅ Minimal (managed) | ❌ High (self-managed) | ✅ Minimal (managed) |
| **Message Ordering** | ⚠️ FIFO queues only | ✅ Native per partition | ✅ Sessions/partitions |
| **Replay Capabilities** | ⚠️ Limited (DLQ only) | ✅ Native retention | ⚠️ Limited |
| **Cost Model** | 💰 Per request | 💰💰 Infrastructure | 💰 Per operation |
| **Ecosystem** | ✅ AWS-native | ✅ Platform agnostic | ✅ Azure-native |

### Framework Alternatives
- **MassTransit** - Simplifies .NET messaging but abstracts AWS features
- **NServiceBus** - Enterprise messaging framework with powerful patterns
- **Raw AWS SDK** - Maximum control and feature access (used in this POC)

## 🚨 Common Pitfalls

1. **Missing idempotency** → Duplicate processing, data corruption
2. **Unmonitored DLQs** → Silent data loss, hidden failures  
3. **No distributed tracing** → Impossible debugging, poor observability
4. **Ignoring message ordering** → Race conditions, inconsistent state
5. **Poor error handling** → Infinite retries, resource exhaustion
6. **No replay strategy** → Can't recover from failures or migrate data

## 🧪 Testing Strategy

### Unit Tests
- Mock AWS services using interfaces
- Test idempotency logic with in-memory stores
- Verify schema compatibility across versions

### Integration Tests  
- Use **LocalStack** for local AWS simulation
- Test end-to-end message flows
- Validate DLQ behavior with poison pills

### Load Tests
- Simulate high-throughput scenarios
- Test FIFO queue performance under load
- Validate cost assumptions with realistic volumes

## 📚 Additional Resources

### AWS Documentation
- [SNS Message Filtering](https://docs.aws.amazon.com/sns/latest/dg/sns-message-filtering.html)
- [SQS FIFO Queues](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/FIFO-queues.html)
- [X-Ray Distributed Tracing](https://docs.aws.amazon.com/xray/latest/devguide/aws-xray.html)

### .NET Integration
- [AWS SDK for .NET](https://aws.amazon.com/sdk-for-net/)
- [Microsoft.Extensions.DependencyInjection](https://docs.microsoft.com/en-us/dotnet/core/extensions/dependency-injection)
- [System.Text.Json](https://docs.microsoft.com/en-us/dotnet/api/system.text.json)

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-pattern`)
3. Commit your changes (`git commit -am 'Add amazing pattern'`)
4. Push to the branch (`git push origin feature/amazing-pattern`)
5. Open a Pull Request

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## ✍️ Author

**Your Name** - [Blog](your-blog-url) • [LinkedIn](your-linkedin) • [Twitter](your-twitter)

---

> 💬 **Have your own war stories?** Share them in the [discussions](https://github.com/your-org/event-driven-net-aws/discussions) so we can collectively harden our event-driven systems.

**⭐ Star this repo** if it helped you build more resilient event-driven systems!