using Amazon.S3;
using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using Amazon.SQS;
using Amazon.StepFunctions;
using EventDriven.Examples.DeadLetterQueue;
using EventDriven.Examples.EventFiltering;
using EventDriven.Examples.EventReplay;
using EventDriven.Examples.Idempotency;
using EventDriven.Examples.LargePayloads;
using EventDriven.Examples.Ordering;
using EventDriven.Examples.SchemaEvolution;
using EventDriven.Examples.Tracing;
using EventDriven.Examples.Configuration;
using EventDriven.Shared.Models;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace EventDriven.Examples;

class Program
{
    private static AwsConfiguration _awsConfig = null!;
    private static IServiceProvider _serviceProvider = null!;

    static async Task Main(string[] args)
    {
        Console.WriteLine("Event-Driven Architecture Examples");
        Console.WriteLine("==================================");
        Console.WriteLine("This POC demonstrates common event-driven patterns and their solutions.");
        Console.WriteLine();

        // Setup configuration and services
        SetupConfiguration();
        SetupServices();

        if (args.Length == 0)
        {
            while (true)
            {
                ShowUsage();
                Console.Write("\nEnter example name (or 'exit' to quit): ");
                var input = Console.ReadLine()?.ToLower();

                if (input == "exit" || string.IsNullOrEmpty(input))
                    break;

                // Process the input as if it was a command line argument
                args = new[] { input };
                var example1 = args[0].ToLower();
                await RunExample(example1);
            }
        }

        var example = args[0].ToLower();

        await RunExample(example);

        Console.WriteLine("\nExample completed. Press any key to exit...");
        Console.ReadKey();
    }

    private static async Task RunExample(string example)
    {
        try
        {
            switch (example)
            {
                case "idempotency":
                    await RunIdempotencyExample();
                    break;
                case "ordering":
                    await RunOrderingExample();
                    break;
                case "schema":
                    await RunSchemaEvolutionExample();
                    break;
                case "dlq":
                    await RunDeadLetterQueueExample();
                    break;
                case "tracing":
                    await RunTracingExample();
                    break;
                case "replay":
                    await RunEventReplayExample();
                    break;
                case "largepayloads":
                    await RunLargePayloadsExample();
                    break;
                case "filtering":
                    await RunEventFilteringExample();
                    break;
                default:
                    Console.WriteLine($"Unknown example: {example}");
                    ShowUsage();
                    break;
            }
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Error running example: {ex.Message}");
        }
    }

    private static void SetupConfiguration()
    {
        var configuration = new ConfigurationBuilder()
            .SetBasePath(Directory.GetCurrentDirectory())
            .AddJsonFile("appsettings.json", optional: false, reloadOnChange: true)
            .Build();

        _awsConfig = new AwsConfiguration();
        configuration.GetSection("AWS").Bind(_awsConfig);

        Console.WriteLine($"📍 AWS Region: {_awsConfig.Region}");
        Console.WriteLine($"📢 SNS Topic: {_awsConfig.SNS.OrdersTopicArn}");
        Console.WriteLine($"📬 SQS Queue: {_awsConfig.SQS.OrdersQueueUrl}");
        Console.WriteLine();
    }

    private static void SetupServices()
    {
        var services = new ServiceCollection();
        
        // AWS services with region configuration
        var region = Amazon.RegionEndpoint.GetBySystemName(_awsConfig.Region);
        
        services.AddSingleton<IAmazonSQS>(provider => new AmazonSQSClient(region));
        services.AddSingleton<IAmazonSimpleNotificationService>(provider => new AmazonSimpleNotificationServiceClient(region));
        services.AddSingleton<IAmazonS3>(provider => new AmazonS3Client(region));
        
        // Configuration
        services.AddSingleton(_awsConfig);
        
        // Application services
        services.AddTransient<DeadLetterQueueHandler>();
        services.AddTransient<FifoQueueSender>();
        services.AddTransient<TracingPublisher>();
        services.AddTransient<LargePayloadHandler>();
        services.AddTransient<EventFilteringPublisher>();
        
        // Event archive and replay service
        services.AddSingleton<MockEventArchive>();
        services.AddTransient<EventReplayService>(provider => 
            new EventReplayService(
                provider.GetRequiredService<IAmazonSimpleNotificationService>(),
                provider.GetRequiredService<MockEventArchive>(),
                provider.GetRequiredService<AwsConfiguration>()));

        _serviceProvider = services.BuildServiceProvider();
    }

    static void ShowUsage()
    {
        Console.WriteLine("Usage: dotnet run <example>");
        Console.WriteLine();
        Console.WriteLine("📚 Available Examples:");
        Console.WriteLine("  idempotency   - 🔄 Prevent Duplicate Event Processing");
        Console.WriteLine("  ordering      - 📋 Message Ordering with FIFO Queues");
        Console.WriteLine("  schema        - 🔄 Event Schema Evolution & Compatibility");
        Console.WriteLine("  dlq           - ☠️  Dead Letter Queues for Failed Messages");
        Console.WriteLine("  tracing       - 🔍 Distributed Tracing & Observability");
        Console.WriteLine("  replay        - ⏮️  Event Replay from Historical Data");
        Console.WriteLine("  largepayloads - 📦 Handle Large Payloads with S3");
        Console.WriteLine("  filtering     - 🎯 Event Filtering with SNS Attributes");
        Console.WriteLine();
        Console.WriteLine("💡 Each example demonstrates a real-world problem and its solution.");
    }

    static async Task RunIdempotencyExample()
    {
        Console.WriteLine("🔄 === IDEMPOTENCY PATTERN ===");
        Console.WriteLine("Problem: Duplicate events can cause repeated processing (e.g., double charges)");
        Console.WriteLine("Solution: Use an idempotency store to track processed events");
        Console.WriteLine();
        
        // Simple, focused example - no DI complexity
        var idempotencyStore = new MockIdempotencyStore();
        var paymentService = new MockPaymentService();
        var handler = new IdempotencyHandler(idempotencyStore, paymentService);

        var order = new OrderCreatedEvent(Guid.NewGuid(), 99.99m);
        
        Console.WriteLine("🟢 Processing order for the FIRST time:");
        await handler.HandleAsync(order);
        
        Console.WriteLine();
        Console.WriteLine("🟡 Processing the SAME order again (should be skipped):");
        await handler.HandleAsync(order);
        
        Console.WriteLine();
        Console.WriteLine("✅ Result: Second processing was prevented - no duplicate charge!");
    }

    static async Task RunOrderingExample()
    {
        Console.WriteLine("📋 === MESSAGE ORDERING PATTERN ===");
        Console.WriteLine("Problem: Standard queues don't guarantee message order");
        Console.WriteLine("Solution: Use FIFO queues with message group IDs");
        Console.WriteLine();
        
        Console.WriteLine("⚠️  Note: Requires AWS FIFO queue setup for full demonstration");
        Console.WriteLine($"Prerequisites: Create FIFO queue '{_awsConfig.SQS.OrdersFifoQueueUrl}'");
        Console.WriteLine();
        
        var sender = _serviceProvider.GetRequiredService<FifoQueueSender>();
        
        try
        {
            var order = new OrderCreatedEvent(Guid.NewGuid(), 149.99m);
            
            Console.WriteLine("📤 Sending order to FIFO queue...");
            await sender.SendOrderEventAsync(order);
            
            Console.WriteLine("📥 Processing messages in guaranteed order...");
            await sender.ProcessOrdersFromFifoQueueAsync();
        }
        catch (Exception ex)
        {
            Console.WriteLine($"❌ AWS setup needed: {ex.Message}");
            Console.WriteLine("💡 This example shows the code pattern - actual AWS queue needed for execution");
        }
    }

    static async Task RunSchemaEvolutionExample()
    {
        Console.WriteLine("🔄 === SCHEMA EVOLUTION PATTERN ===");
        Console.WriteLine("Problem: Event schemas change over time, breaking old consumers");
        Console.WriteLine("Solution: Version-aware processing that handles old and new schemas");
        Console.WriteLine();
        
        var schemaEvolution = new EventSchemaEvolution();
        var versionCreator = new EventVersionCreator();
        
        var orderId = Guid.NewGuid();
        
        Console.WriteLine("🟢 Processing V1 event (original schema):");
        var v1Event = versionCreator.CreateV1OrderEvent(orderId, 199.99m);
        await schemaEvolution.ProcessVersionedOrderEventAsync(v1Event);
        
        Console.WriteLine();
        Console.WriteLine("🟢 Processing V2 event (evolved schema with coupon):");
        var v2Event = versionCreator.CreateV2OrderEvent(orderId, 199.99m, "SAVE20");
        await schemaEvolution.ProcessVersionedOrderEventAsync(v2Event);
        
        Console.WriteLine();
        Console.WriteLine("✅ Both versions processed successfully - backward compatibility maintained!");
    }

    static async Task RunDeadLetterQueueExample()
    {
        Console.WriteLine("☠️ === DEAD LETTER QUEUE PATTERN ===");
        Console.WriteLine("Problem: Some messages consistently fail processing and block the queue");
        Console.WriteLine("Solution: Move failed messages to DLQ for separate analysis/reprocessing");
        Console.WriteLine();
        
        Console.WriteLine("⚠️  Note: Requires AWS DLQ setup for full demonstration");
        Console.WriteLine($"Prerequisites: Create main queue '{_awsConfig.SQS.OrdersQueueUrl}' and DLQ '{_awsConfig.SQS.OrdersDeadLetterQueueUrl}'");
        Console.WriteLine();
        
        try
        {
            var dlqHandler = _serviceProvider.GetRequiredService<DeadLetterQueueHandler>();
            
            Console.WriteLine("📤 Processing main queue (simulating failures)...");
            await dlqHandler.ProcessMainQueueAsync();
            
            Console.WriteLine("☠️ Processing dead letter queue (analyzing failures)...");
            await dlqHandler.ProcessDeadLetterQueueAsync();
        }
        catch (Exception ex)
        {
            Console.WriteLine($"❌ AWS setup needed: {ex.Message}");
            Console.WriteLine("💡 This shows the pattern - actual AWS DLQ setup needed for execution");
        }
    }

    static async Task RunTracingExample()
    {
        Console.WriteLine("🔍 === DISTRIBUTED TRACING PATTERN ===");
        Console.WriteLine("Problem: Hard to trace requests across distributed event-driven systems");
        Console.WriteLine("Solution: Propagate trace IDs through message attributes");
        Console.WriteLine();
        
        Console.WriteLine("⚠️  Note: Requires AWS SNS for full demonstration");
        Console.WriteLine($"Prerequisites: Create SNS topic '{_awsConfig.SNS.OrdersTopicArn}'");
        Console.WriteLine();
        
        try
        {
            var publisher = _serviceProvider.GetRequiredService<TracingPublisher>();
            var consumer = new TracingConsumer();
            
            var order = new OrderCreatedEvent(Guid.NewGuid(), 399.99m);
            var traceId = TracingUtilities.GenerateXRayTraceId();
            
            Console.WriteLine($"📤 Publishing order with trace ID: {traceId}");
            await publisher.PublishOrderWithTracingAsync(order, traceId);
            
            // Simulate message processing with trace context
            var messageAttributes = new Dictionary<string, MessageAttributeValue>
            {
                ["TraceId"] = new() { StringValue = traceId },
                ["ServiceName"] = new() { StringValue = "OrderService" },
                ["Timestamp"] = new() { StringValue = DateTime.UtcNow.ToString("O") }
            };
            
            Console.WriteLine("📥 Processing message with trace context...");
            await consumer.ProcessMessageWithTracingAsync(
                System.Text.Json.JsonSerializer.Serialize(order), 
                messageAttributes);
                
            Console.WriteLine($"✅ Request traced end-to-end with ID: {traceId}");
        }
        catch (Exception ex)
        {
            Console.WriteLine($"❌ AWS setup needed: {ex.Message}");
            Console.WriteLine("💡 This demonstrates tracing pattern - actual AWS SNS needed for execution");
        }
    }

    static async Task RunEventReplayExample()
    {
        Console.WriteLine("⏮️ === EVENT REPLAY PATTERN ===");
        Console.WriteLine("Problem: Need to rebuild state after system failures or for testing");
        Console.WriteLine("Solution: Store events in archive and replay them chronologically");
        Console.WriteLine();
        
        Console.WriteLine("⚠️  Note: Uses mock archive - real implementation would use database/S3");
        Console.WriteLine($"Prerequisites: Create SNS topic '{_awsConfig.SNS.OrdersTopicArn}' for republishing");
        Console.WriteLine();
        
        try
        {
            var replayService = _serviceProvider.GetRequiredService<EventReplayService>();
            
            var startTime = DateTime.UtcNow.AddDays(-7);
            var endTime = DateTime.UtcNow;
            
            Console.WriteLine($"📦 Replaying events from {startTime:yyyy-MM-dd} to {endTime:yyyy-MM-dd}...");
            await replayService.ReplayEventsAsync(startTime, endTime);
            
            Console.WriteLine("✅ Event replay completed - system state can be rebuilt!");
        }
        catch (Exception ex)
        {
            Console.WriteLine($"❌ AWS setup needed: {ex.Message}");
            Console.WriteLine("💡 This shows replay pattern - actual AWS SNS needed for republishing");
        }
    }

    static async Task RunLargePayloadsExample()
    {
        Console.WriteLine("📦 === LARGE PAYLOAD PATTERN (S3 Pointer) ===");
        Console.WriteLine("Problem: Event payloads exceed SQS/SNS size limits (256KB)");
        Console.WriteLine("Solution: Store large payload in S3, send pointer in message");
        Console.WriteLine();

        Console.WriteLine("⚠️  Note: Requires AWS S3 bucket and SNS topic");
        Console.WriteLine($"Prerequisites: Create S3 bucket '{_awsConfig.S3.EventPayloadsBucketName}' and SNS topic");
        Console.WriteLine();

        try
        {
            var handler = _serviceProvider.GetRequiredService<LargePayloadHandler>();

            var largeOrder = new LargeOrderCreatedEvent(
                Guid.NewGuid(),
                999.99m,
                Enumerable.Range(1, 100).Select(i => $"Product-{i}").ToList()
            );

            Console.WriteLine($"📤 Publishing large order with {largeOrder.Items.Count} items...");
            Console.WriteLine("🗂️  Large payload will be stored in S3, pointer sent via SNS");
            await handler.PublishLargeOrderAsync(largeOrder);
            
            Console.WriteLine("✅ Large payload handled efficiently using S3 pointer pattern!");
        }
        catch (Exception ex)
        {
            Console.WriteLine($"❌ AWS setup needed: {ex.Message}");
            Console.WriteLine("💡 This demonstrates S3 pointer pattern - actual AWS resources needed");
        }
    }

    static async Task RunEventFilteringExample()
    {
        Console.WriteLine("🎯 === EVENT FILTERING PATTERN ===");
        Console.WriteLine("Problem: Consumers receive all events, even irrelevant ones");
        Console.WriteLine("Solution: Use SNS message attributes for subscriber filtering");
        Console.WriteLine();

        Console.WriteLine("⚠️  Note: Requires AWS SNS topic with subscription filters");
        Console.WriteLine($"Prerequisites: Create SNS topic '{_awsConfig.SNS.OrdersTopicArn}' with filtered subscriptions");
        Console.WriteLine();

        try
        {
            var publisher = _serviceProvider.GetRequiredService<EventFilteringPublisher>();

            var highValueOrder = new OrderCreatedEvent(Guid.NewGuid(), 1500.00m);
            var lowValueOrder = new OrderCreatedEvent(Guid.NewGuid(), 25.00m);

            Console.WriteLine("📤 Publishing high-value order (Premium tier):");
            await publisher.PublishOrderWithAttributesAsync(highValueOrder, "Premium");
            
            Console.WriteLine("📤 Publishing low-value order (Standard tier):");
            await publisher.PublishOrderWithAttributesAsync(lowValueOrder, "Standard");
            
            Console.WriteLine("✅ Events published with filtering attributes - subscribers get only relevant events!");
        }
        catch (Exception ex)
        {
            Console.WriteLine($"❌ AWS setup needed: {ex.Message}");
            Console.WriteLine("💡 This shows filtering pattern - actual AWS SNS needed for demonstration");
        }
    }
}