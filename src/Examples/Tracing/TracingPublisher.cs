/// <summary>
/// Demonstrates distributed tracing and observability in event-driven architecture.
/// This corresponds to Blog Section 6: "Monitoring, Tracing & Observability Gaps"
/// 
/// Shows how to attach trace IDs to messages for end-to-end tracing across services,
/// enabling better debugging and performance monitoring in distributed systems.
/// 
/// Prerequisites: Create SNS topic "orders" in AWS Console
/// </summary>
using System.Text.Json;
using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using EventDriven.Shared.Models;
using EventDriven.Examples.Configuration;

namespace EventDriven.Examples.Tracing;

public class TracingPublisher
{
    private readonly IAmazonSimpleNotificationService _snsClient;
    private readonly AwsConfiguration _awsConfig;

    public TracingPublisher(IAmazonSimpleNotificationService snsClient, AwsConfiguration awsConfig)
    {
        _snsClient = snsClient;
        _awsConfig = awsConfig;
    }

    /// <summary>
    /// Publishes an order event with tracing information attached
    /// </summary>
    public async Task PublishOrderWithTracingAsync(OrderCreatedEvent order, string? traceId = null)
    {
        // Generate trace ID if not provided
        traceId ??= TracingUtilities.GenerateXRayTraceId();

        var publishRequest = new PublishRequest
        {
            TopicArn = _awsConfig.SNS.OrdersTopicArn,
            Message = JsonSerializer.Serialize(order),
            MessageAttributes = new Dictionary<string, MessageAttributeValue>
            {
                ["TraceId"] = new MessageAttributeValue
                {
                    DataType = "String",
                    StringValue = traceId
                },
                ["ServiceName"] = new MessageAttributeValue
                {
                    DataType = "String", 
                    StringValue = "OrderService"
                },
                ["Timestamp"] = new MessageAttributeValue
                {
                    DataType = "String",
                    StringValue = DateTimeOffset.UtcNow.ToString("O")
                }
            }
        };

        Console.WriteLine($"Publishing order {order.OrderId} with trace ID: {traceId}");
        
        var response = await _snsClient.PublishAsync(publishRequest);
        
        Console.WriteLine($"Message published with ID: {response.MessageId}");
    }
}

/// <summary>
/// Demonstrates consuming messages with tracing information
/// </summary>
public class TracingConsumer
{
    /// <summary>
    /// Processes a message and extracts tracing information
    /// </summary>
    public async Task ProcessMessageWithTracingAsync(string messageBody, Dictionary<string, MessageAttributeValue> messageAttributes)
    {
        // Extract trace ID from message attributes
        var traceId = messageAttributes.GetValueOrDefault("TraceId")?.StringValue ?? "unknown";
        var serviceName = messageAttributes.GetValueOrDefault("ServiceName")?.StringValue ?? "unknown";
        var timestamp = messageAttributes.GetValueOrDefault("Timestamp")?.StringValue ?? "unknown";

        Console.WriteLine($"Processing message with Trace ID: {traceId}, from Service: {serviceName}, at: {timestamp}");

        // Deserialize the order
        var order = JsonSerializer.Deserialize<OrderCreatedEvent>(messageBody);
        
        // Process the order with tracing context
        await ProcessOrderAsync(order!, traceId);
    }

    /// <summary>
    /// Processes the order with tracing context
    /// </summary>
    private async Task ProcessOrderAsync(OrderCreatedEvent order, string traceId)
    {
        // In a real scenario, you would use a tracing library like OpenTelemetry
        // to create spans and track the processing across services
        
        using var activity = System.Diagnostics.Activity.Current;
        activity?.SetTag("trace.id", traceId);
        activity?.SetTag("order.id", order.OrderId.ToString());
        activity?.SetTag("order.total", order.Total.ToString());

        Console.WriteLine($"[{traceId}] Starting order processing for {order.OrderId}");
        
        // Simulate processing time
        await Task.Delay(500);
        
        Console.WriteLine($"[{traceId}] Completed order processing for {order.OrderId}");
    }
}

/// <summary>
/// Utility class for tracing operations
/// </summary>
public static class TracingUtilities
{
    /// <summary>
    /// Creates a new trace ID in the format used by AWS X-Ray
    /// </summary>
    public static string GenerateXRayTraceId()
    {
        var timestamp = DateTimeOffset.UtcNow.ToUnixTimeSeconds().ToString("x");
        var randomPart = Guid.NewGuid().ToString("N")[..24];
        return $"1-{timestamp}-{randomPart}";
    }

    /// <summary>
    /// Extracts trace ID from current context (placeholder for real implementation)
    /// </summary>
    public static string? GetCurrentTraceId()
    {
        // In a real scenario, this would extract the trace ID from the current context
        // using libraries like OpenTelemetry or AWS X-Ray SDK
        return System.Diagnostics.Activity.Current?.TraceId.ToString();
    }
}