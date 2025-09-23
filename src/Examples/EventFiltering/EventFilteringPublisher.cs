/// <summary>
/// Demonstrates event filtering using SNS message attributes.
/// Blog Section 8: "Filtering Events with SNS Attributes"
/// </summary>
using System.Text.Json;
using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using EventDriven.Shared.Models;
using EventDriven.Examples.Configuration;

namespace EventDriven.Examples.EventFiltering;

public class EventFilteringPublisher
{
    private readonly IAmazonSimpleNotificationService _snsClient;
    private readonly AwsConfiguration _awsConfig;

    public EventFilteringPublisher(IAmazonSimpleNotificationService snsClient, AwsConfiguration awsConfig)
    {
        _snsClient = snsClient;
        _awsConfig = awsConfig;
    }

    public async Task PublishOrderWithAttributesAsync(OrderCreatedEvent order, string customerTier)
    {
        var orderValue = order.Total switch
        {
            < 100 => "Low",
            < 500 => "Medium",
            _ => "High"
        };

        await _snsClient.PublishAsync(new PublishRequest
        {
            TopicArn = _awsConfig.SNS.OrdersTopicArn,
            Message = JsonSerializer.Serialize(order),
            MessageAttributes = new Dictionary<string, MessageAttributeValue>
            {
                ["CustomerTier"] = new() { DataType = "String", StringValue = customerTier },
                ["OrderValue"] = new() { DataType = "String", StringValue = orderValue },
                ["OrderAmount"] = new() { DataType = "Number", StringValue = order.Total.ToString("F2") }
            }
        });

        Console.WriteLine($"Published order {order.OrderId} - Tier: {customerTier}, Value: {orderValue}, Amount: ${order.Total:F2}");
    }
}

public class FilteredEventConsumer
{
    public async Task ProcessHighValueOrderAsync(string messageBody)
    {
        var order = JsonSerializer.Deserialize<OrderCreatedEvent>(messageBody);
        Console.WriteLine($"[HIGH-VALUE] Processing premium order {order!.OrderId} - ${order.Total:F2}");
        await Task.Delay(100);
    }

    public async Task ProcessRegionalOrderAsync(string messageBody)
    {
        var order = JsonSerializer.Deserialize<OrderCreatedEvent>(messageBody);
        Console.WriteLine($"[REGIONAL] Processing order {order!.OrderId} for specific region");
        await Task.Delay(100);
    }
}