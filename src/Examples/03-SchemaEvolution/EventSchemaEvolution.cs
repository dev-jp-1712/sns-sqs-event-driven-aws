/// <summary>
/// Demonstrates event schema evolution and backward compatibility handling.
/// This corresponds to Blog Section 3: "Event Schema Evolution & Backward Compatibility"
/// 
/// Shows how to handle different versions of the same event type gracefully,
/// allowing systems to evolve while maintaining compatibility with older event versions.
/// </summary>
using System.Text.Json;
using EventDriven.Shared.Models;

namespace EventDriven.Examples.SchemaEvolution;

public class EventSchemaEvolution
{
    /// <summary>
    /// Processes order events with version-aware handling
    /// </summary>
    public async Task ProcessVersionedOrderEventAsync(string messageBody)
    {
        // Parse the message to determine version
        var messageJson = JsonDocument.Parse(messageBody);
        var version = messageJson.RootElement.GetProperty("Version").GetString();

        switch (version)
        {
            case "v1":
                await ProcessV1EventAsync(messageBody);
                break;
            case "v2":
                await ProcessV2EventAsync(messageBody);
                break;
            default:
                throw new NotSupportedException($"Event version {version} is not supported");
        }
    }

    /// <summary>
    /// Processes V1 events by mapping them to V2 format
    /// </summary>
    private async Task ProcessV1EventAsync(string messageBody)
    {
        // Deserialize V1 event
        var v1Event = JsonSerializer.Deserialize<OrderCreatedEvent>(messageBody);
        
        // Map to V2 format (no coupon code in V1)
        var v2Event = new OrderCreatedEventV2(v1Event!.OrderId, v1Event.Total, CouponCode: null);
        
        // Process as V2
        await ProcessOrderV2Async(v2Event);
    }

    /// <summary>
    /// Processes V2 events directly
    /// </summary>
    private async Task ProcessV2EventAsync(string messageBody)
    {
        var v2Event = JsonSerializer.Deserialize<OrderCreatedEventV2>(messageBody);
        await ProcessOrderV2Async(v2Event!);
    }

    /// <summary>
    /// Common processing logic for V2 events
    /// </summary>
    private async Task ProcessOrderV2Async(OrderCreatedEventV2 order)
    {
        Console.WriteLine($"Processing Order {order.OrderId} with total {order.Total}");
        
        if (!string.IsNullOrEmpty(order.CouponCode))
        {
            Console.WriteLine($"Applying coupon: {order.CouponCode}");
            // Apply coupon logic here
        }

        // Simulate async processing
        await Task.Delay(100);
    }
}

/// <summary>
/// Demonstrates creating versioned events
/// </summary>
public class EventVersionCreator
{
    /// <summary>
    /// Creates a V1 order event
    /// </summary>
    public string CreateV1OrderEvent(Guid orderId, decimal total)
    {
        var orderEvent = new VersionedOrderEvent(orderId, total, null, "v1");
        return JsonSerializer.Serialize(orderEvent);
    }

    /// <summary>
    /// Creates a V2 order event with coupon support
    /// </summary>
    public string CreateV2OrderEvent(Guid orderId, decimal total, string? couponCode = null)
    {
        var orderEvent = new VersionedOrderEvent(orderId, total, couponCode, "v2");
        return JsonSerializer.Serialize(orderEvent);
    }
}