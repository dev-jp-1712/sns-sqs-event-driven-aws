/// <summary>
/// Demonstrates event replay and recovery from historical data.
/// This corresponds to Blog Section 7: "Event Replay & Recovery from Historical Data"
/// 
/// Shows how to replay events from an archive for system recovery, data migration,
/// or testing scenarios, which is crucial for event-sourced systems.
/// 
/// Prerequisites: Create SNS topic "orders" in AWS Console
/// </summary>
using System.Text.Json;
using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using EventDriven.Shared.Models;
using EventDriven.Shared.Interfaces;
using EventDriven.Examples.Configuration;

namespace EventDriven.Examples.EventReplay;

public class EventReplayService
{
    private readonly IAmazonSimpleNotificationService _snsClient;
    private readonly IEventArchive _eventArchive;
    private readonly AwsConfiguration _awsConfig;

    public EventReplayService(
        IAmazonSimpleNotificationService snsClient,
        IEventArchive eventArchive,
        AwsConfiguration awsConfig)
    {
        _snsClient = snsClient;
        _eventArchive = eventArchive;
        _awsConfig = awsConfig;
    }

    /// <summary>
    /// Replays all archived events within a specific time range
    /// </summary>
    public async Task ReplayEventsAsync(DateTime startTime, DateTime endTime)
    {
        Console.WriteLine($"Starting event replay from {startTime} to {endTime}");

        var archivedEvents = await _eventArchive.LoadAsync();
        var eventsToReplay = archivedEvents
            .Cast<ArchivedEvent>()
            .Where(e => e.Timestamp >= startTime && e.Timestamp <= endTime)
            .OrderBy(e => e.Timestamp);

        var replayedCount = 0;

        foreach (var archivedEvent in eventsToReplay)
        {
            await ReplayEventAsync(archivedEvent);
            replayedCount++;

            // Add a small delay to avoid overwhelming the system
            await Task.Delay(10);
        }

        Console.WriteLine($"Replay completed. {replayedCount} events replayed.");
    }

    /// <summary>
    /// Replays a specific archived event
    /// </summary>
    private async Task ReplayEventAsync(ArchivedEvent archivedEvent)
    {
        var publishRequest = new PublishRequest
        {
            TopicArn = _awsConfig.SNS.OrdersTopicArn,
            Message = archivedEvent.JsonPayload,
            MessageAttributes = new Dictionary<string, MessageAttributeValue>
            {
                ["EventType"] = new() { DataType = "String", StringValue = archivedEvent.EventType },
                ["ReplayedEvent"] = new() { DataType = "String", StringValue = "true" },
                ["OriginalTimestamp"] = new() { DataType = "String", StringValue = archivedEvent.Timestamp.ToString("O") },
                ["ReplayTimestamp"] = new() { DataType = "String", StringValue = DateTime.UtcNow.ToString("O") }
            }
        };

        await _snsClient.PublishAsync(publishRequest);
        Console.WriteLine($"Replayed event {archivedEvent.EventId} of type {archivedEvent.EventType}");
    }

    /// <summary>
    /// Replays events for a specific entity (e.g., specific order)
    /// </summary>
    public async Task ReplayEventsForEntityAsync(Guid entityId, string entityType = "Order")
    {
        Console.WriteLine($"Starting event replay for {entityType} {entityId}");

        var archivedEvents = await _eventArchive.LoadAsync();
        var entityEvents = archivedEvents
            .Cast<ArchivedEvent>()
            .Where(e => ExtractEntityId(e.JsonPayload) == entityId)
            .OrderBy(e => e.Timestamp);

        foreach (var archivedEvent in entityEvents)
        {
            await ReplayEventAsync(archivedEvent);
        }

        Console.WriteLine($"Replay completed for {entityType} {entityId}");
    }

    /// <summary>
    /// Extracts entity ID from event payload (simplified implementation)
    /// </summary>
    private Guid ExtractEntityId(string jsonPayload)
    {
        try
        {
            var jsonDoc = JsonDocument.Parse(jsonPayload);
            if (jsonDoc.RootElement.TryGetProperty("OrderId", out var orderIdProperty))
            {
                return Guid.Parse(orderIdProperty.GetString()!);
            }
        }
        catch
        {
            // Log parsing errors in real implementation
        }

        return Guid.Empty;
    }
}

/// <summary>
/// Mock implementation of event archive for demonstration
/// </summary>
public class MockEventArchive : IEventArchive
{
    private readonly List<ArchivedEvent> _archivedEvents;

    public MockEventArchive()
    {
        // Create some sample archived events
        _archivedEvents = new List<ArchivedEvent>
        {
            new(Guid.NewGuid(), "OrderCreatedEvent",
                JsonSerializer.Serialize(new OrderCreatedEvent(Guid.NewGuid(), 100.00m)),
                DateTime.UtcNow.AddDays(-7)),
            new(Guid.NewGuid(), "OrderCreatedEvent",
                JsonSerializer.Serialize(new OrderCreatedEvent(Guid.NewGuid(), 250.00m)),
                DateTime.UtcNow.AddDays(-6)),
            new(Guid.NewGuid(), "OrderCreatedEvent",
                JsonSerializer.Serialize(new OrderCreatedEvent(Guid.NewGuid(), 75.50m)),
                DateTime.UtcNow.AddDays(-5))
        };
    }

    public Task<IEnumerable<object>> LoadAsync()
    {
        return Task.FromResult(_archivedEvents.Cast<object>());
    }

    public void AddEvent(ArchivedEvent archivedEvent)
    {
        _archivedEvents.Add(archivedEvent);
    }
}