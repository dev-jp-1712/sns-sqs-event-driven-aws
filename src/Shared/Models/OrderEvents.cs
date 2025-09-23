/// <summary>
/// Shared models for Order events used across the event-driven architecture examples.
/// These models represent the different versions of Order events to demonstrate schema evolution.
/// </summary>
namespace EventDriven.Shared.Models;

/// <summary>
/// Version 1 of the OrderCreatedEvent - the original schema
/// </summary>
public record OrderCreatedEvent(Guid OrderId, decimal Total);

/// <summary>
/// Version 2 of the OrderCreatedEvent - evolved schema with optional CouponCode
/// </summary>
public record OrderCreatedEventV2(Guid OrderId, decimal Total, string? CouponCode = null);

/// <summary>
/// Base event interface for versioning support
/// </summary>
public interface IVersionedEvent
{
    string Version { get; }
}

/// <summary>
/// Versioned order event for schema evolution examples
/// </summary>
public record VersionedOrderEvent(
    Guid OrderId, 
    decimal Total, 
    string? CouponCode, 
    string Version) : IVersionedEvent;

/// <summary>
/// Archived event structure for event replay scenarios
/// </summary>
public record ArchivedEvent(
    Guid EventId,
    string EventType,
    string JsonPayload,
    DateTime Timestamp);

/// <summary>
/// Large order event with item list - demonstrates payloads that exceed SNS size limits
/// </summary>
public record LargeOrderCreatedEvent(Guid OrderId, decimal Total, List<string> Items);

/// <summary>
/// S3 pointer message containing reference to large payload stored in S3 bucket
/// </summary>
public record S3PayloadPointer(Guid OrderId, string EventType, string BucketName, string S3Key, decimal Total);
