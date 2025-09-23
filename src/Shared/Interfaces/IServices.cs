/// <summary>
/// Shared interfaces for services used across the event-driven architecture examples.
/// These interfaces define contracts for idempotency, payment processing, and event archival.
/// </summary>
namespace EventDriven.Shared.Interfaces;

/// <summary>
/// Interface for idempotency store to prevent duplicate event processing
/// </summary>
public interface IIdempotencyStore
{
    Task<bool> ExistsAsync(Guid orderId);
    Task MarkProcessedAsync(Guid orderId);
}

/// <summary>
/// Interface for payment processing service
/// </summary>
public interface IPaymentService
{
    Task ChargeAsync(object order);
}

/// <summary>
/// Interface for event archive service used in replay scenarios
/// </summary>
public interface IEventArchive
{
    Task<IEnumerable<object>> LoadAsync();
}