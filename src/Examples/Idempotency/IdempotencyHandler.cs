/// <summary>
/// Demonstrates idempotency handling in event-driven architecture to prevent duplicate event processing.
/// This corresponds to Blog Section 1: "Duplicate Event Processing & Idempotency"
/// 
/// Shows how to use an idempotency store to track processed events and avoid processing duplicates,
/// which is crucial when dealing with at-least-once delivery guarantees in messaging systems.
/// </summary>
using EventDriven.Shared.Models;
using EventDriven.Shared.Interfaces;

namespace EventDriven.Examples.Idempotency;

public class IdempotencyHandler
{
    private readonly IIdempotencyStore _idempotencyStore;
    private readonly IPaymentService _paymentService;

    public IdempotencyHandler(IIdempotencyStore idempotencyStore, IPaymentService paymentService)
    {
        _idempotencyStore = idempotencyStore;
        _paymentService = paymentService;
    }

    /// <summary>
    /// Handles order created events with idempotency protection
    /// </summary>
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
}

/// <summary>
/// Mock implementation of idempotency store for demonstration
/// </summary>
public class MockIdempotencyStore : IIdempotencyStore
{
    private readonly HashSet<Guid> _processedEvents = new();

    public Task<bool> ExistsAsync(Guid orderId)
    {
        return Task.FromResult(_processedEvents.Contains(orderId));
    }

    public Task MarkProcessedAsync(Guid orderId)
    {
        _processedEvents.Add(orderId);
        return Task.CompletedTask;
    }
}

/// <summary>
/// Mock payment service for demonstration
/// </summary>
public class MockPaymentService : IPaymentService
{
    public Task ChargeAsync(object order)
    {
        Console.WriteLine($"Processing payment for order: {order}");
        return Task.CompletedTask;
    }
}