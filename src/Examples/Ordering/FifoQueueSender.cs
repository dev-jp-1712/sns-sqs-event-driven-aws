/// <summary>
/// Demonstrates FIFO queue usage to handle ordering issues under high concurrency.
/// This corresponds to Blog Section 2: "Ordering Issues Under High Concurrency"
/// 
/// Shows how to use Amazon SQS FIFO queues with MessageGroupId to ensure that messages
/// related to the same entity (e.g., same order) are processed in order.
/// 
/// Prerequisites: Create a FIFO queue named "orders.fifo" in AWS Console
/// </summary>
using System.Text.Json;
using Amazon.SQS;
using Amazon.SQS.Model;
using EventDriven.Shared.Models;
using EventDriven.Examples.Configuration;

namespace EventDriven.Examples.Ordering;

public class FifoQueueSender
{
    private readonly IAmazonSQS _sqsClient;
    private readonly AwsConfiguration _awsConfig;

    public FifoQueueSender(IAmazonSQS sqsClient, AwsConfiguration awsConfig)
    {
        _sqsClient = sqsClient;
        _awsConfig = awsConfig;
    }

    /// <summary>
    /// Sends order events to FIFO queue with proper message grouping for ordering
    /// </summary>
    public async Task SendOrderEventAsync(OrderCreatedEvent order)
    {
        await _sqsClient.SendMessageAsync(new SendMessageRequest
        {
            QueueUrl = _awsConfig.SQS.OrdersFifoQueueUrl,
            MessageBody = JsonSerializer.Serialize(order),
            MessageGroupId = order.OrderId.ToString(), // Ensures ordering per order
            MessageDeduplicationId = Guid.NewGuid().ToString() // Prevents duplicates
        });
        
        Console.WriteLine($"Order {order.OrderId} sent to FIFO queue with MessageGroupId: {order.OrderId}");
    }

    /// <summary>
    /// Demonstrates receiving messages from FIFO queue in order
    /// </summary>
    public async Task ProcessOrdersFromFifoQueueAsync()
    {
        var request = new ReceiveMessageRequest
        {
            QueueUrl = _awsConfig.SQS.OrdersFifoQueueUrl,
            MaxNumberOfMessages = 5,
            WaitTimeSeconds = 20, // Optimal long polling for cost efficiency
            MessageAttributeNames = new List<string> { "All" }
        };

        var response = await _sqsClient.ReceiveMessageAsync(request);

        foreach (var message in response.Messages)
        {
            var order = JsonSerializer.Deserialize<OrderCreatedEvent>(message.Body);
            Console.WriteLine($"Processing order {order!.OrderId} in sequence (MessageGroupId ensures ordering)");
            
            // Process the order...
            await Task.Delay(100); // Simulate processing
            
            // Delete message after successful processing
            await _sqsClient.DeleteMessageAsync(_awsConfig.SQS.OrdersFifoQueueUrl, message.ReceiptHandle);
        }
    }
}