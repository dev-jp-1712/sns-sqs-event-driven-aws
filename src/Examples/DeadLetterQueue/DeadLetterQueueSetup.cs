/// <summary>
/// Demonstrates Dead Letter Queue (DLQ) setup and poison-pill event handling.
/// This corresponds to Blog Section 5: "Dead-Letter Queues & Poison-Pill Events"
/// 
/// Shows how to handle messages that fail processing repeatedly using DLQs.
/// 
/// Prerequisites: 
/// - Create main queue "orders" in AWS Console
/// - Create DLQ "orders-dlq" in AWS Console  
/// - Configure redrive policy on main queue pointing to DLQ
/// </summary>
using System.Text.Json;
using Amazon.SQS;
using Amazon.SQS.Model;
using EventDriven.Examples.Configuration;

namespace EventDriven.Examples.DeadLetterQueue;

public class DeadLetterQueueHandler
{
    private readonly IAmazonSQS _sqsClient;
    private readonly AwsConfiguration _awsConfig;
    
    public DeadLetterQueueHandler(IAmazonSQS sqsClient, AwsConfiguration awsConfig)
    {
        _sqsClient = sqsClient;
        _awsConfig = awsConfig;
    }

    /// <summary>
    /// Simulates processing messages that might fail and end up in DLQ
    /// </summary>
    public async Task ProcessMainQueueAsync()
    {
        var request = new ReceiveMessageRequest
        {
            QueueUrl = _awsConfig.SQS.OrdersQueueUrl,
            MaxNumberOfMessages = 10,
            WaitTimeSeconds = 20, // Long polling
            MessageAttributeNames = new List<string> { "ApproximateReceiveCount" }
        };

        var response = await _sqsClient.ReceiveMessageAsync(request);

        foreach (var message in response.Messages)
        {
            try
            {
                Console.WriteLine($"Processing message: {message.Body}");
                
                // Simulate processing that might fail
                if (ShouldSimulateFailure(message.Body))
                {
                    throw new InvalidOperationException("Simulated processing failure");
                }
                
                // Success - delete message
                await _sqsClient.DeleteMessageAsync(_awsConfig.SQS.OrdersQueueUrl, message.ReceiptHandle);
                Console.WriteLine("Message processed successfully");
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Processing failed: {ex.Message}");
                // Don't delete - let it retry and eventually move to DLQ
                // AWS will automatically move to DLQ after maxReceiveCount attempts
            }
        }
    }

    /// <summary>
    /// Processes messages from the dead letter queue for manual intervention
    /// </summary>
    public async Task ProcessDeadLetterQueueAsync()
    {
        var request = new ReceiveMessageRequest
        {
            QueueUrl = _awsConfig.SQS.OrdersDeadLetterQueueUrl,
            MaxNumberOfMessages = 10,
            WaitTimeSeconds = 20, // Long polling
            MessageAttributeNames = new List<string> { "All" }
        };

        var response = await _sqsClient.ReceiveMessageAsync(request);

        foreach (var message in response.Messages)
        {
            Console.WriteLine($"Processing poison pill message: {message.Body}");
            
            // Log the problematic message for analysis
            await LogPoisonPillMessageAsync(message);

            // Delete the message from DLQ after logging
            await _sqsClient.DeleteMessageAsync(_awsConfig.SQS.OrdersDeadLetterQueueUrl, message.ReceiptHandle);
        }
    }

    /// <summary>
    /// Logs poison pill messages for analysis and debugging
    /// </summary>
    private async Task LogPoisonPillMessageAsync(Message message)
    {
        var logEntry = new
        {
            MessageId = message.MessageId,
            Body = message.Body,
            Attributes = message.Attributes,
            Timestamp = DateTime.UtcNow,
            ApproximateReceiveCount = message.Attributes.GetValueOrDefault("ApproximateReceiveCount", "0")
        };

        // In a real scenario, you would log this to CloudWatch, a database, or another logging system
        Console.WriteLine($"Poison pill logged: {JsonSerializer.Serialize(logEntry, new JsonSerializerOptions { WriteIndented = true })}");
        
        await Task.CompletedTask; // Placeholder for actual logging implementation
    }

    /// <summary>
    /// Simulates scenarios where message processing might fail
    /// </summary>
    private static bool ShouldSimulateFailure(string messageBody)
    {
        // Simulate failure for messages containing "FAIL" 
        return messageBody.Contains("FAIL");
    }
}