using Amazon.S3;
using Amazon.S3.Model;
using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using Amazon.SQS;
using EventDriven.Shared.Models;
using EventDriven.Examples.Configuration;
/// <summary>
/// Demonstrates handling large payloads using the S3 Pointer Pattern.
/// Blog Section 7: "Large Payloads Handling (S3 Pointer Pattern)"
/// </summary>
using System.Text.Json;

namespace EventDriven.Examples.LargePayloads;

public class LargePayloadHandler
{
    private readonly IAmazonS3 _s3Client;
    private readonly IAmazonSimpleNotificationService _snsClient;
    private readonly AwsConfiguration _awsConfig;

    public LargePayloadHandler(IAmazonS3 s3Client, IAmazonSimpleNotificationService snsClient, AwsConfiguration awsConfig)
    {
        _s3Client = s3Client;
        _snsClient = snsClient;
        _awsConfig = awsConfig;
    }

    public async Task PublishLargeOrderAsync(LargeOrderCreatedEvent largeOrder)
    {
        var payloadJson = JsonSerializer.Serialize(largeOrder);
        var payloadSize = System.Text.Encoding.UTF8.GetByteCount(payloadJson);

        Console.WriteLine($"Payload size: {payloadSize:N0} bytes");

        if (payloadSize > 200000) // Use S3 for large payloads
        {
            try
            {
                // Upload to S3
                var s3Key = $"orders/{largeOrder.OrderId}.json";
                await _s3Client.PutObjectAsync(new PutObjectRequest
                {
                    BucketName = _awsConfig.S3.EventPayloadsBucketName,
                    Key = s3Key,
                    ContentBody = payloadJson
                });

                Console.WriteLine($"✅ Stored in S3: {s3Key}");

                // Publish S3 pointer
                var pointer = new S3PayloadPointer(largeOrder.OrderId, "LargeOrder", _awsConfig.S3.EventPayloadsBucketName, s3Key, largeOrder.Total);
                await _snsClient.PublishAsync(new PublishRequest
                {
                    TopicArn = _awsConfig.SNS.OrdersTopicArn,
                    Message = JsonSerializer.Serialize(pointer)
                });
                
                Console.WriteLine($"✅ Published S3 pointer to SNS");
            }
            catch (Exception ex)
            {
                Console.WriteLine($"❌ AWS S3/SNS error: {ex.Message}");
                Console.WriteLine($"💡 This demonstrates the S3 pointer pattern - AWS credentials and resources needed for execution");
                Console.WriteLine($"🔧 Pattern: Large payload ({payloadSize:N0} bytes) would be stored in S3, pointer sent via SNS");
            }
        }
        else
        {
            try
            {
                // Publish directly
                await _snsClient.PublishAsync(new PublishRequest
                {
                    TopicArn = _awsConfig.SNS.OrdersTopicArn,
                    Message = payloadJson
                });
                
                Console.WriteLine($"✅ Published directly to SNS (payload under 200KB)");
            }
            catch (Exception ex)
            {
                Console.WriteLine($"❌ AWS SNS error: {ex.Message}");
                Console.WriteLine($"💡 Direct SNS publish failed - AWS credentials and resources needed");
            }
        }
    }

    public async Task ProcessMessageAsync(string messageBody)
    {
        // Check if it's an S3 pointer
        if (messageBody.Contains("S3Key"))
        {
            var pointer = JsonSerializer.Deserialize<S3PayloadPointer>(messageBody);

            // Download from S3
            var response = await _s3Client.GetObjectAsync(pointer!.BucketName, pointer.S3Key);
            using var reader = new StreamReader(response.ResponseStream);
            var actualPayload = await reader.ReadToEndAsync();

            var order = JsonSerializer.Deserialize<LargeOrderCreatedEvent>(actualPayload);
            Console.WriteLine($"Downloaded order with {order!.Items.Count} items from S3");
        }
        else
        {
            var order = JsonSerializer.Deserialize<LargeOrderCreatedEvent>(messageBody);
            Console.WriteLine($"Direct order with {order!.Items.Count} items");
        }
    }
}