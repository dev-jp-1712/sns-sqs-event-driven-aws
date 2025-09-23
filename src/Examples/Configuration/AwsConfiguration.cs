namespace EventDriven.Examples.Configuration;

/// <summary>
/// Configuration settings for AWS resources used in the examples
/// </summary>
public class AwsConfiguration
{
    public SnsConfiguration SNS { get; set; } = new();
    public SqsConfiguration SQS { get; set; } = new();
    public S3Configuration S3 { get; set; } = new();
    public string Region { get; set; } = "us-east-1";
    public string? Profile { get; set; }
}

public class SnsConfiguration
{
    public string OrdersTopicArn { get; set; } = string.Empty;
}

public class SqsConfiguration
{
    public string OrdersQueueUrl { get; set; } = string.Empty;
    public string OrdersFifoQueueUrl { get; set; } = string.Empty;
    public string OrdersDeadLetterQueueUrl { get; set; } = string.Empty;
}

public class S3Configuration
{
    public string EventPayloadsBucketName { get; set; } = string.Empty;
}