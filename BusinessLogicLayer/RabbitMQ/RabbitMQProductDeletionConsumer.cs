
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace BusinessLogicLayer.RabbitMQ;

public class RabbitMQProductDeletionConsumer :
    BackgroundService,
    IRabbitMQProductDeletionConsumer,
    IAsyncDisposable
{
    private IConnection _connection;
    private IChannel _channel;
    private readonly IConfiguration _configurations;
    public RabbitMQProductDeletionConsumer(
         IConfiguration configurations
        )
    {
        _configurations = configurations;

    }
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        string hostName = _configurations["RabbitMQ_HostName"]!;
        string userName = _configurations["RabbitMQ_UserName"]!;
        string password = _configurations["RabbitMQ_Password"]!;
        string port = _configurations["RabbitMQ_Port"]!;
        var connectionFactory = new ConnectionFactory
        {
            HostName = hostName,
            UserName = userName,
            Password = password,
            Port = Convert.ToInt32(port),
        };

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                _connection = await connectionFactory.CreateConnectionAsync();
                _channel = await _connection.CreateChannelAsync();
                Console.WriteLine("✅ RabbitMQ is connected");
                await Consume();
                break;
            }
            catch (Exception ex)
            {
                Console.WriteLine("trying to reach the RabbitMQ server");
                await Task.Delay(5000, stoppingToken);
            }
        }

    }
    public async Task Consume()
    {
        var exhangeName = _configurations["RabbitMQ_Products_Exchange"]!;
        var bindingKey = "product.delete";
        var queueName = "order.product.delete.queue";
        await _channel.ExchangeDeclareAsync(
            exchange: exhangeName,
            type: ExchangeType.Direct,
            durable: true, autoDelete: false);
        await _channel.QueueDeclareAsync(
             queue: queueName,
             exclusive: false,
             durable: true,
             autoDelete: false
            );
        AsyncEventingBasicConsumer consumer = new AsyncEventingBasicConsumer(_channel);
        consumer.ReceivedAsync += async (sender, eventArgs) =>
        {
            var body = eventArgs.Body.ToArray();
            var message = System.Text.Encoding.UTF8.GetString(body);
            Console.WriteLine($"Message received: {message}");
            // Acknowledge the message

        };
        await _channel.QueueBindAsync(
             queue: queueName,
             exchange: exhangeName,
             routingKey: bindingKey

             );
        await _channel.BasicConsumeAsync(
                 queue: queueName,
                 consumer: consumer,
                 autoAck: true
             );

    }

    public async ValueTask DisposeAsync()
    {
        if (_channel != null)
        {
            await _channel.CloseAsync();
            _channel.Dispose();
            _channel = null;
        }
        if (_connection != null)
        {
            await _connection.CloseAsync();
            _connection.Dispose();
            _connection = null;
        }
        GC.SuppressFinalize(this);
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        if (_channel != null)
        {
            await _channel.CloseAsync();
            _channel.Dispose();
        }
        if (_connection != null)
        {
            await _connection.CloseAsync();
            _connection.Dispose();
        }


        await base.StopAsync(cancellationToken);
    }
}

