using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;
using System.Text.Json;

namespace BusinessLogicLayer.RabbitMQ;
public class RabbitMQProductNameUpdateConsumer :
    BackgroundService,
    IRabbitMQProductNameUpdateConsumer,
    IAsyncDisposable
{
    private readonly IConfiguration _configurations;
    private IConnection _connection;
    private IChannel _channel;
    private ILogger<RabbitMQProductNameUpdateConsumer> _logger;
    public RabbitMQProductNameUpdateConsumer(
        IConfiguration configurations,
        ILogger<RabbitMQProductNameUpdateConsumer> logger

        )
    {
        _logger = logger;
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
            ConsumerDispatchConcurrency = 1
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
                Console.WriteLine($"❎ RabbitMQ is not connected. Retrying... {ex.Message}");
                await Task.Delay(5000, stoppingToken);
            }

        }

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
    public async Task Consume()
    {
        string bindingKey = "product.update.name";
        string queueName = "product.name.update.queue";
        string exchangeName = _configurations["RabbitMQ_Products_Exchange"]!;
        await _channel.ExchangeDeclareAsync(
            exchangeName,
            durable: true,
            type: ExchangeType.Direct);
        await _channel.QueueDeclareAsync(
               queue: queueName,
               durable: true,
               exclusive: false,
               autoDelete: false,
               arguments: null);
        //bindings 
        await _channel.QueueBindAsync(
                queue: queueName,
                exchange: exchangeName,
                routingKey: bindingKey
             );

        AsyncEventingBasicConsumer consumer =
            new AsyncEventingBasicConsumer(_channel);

        consumer.ReceivedAsync += async (sender, args) =>
        {

            byte[] messageAsBytes = args.Body.ToArray();
            string messageAsJson = Encoding.UTF8.GetString(messageAsBytes);
            if (messageAsJson is not null)
            {
                ProductNameUpdateMessage productNameUpdateMessage =
                JsonSerializer.Deserialize<ProductNameUpdateMessage>(messageAsJson)!;
                _logger.LogInformation("Product Name Update Message Received: {message}",
                    messageAsJson);
            }

        };
        await _channel.BasicConsumeAsync(queue: queueName,
            autoAck: false,
            consumer: consumer);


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
}

