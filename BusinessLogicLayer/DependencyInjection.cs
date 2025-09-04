using BusinessLogicLayer.RabbitMQ;
using eCommerce.ordersMicroservice.BusinessLogicLayer.Mappers;
using eCommerce.ordersMicroservice.BusinessLogicLayer.Services;
using eCommerce.OrdersMicroservice.BusinessLogicLayer.ServiceContracts;
using eCommerce.OrdersMicroservice.BusinessLogicLayer.Validators;
using FluentValidation;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;


namespace eCommerce.OrdersMicroservice.BusinessLogicLayer;

public static class DependencyInjection
{
    public static IServiceCollection AddBusinessLogicLayer(this IServiceCollection services, IConfiguration configuration)
    {
        //TO DO: Add business logic layer services into the IoC container
        services.AddValidatorsFromAssemblyContaining<OrderAddRequestValidator>();

        services.AddAutoMapper(typeof(OrderAddRequestToOrderMappingProfile).Assembly);

        services.AddScoped<IOrdersService, OrdersService>();

        services.AddStackExchangeRedisCache(options =>
        {
            options.Configuration = $"{configuration["REDIS_HOST"]}:{configuration["REDIS_PORT"]}";
        });

        services.AddSingleton<RabbitMQProductNameUpdateConsumer>();
        services.AddSingleton<IRabbitMQProductNameUpdateConsumer>
            (sp => sp.GetRequiredService<RabbitMQProductNameUpdateConsumer>());
        services.AddHostedService(sp =>
            sp.GetRequiredService<RabbitMQProductNameUpdateConsumer>());


        services.AddSingleton<RabbitMQProductDeletionConsumer>();
        services.AddSingleton<IRabbitMQProductDeletionConsumer>
            (sp => sp.GetRequiredService<RabbitMQProductDeletionConsumer>());
        services.AddHostedService(sp =>
            sp.GetRequiredService<RabbitMQProductDeletionConsumer>());

        return services;
    }
}
