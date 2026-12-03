using BidValidation.Service.Services;
using Microsoft.AspNetCore.Server.Kestrel.Core;

var builder = WebApplication.CreateBuilder(args);

// Bật HTTP/2 (h2c) cho gRPC trên môi trường không TLS (Docker network / localhost)
builder.WebHost.ConfigureKestrel(options =>
    options.ConfigureEndpointDefaults(listen => listen.Protocols = HttpProtocols.Http2));

builder.Services.AddGrpc();

var app = builder.Build();

app.MapGrpcService<BidValidatorService>();
app.MapGet("/", () => "BidValidation.Service (gRPC HTTP/2) dang chay.");
app.MapGet("/health", () => Results.Ok(new { service = "BidValidation.Service", status = "Healthy", timestamp = DateTimeOffset.UtcNow }));

app.Run();
