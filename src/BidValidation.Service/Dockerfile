FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

COPY src/BidValidation.Service/BidValidation.Service.csproj src/BidValidation.Service/
COPY protos/ protos/
RUN dotnet restore src/BidValidation.Service/BidValidation.Service.csproj

COPY src/BidValidation.Service/ src/BidValidation.Service/
RUN dotnet publish src/BidValidation.Service/BidValidation.Service.csproj -c Release -o /app/publish --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS runtime
WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

COPY --from=build /app/publish .

ENV ASPNETCORE_URLS=http://+:5201
EXPOSE 5201

HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=3 \
    CMD curl --http2-prior-knowledge -sf http://localhost:5201/health || exit 1

ENTRYPOINT ["dotnet", "BidValidation.Service.dll"]
