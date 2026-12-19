FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

COPY src/Auction.Contracts/Auction.Contracts.csproj src/Auction.Contracts/
COPY src/Auction.Api/Auction.Api.csproj src/Auction.Api/
COPY protos/ protos/
RUN dotnet restore src/Auction.Api/Auction.Api.csproj

COPY src/Auction.Contracts/ src/Auction.Contracts/
COPY src/Auction.Api/ src/Auction.Api/
RUN dotnet publish src/Auction.Api/Auction.Api.csproj -c Release -o /app/publish --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS runtime
WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /data

COPY --from=build /app/publish .

ENV ASPNETCORE_URLS=http://+:5100
ENV ConnectionStrings__AuctionDb="Data Source=/data/auction.db"
EXPOSE 5100

HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=3 \
    CMD curl -sf http://localhost:5100/health || exit 1

ENTRYPOINT ["dotnet", "Auction.Api.dll"]
