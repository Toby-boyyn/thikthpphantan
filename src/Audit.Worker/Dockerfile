FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

COPY src/Auction.Contracts/Auction.Contracts.csproj src/Auction.Contracts/
COPY src/Audit.Worker/Audit.Worker.csproj src/Audit.Worker/
RUN dotnet restore src/Audit.Worker/Audit.Worker.csproj

COPY src/Auction.Contracts/ src/Auction.Contracts/
COPY src/Audit.Worker/ src/Audit.Worker/
RUN dotnet publish src/Audit.Worker/Audit.Worker.csproj -c Release -o /app/publish --no-restore

FROM mcr.microsoft.com/dotnet/runtime:10.0 AS runtime
WORKDIR /app

RUN mkdir -p /data

COPY --from=build /app/publish .

ENV ConnectionStrings__AuditDb="Data Source=/data/audit.db"

ENTRYPOINT ["dotnet", "Audit.Worker.dll"]
