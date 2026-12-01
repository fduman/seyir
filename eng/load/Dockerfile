# Seyir sunucusu, yük testleri için (eng/load/compose.yaml). Bağlam: deponun kökü.
FROM mcr.microsoft.com/dotnet/sdk:11.0 AS build
WORKDIR /src
COPY . .
RUN dotnet publish src/Seyir.Server/Seyir.Server.csproj -c Release -o /app

FROM mcr.microsoft.com/dotnet/aspnet:11.0
WORKDIR /app
COPY --from=build /app .
# Konteynerde loopback dışından da dinle; SDK portu 7233, iç port 7234.
ENV Seyir__Bind=any
EXPOSE 7233 7234
ENTRYPOINT ["dotnet", "Seyir.Server.dll"]
