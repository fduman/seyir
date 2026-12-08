# Seyir sunucusu, yük testleri için (eng/load/compose.yaml). Bağlam: deponun kökü.
FROM mcr.microsoft.com/dotnet/sdk:11.0 AS build
WORKDIR /src
COPY . .
# true: runtime async ile derlenir (Directory.Build.props, SeyirRuntimeAsync).
ARG SEYIR_RUNTIME_ASYNC=false
# Yayımlanan sunucu projesi; bellek içi depolu test sunucusu için bench/Seyir.MemoryServer (profil "memory").
ARG SEYIR_PROJECT=src/Seyir.Server/Seyir.Server.csproj
RUN dotnet publish $SEYIR_PROJECT -c Release -o /app -p:SeyirRuntimeAsync=$SEYIR_RUNTIME_ASYNC

FROM mcr.microsoft.com/dotnet/aspnet:11.0
WORKDIR /app
COPY --from=build /app .
# Başlatılacak derleme (SEYIR_PROJECT'in adı).
ARG SEYIR_APP=Seyir.Server
ENV SEYIR_APP=$SEYIR_APP
# Konteynerde loopback dışından da dinle; SDK portu 7233, iç port 7234.
ENV Seyir__Bind=any
EXPOSE 7233 7234
ENTRYPOINT ["sh", "-c", "exec dotnet \"$SEYIR_APP.dll\""]
