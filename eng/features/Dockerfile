# temporalio/features runner imajı: Go (runner) + uv (Python harness) + .NET 8 (C# harness).
# Seyir host makinede çalışır; konteyner ona host.docker.internal:7233 üzerinden bağlanır.
FROM golang:1.26-bookworm
COPY --from=ghcr.io/astral-sh/uv:0.9 /uv /uvx /bin/
ENV UV_PYTHON=3.11 UV_LINK_MODE=copy
RUN uv python install 3.11
RUN apt-get update && apt-get install -y --no-install-recommends libicu72 && rm -rf /var/lib/apt/lists/*
RUN curl -sSL https://dot.net/v1/dotnet-install.sh -o /tmp/dotnet-install.sh \
 && bash /tmp/dotnet-install.sh --channel 8.0 --install-dir /usr/share/dotnet \
 && ln -s /usr/share/dotnet/dotnet /usr/bin/dotnet && rm /tmp/dotnet-install.sh
ENV DOTNET_CLI_TELEMETRY_OPTOUT=1 DOTNET_NOLOGO=1
WORKDIR /features
