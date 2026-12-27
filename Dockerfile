# syntax=docker/dockerfile:1

FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build
WORKDIR /src
COPY Directory.Build.props .editorconfig ./
COPY src/RaftKv.Core/RaftKv.Core.csproj src/RaftKv.Core/
COPY src/RaftKv.Node/RaftKv.Node.csproj src/RaftKv.Node/
RUN dotnet restore src/RaftKv.Node/RaftKv.Node.csproj
COPY src/RaftKv.Core/ src/RaftKv.Core/
COPY src/RaftKv.Node/ src/RaftKv.Node/
RUN dotnet publish src/RaftKv.Node/RaftKv.Node.csproj -c Release -o /app/publish --no-restore /p:UseAppHost=false

FROM mcr.microsoft.com/dotnet/aspnet:8.0 AS runtime
WORKDIR /app
COPY --from=build /app/publish .
RUN mkdir /data && chown app /data
VOLUME /data
USER app
ENV Raft__DataDir=/data
ENTRYPOINT ["dotnet", "RaftKv.Node.dll"]
