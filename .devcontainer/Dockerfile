FROM mcr.microsoft.com/dotnet/sdk:10.0.405-noble@sha256:20ea3ff66cb468380b277c332b64cf816a385e44179a11f43fbd9385de4b0f60 AS dotnet-sdk
FROM mcr.microsoft.com/devcontainers/dotnet:3.0.1-10.0-noble@sha256:ee465314bed09435fa73562cb9339128ab026e655bddec82f1680b81672907ba

# Install .NET SDK 10.0.405 to match global.json (the devcontainers/dotnet:10.0 image still ships 10.0.404),
# and preserve vscode write access on /usr/share/dotnet for workload verification and repair.
RUN rm -rf /usr/share/dotnet
COPY --from=dotnet-sdk /usr/share/dotnet /usr/share/dotnet
RUN chmod -R a+w /usr/share/dotnet
ENV DOTNET_SDK_VERSION=10.0.405

ENV YARNKEY=yarn-keyring.gpg
RUN curl -sS https://dl.yarnpkg.com/debian/pubkey.gpg | sudo gpg --dearmour -o /usr/share/keyrings/$YARNKEY && \
    echo "deb [signed-by=/usr/share/keyrings/$YARNKEY] https://dl.yarnpkg.com/debian stable main" | sudo tee /etc/apt/sources.list.d/yarn.list
# Install the Compose v2 plugin from Ubuntu's signed repositories.
RUN apt-get update && apt-get install -y --no-install-recommends docker-compose-v2
