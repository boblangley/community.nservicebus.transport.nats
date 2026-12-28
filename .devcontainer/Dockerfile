FROM mcr.microsoft.com/dotnet/aspnet:10.0.16-resolute@sha256:71f8a18b46c3ef17d1b9b5eb1dcaa99a81c67e3f3c9a450e617d7e2781127a27 AS dotnet-runtime
FROM mcr.microsoft.com/dotnet/sdk:11.0.101-resolute@sha256:d50f6bd1a60bcc7a16eb0ea542e5663a7ddba5308a35f106c53e5c4465873831 AS dotnet-sdk
FROM mcr.microsoft.com/devcontainers/dotnet:3.0.1-11.0-resolute@sha256:e1ad6d87ed91afc347d9efd214531268f0f83bace13a9309ccdf162dd2876bf5

# Match the SDK in global.json and include the .NET 10 runtimes for the test projects.
RUN rm -rf /usr/share/dotnet
COPY --from=dotnet-sdk /usr/share/dotnet /usr/share/dotnet
COPY --from=dotnet-runtime /usr/share/dotnet/shared /usr/share/dotnet/shared
# Preserve vscode write access for workload verification and repair.
RUN chmod -R a+w /usr/share/dotnet
ENV DOTNET_SDK_VERSION=11.0.101

ENV YARNKEY=yarn-keyring.gpg
RUN curl -sS https://dl.yarnpkg.com/debian/pubkey.gpg | sudo gpg --dearmour -o /usr/share/keyrings/$YARNKEY && \
    echo "deb [signed-by=/usr/share/keyrings/$YARNKEY] https://dl.yarnpkg.com/debian stable main" | sudo tee /etc/apt/sources.list.d/yarn.list
# Install the Compose v2 plugin from Ubuntu's signed repositories.
RUN apt-get update && apt-get install -y --no-install-recommends docker-compose-v2
