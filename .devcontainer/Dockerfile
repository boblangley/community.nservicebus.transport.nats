FROM mcr.microsoft.com/devcontainers/dotnet:3.0.1-10.0-noble@sha256:ee465314bed09435fa73562cb9339128ab026e655bddec82f1680b81672907ba

ENV YARNKEY=yarn-keyring.gpg
RUN curl -sS https://dl.yarnpkg.com/debian/pubkey.gpg | sudo gpg --dearmour -o /usr/share/keyrings/$YARNKEY && \
    echo "deb [signed-by=/usr/share/keyrings/$YARNKEY] https://dl.yarnpkg.com/debian stable main" | sudo tee /etc/apt/sources.list.d/yarn.list
RUN apt-get update
