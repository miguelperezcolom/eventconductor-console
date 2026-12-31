FROM eclipse-temurin:25-jre-alpine
RUN apk upgrade --no-cache && addgroup -S app && adduser -S -G app -u 10001 app
WORKDIR /opt/app
# built before with mvn package; its settings, in /opt/app/config/application.yaml
COPY target/eventconductor-console-*.jar app.jar
USER 10001
EXPOSE 8096
HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
  CMD wget -qO- http://127.0.0.1:${SERVER_PORT:-8096}/actuator/health || exit 1
ENTRYPOINT ["java", "-jar", "app.jar"]
