FROM maven:3.9.9-eclipse-temurin-17 AS build
WORKDIR /app
COPY pom.xml .
RUN mvn -q -B dependency:go-offline
COPY src ./src
RUN mvn -q -B package -DskipTests

FROM eclipse-temurin:17-jre-alpine
WORKDIR /app
# PAYMENT_WEBHOOK_SECRET and JWT_SECRET must be injected at runtime (no hardcoded prod defaults)
ENV PORT=8080 \
    ENABLE_EVAL_HOOKS=false
COPY --from=build /app/target/tomato-live-3.0.0.jar app.jar
EXPOSE 8080
HEALTHCHECK --interval=15s --timeout=3s --start-period=25s --retries=3 \
  CMD wget -qO- http://localhost:8080/health || exit 1
ENTRYPOINT ["java", "-jar", "app.jar"]
