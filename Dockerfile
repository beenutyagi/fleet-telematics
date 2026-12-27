# syntax=docker/dockerfile:1
# One build stage compiles every Java service; the MODULE argument picks the jar for each image.
FROM eclipse-temurin:21-jdk-noble AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/root/.m2 ./mvnw -B -ntp -q package -DskipTests

FROM eclipse-temurin:21-jre-noble
ARG MODULE
RUN useradd --system --uid 10001 app && install -d -o app /app/state
WORKDIR /app
COPY --from=build /src/${MODULE}/target/${MODULE}.jar app.jar
USER app
EXPOSE 8080
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=60", "-XX:+ExitOnOutOfMemoryError", "-jar", "app.jar"]
