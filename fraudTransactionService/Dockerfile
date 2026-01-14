FROM maven:3-eclipse-temurin-25-alpine
WORKDIR /app
COPY pom.xml .
COPY src ./src

EXPOSE 8081

CMD ["mvn", "spring-boot:run"]