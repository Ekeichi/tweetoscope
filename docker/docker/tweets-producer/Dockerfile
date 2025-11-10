  FROM alpine:3.20

  RUN apk update && \
      apk add --no-cache openjdk11-jre && \
      rm -rf /var/cache/apk/*

  WORKDIR /app
  
  COPY target/tweetoscope-2.jar      /app/
  COPY target/dependency/            /app/libs/
  COPY TestBases/                    /app/TestBases/

  ENV KAFKA_BOOTSTRAP=kafka:9092

  CMD ["java", \
       "-Xms256m", \
       "-Xmx512m", \
       "-cp", "/app/tweetoscope-2.jar:/app/libs/*", \
       "tweetoscope.kafka.TweetsProducerMain"]