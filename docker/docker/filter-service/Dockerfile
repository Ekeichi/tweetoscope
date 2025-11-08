FROM alpine

RUN apk update && apk add openjdk11-jre
 
RUN mkdir -p /app

COPY target/tweetoscope-2.jar /app/
COPY target/dependency/ /app/libs/

ENV KAFKA_BOOTSTRAP=kafka:9092

CMD java -cp /app/tweetoscope-2.jar:/app/libs/* tweetoscope.kafka.FilterServiceMain
