printf 'AAPL:1\nAAPL:2\nMSFT:1\nAAPL:3\nMSFT:2\n' | \
docker exec -i tradeflow-kafka kafka-console-producer \
  --bootstrap-server localhost:29092 \
  --topic trades \
  --property parse.key=true \
  --property key.separator=:

docker exec tradeflow-kafka kafka-console-consumer \
  --bootstrap-server localhost:29092 \
  --topic trades --from-beginning \
  --property print.key=true --property print.partition=true \
  --timeout-ms 5000