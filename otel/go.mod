module github.com/ivan-makarenkov/go-amqp-adapter/otel

go 1.26.0

require (
	github.com/ivan-makarenkov/go-amqp-adapter v0.0.0
	go.opentelemetry.io/otel v1.48.0
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/rabbitmq/amqp091-go v1.15.0 // indirect
	go.opentelemetry.io/otel/trace v1.48.0 // indirect
)

replace github.com/ivan-makarenkov/go-amqp-adapter => ../
