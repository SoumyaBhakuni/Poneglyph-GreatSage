module github.com/SoumyaBhakuni/poneglyph-great-sage/apps/great-sage

go 1.27.0

require (
	github.com/SoumyaBhakuni/poneglyph-great-sage/packages/shared-contracts v0.0.0-00010101000000-000000000000
	github.com/jackc/pgx/v5 v5.7.2
)

require (
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.2 // indirect
	github.com/rabbitmq/amqp091-go v1.17.0 // indirect
	golang.org/x/crypto v0.31.0 // indirect
	golang.org/x/sync v0.10.0 // indirect
	golang.org/x/text v0.21.0 // indirect
)

replace github.com/SoumyaBhakuni/poneglyph-great-sage/packages/shared-contracts => ../../packages/shared-contracts