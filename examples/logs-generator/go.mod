module github.com/scalyr/dataset-go/examples/logs-generator

go 1.26.0

require (
	github.com/scalyr/dataset-go v0.0.0
	github.com/stretchr/testify v1.12.1
)

require (
	github.com/cenkalti/backoff/v4 v4.3.0 // indirect
	go.yaml.in/yaml/v3 v3.0.5 // indirect
)

replace github.com/scalyr/dataset-go v0.0.0 => ./../..
