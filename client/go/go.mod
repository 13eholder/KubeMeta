module github.com/13eholder/KubeMeta/client

go 1.25

tool (
	github.com/gogo/protobuf/protoc-gen-gofast
	google.golang.org/grpc/cmd/protoc-gen-go-grpc
	google.golang.org/protobuf/cmd/protoc-gen-go
)

require (
	github.com/gogo/protobuf v1.3.2
	github.com/golang/protobuf v1.5.4
	go.uber.org/zap v1.27.1
	google.golang.org/grpc v1.65.0
	google.golang.org/protobuf v1.36.8
)

require (
	go.uber.org/multierr v1.10.0 // indirect
	golang.org/x/net v0.26.0 // indirect
	golang.org/x/sys v0.21.0 // indirect
	golang.org/x/text v0.16.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20240604185151-ef581f913117 // indirect
	google.golang.org/grpc/cmd/protoc-gen-go-grpc v1.5.1 // indirect
)
