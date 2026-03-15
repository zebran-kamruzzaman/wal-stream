.PHONY: build tidy

build:
	go build -o wal-stream.exe main.go

tidy:
	go mod tidy