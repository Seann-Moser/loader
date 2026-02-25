package main

import (
	"context"
	"github.com/Seann-Moser/loader"
	"time"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	l := loader.NewLoader(1000, time.Second,
		loader.WithMsgSendLimit(10000), loader.WithProgress(true))
	_ = loader.ProcessChannel(ctx, l, func(ctx context.Context) (string, error) {
		return "hello", nil
	}, func(ctx context.Context, data string) error {
		return nil
	})

}
