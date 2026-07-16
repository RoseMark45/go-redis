package redis

import (
	"context"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/redis/go-redis/v9/internal"
	"github.com/redis/go-redis/v9/internal/pool"
	"github.com/redis/go-redis/v9/internal/proto"
)

type Client struct {
	*baseClient
	cmdable
}

func NewClient(opt *Options) *Client {
	opt.init()
	c := &Client{
		baseClient: newBaseClient(opt, newConnPool(opt)),
	}
	c.init()
	return c
}

func (c *Client) init() {
	c.cmdable = c.Process
	c.baseClient.init()
}

func (c *Client) Context() context.Context {
	return c.baseClient.Context()
}

func (c *Client) WithContext(ctx context.Context) *Client {
	clone := c.Clone()
	clone.baseClient = c.baseClient.WithContext(ctx)
	clone.init()
	return clone
}

func (c *Client) Clone() *Client {
	clone := *c
	return &clone
}

func (c *Client) Conn() *Conn {
	return newConn(c.opt, pool.NewStickyConnPool(c.connPool))
}

func (c *Client) Do(ctx context.Context, args ...interface{}) *Cmd {
	cmd := NewCmd(ctx, args...)
	_ = c.Process(ctx, cmd)
	return cmd
}

func (c *Client) Process(ctx context.Context, cmd Cmder) error {
	return c.hooks.process(ctx, cmd)
}

func (c *baseClient) defaultProcess(ctx context.Context, cmd Cmder) error {
	var firstErr error
	for attempt := 0; attempt <= c.opt.MaxRetries; attempt++ {
		if attempt > 0 {
			if err := internal.Sleep(ctx, c.retryBackoff(attempt)); err != nil {
				return err
			}
		}

		var err error
		c.withConn(ctx, func(ctx context.Context, cn *pool.Conn) error {
			err = c.processCmd(ctx, cn, cmd)
			return err
		})

		if err == nil {
			return nil
		}
		if firstErr == nil {
			firstErr = err
		}

		if !isRetryableError(err) {
			return err
		}
	}
	return firstErr
}

func (c *baseClient) processPipeline(ctx context.Context, cmds []Cmder) error {
	return c.hooks.processPipeline(ctx, cmds)
}

func (c *baseClient) defaultProcessPipeline(ctx context.Context, cmds []Cmder) error {
	var firstErr error
	for attempt := 0; attempt <= c.opt.MaxRetries; attempt++ {
		if attempt > 0 {
			if err := internal.Sleep(ctx, c.retryBackoff(attempt)); err != nil {
				return err
			}
		}

		var err error
		var writeInitiated bool
		c.withConn(ctx, func(ctx context.Context, cn *pool.Conn) error {
			writeInitiated = true
			err = c.pipelineProcessCmds(ctx, cn, cmds)
			return err
		})

		if err == nil {
			return nil
		}
		if firstErr == nil {
			firstErr = err
		}

		if !isRetryableError(err) {
			return err
		}

		if writeInitiated && hasNonIdempotentCmd(cmds) {
			return err
		}
	}
	return firstErr
}

func (c *baseClient) processTxPipeline(ctx context.Context, cmds []Cmder) error {
	return c.hooks.processTxPipeline(ctx, cmds)
}

func (c *baseClient) defaultProcessTxPipeline(ctx context.Context, cmds []Cmder) error {
	var firstErr error
	for attempt := 0; attempt <= c.opt.MaxRetries; attempt++ {
		if attempt > 0 {
			if err := internal.Sleep(ctx, c.retryBackoff(attempt)); err != nil {
				return err
			}
		}

		var err error
		var writeInitiated bool
		c.withConn(ctx, func(ctx context.Context, cn *pool.Conn) error {
			writeInitiated = true
			err = c.txPipelineProcessCmds(ctx, cn, cmds)
			return err
		})

		if err == nil {
			return nil
		}
		if firstErr == nil {
			firstErr = err
		}

		if !isRetryableError(err) {
			return err
		}

		if writeInitiated && hasNonIdempotentCmd(cmds) {
			return err
		}
	}
	return firstErr
}

func (c *baseClient) pipelineProcessCmds(ctx context.Context, cn *pool.Conn, cmds []Cmder) error {
	if err := cn.WithWriter(ctx, c.opt.WriteTimeout, func(wr *proto.Writer) error {
		return writeCmds(wr, cmds)
	}); err != nil {
		return err
	}
	return cn.WithReader(ctx, c.opt.ReadTimeout, func(rd *proto.Reader) error {
		return pipelineReadCmds(rd, cmds)
	})
}

func (c *baseClient) txPipelineProcessCmds(ctx context.Context, cn *pool.Conn, cmds []Cmder) error {
	if err := cn.WithWriter(ctx, c.opt.WriteTimeout, func(wr *proto.Writer) error {
		return txPipelineWriteMulti(wr, cmds)
	}); err != nil {
		return err
	}
	return cn.WithReader(ctx, c.opt.ReadTimeout, func(rd *proto.Reader) error {
		return txPipelineReadQueued(rd, cmds)
	})
}

func IsIdempotent(cmd Cmder) bool {
	name := strings.ToLower(cmd.Name())
	switch name {
	case "incr", "decr", "incrby", "decrby", "incrbyfloat",
		"hincrby", "hincrbyfloat",
		"lpush", "rpush", "linsert", "lset",
		"sadd", "srem", "spop", "smove",
		"zadd", "zincrby", "zrem",
		"xadd", "append":
		return false
	}
	return true
}

func hasNonIdempotentCmd(cmds []Cmder) bool {
	for _, cmd := range cmds {
		if !IsIdempotent(cmd) {
			return true
		}
	}
	return false
}