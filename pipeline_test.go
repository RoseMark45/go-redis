package redis_test

import (
	"context"
	"errors"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/redis/go-redis/v9"
)

var _ = Describe("pipelining", func() {
	var ctx context.Context
	var client *redis.Client

	BeforeEach(func() {
		ctx = context.Background()
		client = redis.NewClient(redisOptions())
		Expect(client.FlushDB(ctx).Err()).NotTo(HaveOccurred())
	})

	AfterEach(func() {
		Expect(client.Close()).NotTo(HaveOccurred())
	})

	It("supports block style", func() {
		var get *redis.StringCmd
		cmds, err := client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
			pipe.Set(ctx, "foo", "bar", 0)
			get = pipe.Get(ctx, "foo")
			return nil
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(cmds).To(HaveLen(2))
		Expect(get.Val()).To(Equal("bar"))
	})

	It("supports block style with tx", func() {
		var get *redis.StringCmd
		cmds, err := client.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
			pipe.Set(ctx, "foo", "bar", 0)
			get = pipe.Get(ctx, "foo")
			return nil
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(cmds).To(HaveLen(4)) // multi + set + get + exec
		Expect(get.Val()).To(Equal("bar"))
	})

	It("should pipeline", func() {
		pipe := client.Pipeline()
		pipe.Set(ctx, "foo", "bar", 0)
		get := pipe.Get(ctx, "foo")
		cmds, err := pipe.Exec(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(cmds).To(HaveLen(2))
		Expect(get.Val()).To(Equal("bar"))
	})

	It("should pipeline tx", func() {
		pipe := client.TxPipeline()
		pipe.Set(ctx, "foo", "bar", 0)
		get := pipe.Get(ctx, "foo")
		cmds, err := pipe.Exec(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(cmds).To(HaveLen(4)) // multi + set + get + exec
		Expect(get.Val()).To(Equal("bar"))
	})

	It("should pipeline empty", func() {
		pipe := client.Pipeline()
		cmds, err := pipe.Exec(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(cmds).To(HaveLen(0))
	})

	It("should pipeline tx empty", func() {
		pipe := client.TxPipeline()
		cmds, err := pipe.Exec(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(cmds).To(HaveLen(0))
	})

	It("should pipeline concurrent", func() {
		pipe := client.Pipeline()
		pipe.Set(ctx, "foo", "bar", 0)
		get := pipe.Get(ctx, "foo")

		var wg sync.WaitGroup
		for i := 0; i < 10; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				cmds, err := pipe.Exec(ctx)
				Expect(err).NotTo(HaveOccurred())
				Expect(cmds).To(HaveLen(2))
				Expect(get.Val()).To(Equal("bar"))
			}()
		}
		wg.Wait()
	})
})

var _ = Describe("pipeline retry idempotency", func() {
	var ctx context.Context

	BeforeEach(func() {
		ctx = context.Background()
	})

	It("should classify idempotent and non-idempotent commands correctly", func() {
		Expect(redis.IsIdempotent(redis.NewCmd(ctx, "get"))).To(BeTrue())
		Expect(redis.IsIdempotent(redis.NewCmd(ctx, "set"))).To(BeTrue())
		Expect(redis.IsIdempotent(redis.NewCmd(ctx, "incr"))).To(BeFalse())
		Expect(redis.IsIdempotent(redis.NewCmd(ctx, "decr"))).To(BeFalse())
		Expect(redis.IsIdempotent(redis.NewCmd(ctx, "sadd"))).To(BeFalse())
	})

	Context("with a faulty connection", func() {
		type faultyConn struct {
			net.Conn
			failRead bool
		}

		func (c *faultyConn) Read(b []byte) (int, error) {
			if c.failRead {
				_ = c.Conn.Close()
				return 0, errors.New("connection reset by peer")
			}
			return c.Conn.Read(b)
		}

		var client *redis.Client
		var dialCount int

		BeforeEach(func() {
			dialCount = 0
			opt := redisOptions()
			opt.MaxRetries = 1
			opt.Dialer = func(ctx context.Context, network, addr string) (net.Conn, error) {
				c, err := net.Dial(network, addr)
				if err != nil {
					return nil, err
				}
				dialCount++
				fc := &faultyConn{Conn: c}
				if dialCount == 1 {
					fc.failRead = true
				}
				return fc, nil
			}
			client = redis.NewClient(opt)
			_ = client.Del(ctx, "key").Err()
		})

		AfterEach(func() { 
			_ = client.Close()
		})

		It("does not retry pipelines containing non-idempotent commands", func() {
			pipe := client.Pipeline()
			pipe.Incr(ctx, "key")
			_, err := pipe.Exec(ctx)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("connection reset by peer"))

			// Verify that the command was executed exactly once on the server
			// (since the first write succeeded, but we didn't retry).
			val, err := client.Get(ctx, "key").Int()
			Expect(err).NotTo(HaveOccurred())
			Expect(val).To(Equal(1))
		})

		It("retries pipelines containing only idempotent commands", func() {
			_ = client.Set(ctx, "key", "value", 0).Err()

			pipe := client.Pipeline()
			cmd := pipe.Get(ctx, "key")
			_, err := pipe.Exec(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(cmd.Val()).To(Equal("value"))
		})
	})
})