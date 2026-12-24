package client

import (
	"context"
	"crypto/rand"
	"errors"
	"time"
)

var (
	// ErrLockHeld means someone else holds the lock.
	ErrLockHeld = errors.New("sider: lock is held by someone else")
	// ErrLockLost means the lock expired, and may belong to someone else now.
	ErrLockLost = errors.New("sider: lock is no longer held")
)

// Lock is an advisory lease. It avoids duplicate work; it does not make work
// safe. A holder that is paused past the ttl keeps running while someone else
// acquires the lock, and nothing stops either from writing. Protect data with a
// database transaction or constraint, and use a Lock only to skip work that
// would be wasted.
type Lock struct {
	c     *Client
	key   string
	token []byte
}

// AcquireLock tries once to take the lock at key for ttl and returns ErrLockHeld
// if it is taken. After any other error the lock may have been taken; it then
// frees itself after ttl.
func (c *Client) AcquireLock(ctx context.Context, key string, ttl time.Duration) (*Lock, error) {
	if ttl <= 0 {
		return nil, errors.New("sider: a lock needs a positive ttl")
	}
	l := &Lock{c: c, key: key, token: []byte(rand.Text())}
	ok, err := c.Set(ctx, key, l.token, SetOptions{NX: true, TTL: ttl})
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrLockHeld
	}
	return l, nil
}

// Extend makes the lock last ttl from now, or returns ErrLockLost.
func (l *Lock) Extend(ctx context.Context, ttl time.Duration) error {
	if ttl <= 0 {
		return errors.New("sider: a lock needs a positive ttl")
	}
	cmd := setCmd(l.key, l.token, SetOptions{IfEqual: &l.token, TTL: ttl})
	cmd.repeatable = true // it rewrites the value it compares with
	ok, err := run(ctx, l.c, cmd)
	if err == nil && !ok {
		return ErrLockLost
	}
	return err
}

// Release frees the lock, or returns ErrLockLost if it was no longer held. It
// never frees a lock that someone else has acquired since.
func (l *Lock) Release(ctx context.Context) error {
	cmd := command[bool]{args: append(args("DELIFEQ", l.key), l.token), decode: decodeBool}
	ok, err := run(ctx, l.c, cmd)
	if err == nil && !ok {
		return ErrLockLost
	}
	return err
}
