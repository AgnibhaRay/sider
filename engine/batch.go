package engine

import (
	"errors"
	"time"
)

// OpKind says what an Op does.
type OpKind uint8

const (
	OpGet           OpKind = iota + 1 // Get(Key)
	OpSet                             // Set(Key, Value, Set)
	OpPutAll                          // PutAll(Pairs)
	OpDelete                          // Delete(Keys...)
	OpDeleteIfEqual                   // DeleteIfEqual(Key, Value)
	OpExpire                          // Expire(Key, At)
	OpPersist                         // Persist(Key)
	OpIncr                            // IncrBy(Key, Delta)
)

// Op is one operation of Run. Kind says which of the fields matter.
type Op struct {
	Kind      OpKind
	Key       string
	Keys      []string
	Pairs     []KeyValue
	Value     []byte
	Set       SetOptions
	ReturnOld bool // for OpSet: put the entry that was there before in Entry
	At        time.Time
	Delta     int64

	// Results, set by Run.
	Entry Entry // for OpGet, and OpSet with ReturnOld; without Tier, and zero if there is none
	OK    bool  // what the method of the same name returns
	N     int64 // for OpDelete and OpIncr
	Err   error // ErrNotFound for OpGet if there is no such key
}

// Run does what calling the method for each operation in turn would do, except
// that all writes share one sync. A single caller can so write as fast as many
// together. The results are there when every write is durable to the level of the
// sync mode.
//
// Run returns how many operations it has done: all of them, unless the values
// read have become too many to hold at once. Call it again with the rest then.
//
// It is not a transaction. An operation that fails does not stop the others,
// readers may see some of the writes before the rest, and a crash may leave the
// first of them without the last. Other writers have to wait meanwhile, so
// pass thousands of operations at a time, not millions.
func (db *DB) Run(ops []Op) int {
	if len(ops) == 0 {
		return 0
	}
	r := newRequest(reqBatch, "")
	defer r.release()
	for i := range ops {
		r.batch = append(r.batch, ops[i].request())
		one := &r.batch[i]
		if one.err == nil {
			one.err = db.check(one)
		}
	}
	if err := db.run(r); err != nil {
		for i := range ops {
			ops[i].finish(&request{err: err})
		}
		return len(ops)
	}
	done := len(r.batch)
	r.batch = r.batch[:len(ops)] // for release to clear
	for i := range ops[:done] {
		o := &ops[i]
		o.finish(&r.batch[i])
		if o.Kind == OpGet && (errors.Is(o.Err, ErrStorage) || errors.Is(o.Err, ErrReadOnly)) {
			// None of the writes around it happened. That is no reason to refuse
			// a read.
			o.Entry, o.Err = db.Get(o.Key)
		}
	}
	return done
}

func (o *Op) finish(r *request) {
	o.Entry, o.OK, o.N, o.Err = Entry{}, r.ok, r.n, r.err
	if o.Err != nil {
		o.OK, o.N = false, 0
		return
	}
	if r.got != nil {
		o.Entry = Entry{Key: o.Key, Value: r.got.value, ExpiresAt: expiryTime(r.got.expires)}
	} else if o.Kind == OpGet {
		o.Err = ErrNotFound
	}
}

func (o *Op) request() request {
	r := request{key: o.Key}
	switch o.Kind {
	case OpGet:
		r.kind = reqGet
	case OpSet:
		r.kind, r.value, r.set, r.old = reqSet, o.Value, o.Set, o.ReturnOld
		if o.Set == (SetOptions{TTL: o.Set.TTL}) && !o.ReturnOld {
			r.kind, r.ok = reqPut, true // needs no look at what is there
		}
	case OpPutAll:
		r.kind, r.pairs = reqPutAll, o.Pairs
	case OpDelete:
		r.kind, r.keys = reqDelete, o.Keys
	case OpDeleteIfEqual:
		r.kind, r.value = reqDeleteIfEqual, o.Value
	case OpExpire:
		r.kind, r.at = reqExpire, unixNanos(o.At)
	case OpPersist:
		r.kind = reqPersist
	case OpIncr:
		r.kind, r.delta = reqIncr, o.Delta
	default:
		r.err = errors.New("sider: unknown kind of operation")
	}
	return r
}
