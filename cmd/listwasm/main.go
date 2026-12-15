//go:build js && wasm

package main

import (
	"errors"
	"math"
	"syscall/js"

	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/repl/hub"
)

var fields = [...]string{"name", "qty", "status", "note"}

func main() {
	b := &bridge{clients: map[int]*hub.Client{}, next: 1}
	js.Global().Set("crdtlistGo", b.object())
	// callbacks run while the page lives; returning from main would exit the
	// runtime
	select {}
}

// bridge needs no lock: JavaScript calls it from one thread.
type bridge struct {
	clients map[int]*hub.Client
	next    int
}

var errArg = errors.New("listwasm: bad argument")

var errHandle = errors.New("listwasm: unknown client handle")

func (b *bridge) object() js.Value {
	o := js.Global().Get("Object").New()
	set := func(name string, f func(args []js.Value) (any, error)) {
		o.Set(name, js.FuncOf(func(_ js.Value, args []js.Value) (result any) {
			// a panic would kill the go program and every later call would fail until
			// reload
			defer func() {
				if r := recover(); r != nil {
					result = jsError(name+": internal error", "")
				}
			}()
			v, err := f(args)
			if err != nil {
				return toJSError(err)
			}
			return v
		}))
	}
	set("newClient", b.newClient)
	set("loadClient", b.loadClient)
	set("save", b.withClient(func(c *hub.Client, _ []js.Value) (any, error) { return bytesToJS(c.Save()), nil }))
	set("connect", b.withClient(func(c *hub.Client, _ []js.Value) (any, error) { return msgsToJS(c.Connect()), nil }))
	set("receive", b.withClient(receive))
	set("addRecord", b.withClient(addRecord))
	set("deleteRecord", b.withClient(deleteRecord))
	set("editField", b.withClient(editField))
	set("moveRecord", b.withClient(moveRecord))
	set("view", b.withClient(func(c *hub.Client, _ []js.Value) (any, error) { return view(c), nil }))
	set("pending", b.withClient(func(c *hub.Client, _ []js.Value) (any, error) { return c.PendingCount(), nil }))
	set("synced", b.withClient(func(c *hub.Client, _ []js.Value) (any, error) { return c.Synced(), nil }))
	set("reset", b.withClient(func(c *hub.Client, _ []js.Value) (any, error) { c.Reset(); return js.Undefined(), nil }))
	set("free", b.free)
	return o
}

func (b *bridge) add(c *hub.Client) int {
	h := b.next
	b.next++
	b.clients[h] = c
	return h
}

func (b *bridge) newClient(args []js.Value) (any, error) {
	r, err := intArg(args, 0, 1, math.MaxUint32)
	if err != nil {
		return nil, err
	}
	return b.add(hub.NewClient(clock.ReplicaID(r))), nil
}

func (b *bridge) loadClient(args []js.Value) (any, error) {
	raw, err := bytesArg(args, 0)
	if err != nil {
		return nil, err
	}
	c, err := hub.LoadClient(raw)
	if err != nil {
		return nil, err
	}
	return b.add(c), nil
}

func (b *bridge) free(args []js.Value) (any, error) {
	h, err := intArg(args, 0, 1, math.MaxInt32)
	if err != nil {
		return nil, err
	}
	if _, ok := b.clients[h]; !ok {
		return nil, errHandle
	}
	delete(b.clients, h)
	return js.Undefined(), nil
}

func (b *bridge) withClient(f func(c *hub.Client, args []js.Value) (any, error)) func([]js.Value) (any, error) {
	return func(args []js.Value) (any, error) {
		h, err := intArg(args, 0, 1, math.MaxInt32)
		if err != nil {
			return nil, err
		}
		c, ok := b.clients[h]
		if !ok {
			return nil, errHandle
		}
		return f(c, args[1:])
	}
}

func receive(c *hub.Client, args []js.Value) (any, error) {
	raw, err := bytesArg(args, 0)
	if err != nil {
		return nil, err
	}
	m, err := hub.DecodeMsg(raw)
	if err != nil {
		return nil, err
	}
	out, err := c.Receive(m)
	if err != nil {
		return nil, err
	}
	return msgsToJS(out), nil
}

func addRecord(c *hub.Client, args []js.Value) (any, error) {
	pos, err := intArg(args, 0, 0, math.MaxInt32)
	if err != nil {
		return nil, err
	}
	name, err := stringArg(args, 1)
	if err != nil {
		return nil, err
	}
	return pushToJS(c.AddRecord(pos, []byte(name)))
}

func deleteRecord(c *hub.Client, args []js.Value) (any, error) {
	pos, err := intArg(args, 0, 0, math.MaxInt32)
	if err != nil {
		return nil, err
	}
	return pushToJS(c.DeleteRecord(pos))
}

func editField(c *hub.Client, args []js.Value) (any, error) {
	var s [3]string
	for i := range s {
		v, err := stringArg(args, i)
		if err != nil {
			return nil, err
		}
		s[i] = v
	}
	return pushToJS(c.EditField(s[0], s[1], []byte(s[2])))
}

func moveRecord(c *hub.Client, args []js.Value) (any, error) {
	from, err := intArg(args, 0, 0, math.MaxInt32)
	if err != nil {
		return nil, err
	}
	to, err := intArg(args, 1, 0, math.MaxInt32)
	if err != nil {
		return nil, err
	}
	return pushToJS(c.MoveRecord(from, to))
}

func view(c *hub.Client) js.Value {
	ids := c.Records()
	arr := js.Global().Get("Array").New(len(ids))
	for i, id := range ids {
		rec := js.Global().Get("Object").New()
		rec.Set("id", id)
		for _, f := range fields {
			v, _ := c.Field(id, f)
			rec.Set(f, string(v))
		}
		arr.SetIndex(i, rec)
	}
	return arr
}

func arg(args []js.Value, i int) (js.Value, error) {
	if i >= len(args) {
		return js.Undefined(), errArg
	}
	return args[i], nil
}

func intArg(args []js.Value, i, lo, hi int) (int, error) {
	v, err := arg(args, i)
	if err != nil {
		return 0, err
	}
	if v.Type() != js.TypeNumber {
		return 0, errArg
	}
	f := v.Float()
	if f != math.Trunc(f) || f < float64(lo) || f > float64(hi) {
		return 0, errArg
	}
	return int(f), nil
}

func stringArg(args []js.Value, i int) (string, error) {
	v, err := arg(args, i)
	if err != nil {
		return "", err
	}
	if v.Type() != js.TypeString {
		return "", errArg
	}
	return v.String(), nil
}

func bytesArg(args []js.Value, i int) ([]byte, error) {
	v, err := arg(args, i)
	if err != nil {
		return nil, err
	}
	if v.Type() != js.TypeObject || !v.InstanceOf(js.Global().Get("Uint8Array")) {
		return nil, errArg
	}
	b := make([]byte, v.Length())
	js.CopyBytesToGo(b, v)
	return b, nil
}

func bytesToJS(b []byte) js.Value {
	a := js.Global().Get("Uint8Array").New(len(b))
	js.CopyBytesToJS(a, b)
	return a
}

func msgsToJS(ms []hub.Msg) js.Value {
	arr := js.Global().Get("Array").New(len(ms))
	for i, m := range ms {
		arr.SetIndex(i, bytesToJS(m.Encode()))
	}
	return arr
}

func pushToJS(p hub.Push, err error) (any, error) {
	if err != nil {
		return nil, err
	}
	return bytesToJS(p.Encode()), nil
}

func toJSError(err error) js.Value {
	var re *hub.RemoteError
	if errors.As(err, &re) {
		return jsError(err.Error(), re.Code.String())
	}
	return jsError(err.Error(), "")
}

func jsError(msg, code string) js.Value {
	e := js.Global().Get("Error").New(msg)
	if code != "" {
		e.Set("code", code)
	}
	return e
}
