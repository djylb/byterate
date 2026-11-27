package byterate

import (
	"math"
	"net"
	"reflect"
	"slices"
)

// Abort ends the connection abnormally, so that its peer sees a cut instead
// of an end of data, and then closes the wrapper as Close does: a wrapped
// connection with a method Abort(cause error), such as a stream of a
// multiplexed connection, is aborted with cause; otherwise a wrapped
// connection with a method SetLinger(sec int) error, a *net.TCPConn, also
// beneath wrappers that return what they wrap from a NetConn method, gets
// SO_LINGER 0, so that its close sends RST instead of FIN. A connection
// with neither is just closed. Relays can call Abort through the same method set.
func (s *rateConn) Abort(cause error) {
	if s != nil && s.c != nil {
		abortBeneath(s.c, cause)
	}
	_ = s.Close()
}

func nilValue(v any) bool {
	if v == nil {
		return true
	}
	value := reflect.ValueOf(v)
	switch value.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan:
		return value.IsNil()
	default:
		return false
	}
}

// Keep the traversal local so socket wrappers have no external dependency.
// Prefer an explicit Abort anywhere in the chain over a linger fallback.
func abortBeneath(v any, cause error) {
	var seen []reflect.Value
	var linger interface{ SetLinger(sec int) error }
	for !nilValue(v) {
		value := reflect.ValueOf(v)
		if a, ok := v.(interface{ Abort(cause error) }); ok {
			a.Abort(cause)
			return
		}
		if linger == nil {
			linger, _ = v.(interface{ SetLinger(sec int) error })
		}
		wrapper, ok := v.(interface{ NetConn() net.Conn })
		if !ok {
			break
		}
		if slices.ContainsFunc(seen, func(prior reflect.Value) bool { return sameLink(prior, value) }) {
			break
		}
		seen = append(seen, value)
		v = wrapper.NetConn()
	}
	if linger != nil {
		_ = linger.SetLinger(0)
	}
}

// sameLink compares wrapper values without following pointers into live
// sockets or inspecting mutable slice or map contents.
func sameLink(a, b reflect.Value) bool {
	if a.Type() != b.Type() {
		return false
	}
	if a.Comparable() && b.Comparable() && a.Equal(b) {
		return true
	}
	switch a.Kind() {
	case reflect.Struct:
		for i := range a.NumField() {
			if !sameLink(a.Field(i), b.Field(i)) {
				return false
			}
		}
	case reflect.Array:
		for i := range a.Len() {
			if !sameLink(a.Index(i), b.Index(i)) {
				return false
			}
		}
	case reflect.Interface:
		if a.IsNil() || b.IsNil() {
			return a.IsNil() && b.IsNil()
		}
		return sameLink(a.Elem(), b.Elem())
	case reflect.Slice:
		return a.Pointer() == b.Pointer() && a.Len() == b.Len() && a.Cap() == b.Cap()
	case reflect.Float32, reflect.Float64:
		return math.Float64bits(a.Float()) == math.Float64bits(b.Float())
	case reflect.Complex64, reflect.Complex128:
		x, y := a.Complex(), b.Complex()
		return math.Float64bits(real(x)) == math.Float64bits(real(y)) && math.Float64bits(imag(x)) == math.Float64bits(imag(y))
	case reflect.Func:
		// Boxing a function field copies its closure reference. Comparing
		// these reflected references distinguishes captures at the same PC.
		typ := reflect.TypeFor[any]()
		return a.Convert(typ).Elem() == b.Convert(typ).Elem() //nolint:govet // The boxed references distinguish closures that share a code pointer.
	case reflect.Map:
		return a.Pointer() == b.Pointer()
	default:
		return false
	}
	return true
}

// Abort aborts the wrapped connection, as Conn's Abort does, and closes
// the wrapper; a datagram socket has no reset, so for one it only closes.
func (c *PacketConn) Abort(cause error) { c.s.Abort(cause) }
