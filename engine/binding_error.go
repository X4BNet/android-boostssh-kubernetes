package kubernetes

import "reflect"

// gomobile tracks error objects in an interface-keyed reference map. Slice-backed
// errors (notably Kubernetes drain aggregates) panic when inserted into that map.
// A pointer wrapper preserves Go error inspection and the complete Java message.
type bindingFailure struct{ cause error }

func (e *bindingFailure) Error() string { return e.cause.Error() }
func (e *bindingFailure) Unwrap() error { return e.cause }
func bindingError(err error) error {
	if err != nil && !reflect.ValueOf(err).Comparable() {
		return &bindingFailure{cause: err}
	}
	return err
}
