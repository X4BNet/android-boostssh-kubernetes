package kubernetes

import (
	"errors"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"
	"reflect"
	"testing"
)

type nestedValueError struct{ cause error }

func (e nestedValueError) Error() string { return e.cause.Error() }

func TestBindingErrorsAreHashableAndPreserveInspection(t *testing.T) {
	sentinel := errors.New("eviction blocked by fixture")
	aggregate := utilerrors.NewAggregate([]error{sentinel, errors.New("local data requires confirmation")})
	for _, original := range []error{nil, sentinel, aggregate, nestedValueError{cause: aggregate}} {
		safe := bindingError(original)
		if original == nil {
			if safe != nil {
				t.Fatal("nil changed")
			}
			continue
		}
		if safe.Error() != original.Error() {
			t.Fatal("Error details were lost")
		}
		if !reflect.ValueOf(safe).Comparable() {
			t.Fatal("gomobile reference map would panic")
		}
		refs := map[error]int{safe: 1}
		if refs[safe] != 1 {
			t.Fatal("Reference map lookup failed")
		}
	}
	if bindingError(sentinel) != sentinel {
		t.Fatal("Comparable API errors must retain their concrete type")
	}
	if !errors.Is(bindingError(aggregate), sentinel) {
		t.Fatal("Aggregate cause inspection was lost")
	}
}
