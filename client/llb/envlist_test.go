package llb

import (
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEnvList(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // reproducible test input
	names := []string{"A", "B", "C", "D", ""}

	for range 500 {
		env := &EnvList{}
		want := map[string]string{}
		var order []string // keys in order of their latest assignment
		for range r.IntN(12) {
			k := names[r.IntN(len(names))]
			order = slices.DeleteFunc(order, func(s string) bool { return s == k })
			if r.IntN(4) == 0 {
				deleted := env.Delete(k)
				env = &deleted
				delete(want, k)
				continue
			}
			v := names[r.IntN(len(names))]
			env = env.AddOrReplace(k, v)
			want[k] = v
			order = append(order, k)
		}

		check := func() {
			for _, k := range names {
				v, ok := env.Get(k)
				wantV, wantOK := want[k]
				require.Equal(t, wantOK, ok, "key %q", k)
				require.Equal(t, wantV, v, "key %q", k)
			}
		}
		check() // scanning the list
		check() // past maxEnvScans lookups, from the map
		require.Equal(t, len(order), len(env.Keys()))
		var arr []string
		for _, k := range order {
			arr = append(arr, k+"="+want[k])
		}
		require.ElementsMatch(t, arr, env.ToArray())
		if len(order) > 0 {
			require.Equal(t, order, env.Keys())
		}
		check() // after Keys
	}
}
