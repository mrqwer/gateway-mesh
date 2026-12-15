package recon

import "sort"

// Mismatch is one record whose net effect on the ledger differs from what
// its owning service says it should be.
type Mismatch struct {
	ID               string
	Expected, Actual int64
}

// Diff compares, per record id, the net ledger amount the owning service
// expects (0 = "no money should have moved") with what the wallet ledger
// actually holds. In-flight records are skipped: their money may be
// legitimately half-way. Missing keys count as 0 on either side.
func Diff(expected, actual map[string]int64, inFlight map[string]bool) []Mismatch {
	var out []Mismatch
	seen := map[string]bool{}
	check := func(id string) {
		if seen[id] || inFlight[id] {
			return
		}
		seen[id] = true
		if e, a := expected[id], actual[id]; e != a {
			out = append(out, Mismatch{ID: id, Expected: e, Actual: a})
		}
	}
	for id := range expected {
		check(id)
	}
	for id := range actual {
		check(id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
