package groups

import (
	"slices"
	"strings"
	"testing"
)

// split fills each part up to syncBudget bytes, counting a group's name and
// 10 bytes an id, cuts a group across parts where it must, and puts at
// least one id in each.
// Guards I01.
func TestSplit(t *testing.T) {
	defer SetSyncBudget(61)()
	ids := func(n int) []uint64 {
		out := make([]uint64, n)
		for i := range out {
			out[i] = uint64(i + 1)
		}
		return out
	}
	for _, tc := range []struct {
		name    string
		byGroup map[string][]uint64
		want    [][]int // the ids of each Members, by part
	}{
		{"nothing", map[string][]uint64{}, nil},
		{"one part", map[string][]uint64{"g": ids(3)}, [][]int{{3}}},
		{"a budget filled to the byte", map[string][]uint64{"g": ids(12)}, [][]int{{6}, {6}}},
		{"one id more than fits", map[string][]uint64{"g": ids(7)}, [][]int{{6}, {1}}},
		{"two groups, the second cut", map[string][]uint64{"a": ids(3), "bb": ids(10)}, [][]int{{3, 2}, {5}, {3}}},
		{"room for one id", map[string][]uint64{"a": ids(4), "bb": ids(3)}, [][]int{{4, 1}, {2}}},
		{"a name longer than the budget", map[string][]uint64{strings.Repeat("x", 70): ids(2)}, [][]int{{1}, {1}}},
	} {
		var got [][]int
		for _, part := range split(tc.byGroup) {
			var sizes []int
			for _, ms := range part {
				sizes = append(sizes, len(ms.GetIds()))
			}
			got = append(got, sizes)
		}
		if !slices.EqualFunc(got, tc.want, slices.Equal[[]int]) {
			t.Fatalf("%s: parts %v, want %v", tc.name, got, tc.want)
		}
	}
}
