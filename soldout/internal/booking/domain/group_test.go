package domain

import "testing"

func TestFindSegment(t *testing.T) {
	seats := []Position{{ID: 4, Row: 2, Number: 1}, {ID: 2, Row: 1, Number: 2}, {ID: 1, Row: 1, Number: 1}, {ID: 3, Row: 1, Number: 4}, {ID: 5, Row: 2, Number: 2}, {ID: 6, Row: 2, Number: 3}, {ID: 7, Row: 2, Number: 4}}
	cases := []struct {
		n      int
		taken  map[int64]bool
		exists bool
		first  int64
	}{
		{1, nil, true, 1}, {2, nil, true, 1}, {3, nil, true, 4}, {4, nil, true, 4},
		{2, map[int64]bool{1: true, 4: true, 5: true}, true, 6},
		{4, map[int64]bool{4: true}, true, 0}, {0, nil, false, 0}, {5, nil, false, 0},
	}
	for _, c := range cases {
		got, exists := FindSegment(seats, c.taken, c.n)
		var first int64
		if len(got) > 0 {
			first = got[0].ID
		}
		if exists != c.exists || first != c.first {
			t.Errorf("n=%d taken=%v: first=%d exists=%v", c.n, c.taken, first, exists)
		}
	}
	gap := []Position{{ID: 1, Row: 1, Number: 1}, {ID: 2, Row: 1, Number: 3}, {ID: 3, Row: 2, Number: 4}}
	if _, ok := FindSegment(gap, nil, 2); ok {
		t.Fatal("отрезок пересёк разрыв или ряд")
	}
}

func TestCanHoldGroup(t *testing.T) {
	for _, c := range []struct {
		current, n int
		want       bool
	}{{0, 4, true}, {3, 1, true}, {3, 2, false}, {4, 1, false}, {0, 0, false}, {0, 5, false}} {
		if CanHoldGroup(c.current, c.n) != c.want {
			t.Errorf("%+v", c)
		}
	}
}
