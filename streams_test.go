package streams_test

import (
	"errors"
	"iter"
	"maps"
	"math"
	"slices"
	"strconv"
	"testing"

	"github.com/dkoshenkov/streams/v2"
)

func TestSources(t *testing.T) {
	users := []string{"Ada"}
	byID := map[int]string{42: "Ada"}
	if got := streams.From(slices.Values(users)).Collect(); !slices.Equal(got, users) {
		t.Fatal(got)
	}
	if got := streams.From(maps.Values(byID)).Collect(); !slices.Equal(got, users) {
		t.Fatal(got)
	}
	if got := streams.From(maps.Keys(byID)).Collect(); !slices.Equal(got, []int{42}) {
		t.Fatal(got)
	}
	want := []streams.Entry[int, string]{{Key: 42, Value: "Ada"}}
	if got := streams.From2(maps.All(byID)).Collect(); !slices.Equal(got, want) {
		t.Fatal(got)
	}
}

func TestFromSlice(t *testing.T) {
	type names []string
	items := names{"Ada", "Zoe"}
	s := streams.FromSlice(items)
	for _, name := range []string{"Amy", "Eve"} {
		items[0] = name
		if got := s.Collect(); !slices.Equal(got, items) {
			t.Fatalf("got %v, want %v", got, items)
		}
	}
	for _, empty := range []names{nil, {}} {
		if got := streams.FromSlice(empty).Collect(); got != nil {
			t.Fatalf("empty slice produced %#v", got)
		}
	}
}

type counter struct{ visits int }

func (c *counter) All() iter.Seq[int] {
	return func(yield func(int) bool) {
		for i := range 10 {
			c.visits++
			if !yield(i) {
				return
			}
		}
	}
}

func TestLazyChain(t *testing.T) {
	var c counter
	s := streams.From(c.All()).
		Filter(func(i int) bool { return i%2 == 0 }).
		Map(strconv.Itoa).
		Take(2)
	if c.visits != 0 {
		t.Fatal("source visited before iteration")
	}
	for pass := 1; pass <= 2; pass++ {
		got := s.Collect()
		if !slices.Equal(got, []string{"0", "2"}) || c.visits != 3*pass {
			t.Fatalf("pass %d: got %v after %d visits", pass, got, c.visits)
		}
	}
	for _, n := range []int{0, -1} {
		if got := s.Take(n).Collect(); got != nil || c.visits != 6 {
			t.Fatalf("Take(%d): got %v after %d visits", n, got, c.visits)
		}
	}
	visitsBeforeRange := c.visits
	for first := range s {
		if first != "0" || c.visits != visitsBeforeRange+1 {
			t.Fatalf("first output: got %q after %d visits, want \"0\" after 1 visit", first, c.visits-visitsBeforeRange)
		}
		break
	}
	if got := c.visits - visitsBeforeRange; got != 1 {
		t.Fatalf("early break: got %d visits, want 1", got)
	}
}

func TestFilterMapFlatMapSkip(t *testing.T) {
	words := map[int]string{1: "", 2: "abc", 3: "de"}
	lookup := func(i int) (string, bool) {
		word, ok := words[i]
		return word, ok
	}
	var expanded []string
	innerVisits := 0
	letters := func(word string) iter.Seq[rune] {
		expanded = append(expanded, word)
		return func(yield func(rune) bool) {
			for _, r := range word {
				innerVisits++
				if !yield(r) {
					return
				}
			}
		}
	}
	src := &counter{}
	page := streams.From(src.All()).FilterMap(lookup).FlatMap(letters).Skip(1).Take(3)
	if src.visits != 0 || len(expanded) != 0 {
		t.Fatal("source visited before iteration")
	}
	for pass := 1; pass <= 2; pass++ {
		expanded = nil
		if got := string(page.Collect()); got != "bcd" {
			t.Fatalf("got %q, want bcd", got)
		}
		if !slices.Equal(expanded, []string{"", "abc", "de"}) ||
			src.visits != 4*pass || innerVisits != 4*pass {
			t.Fatalf("expanded %v, visits (outer, inner) = (%d, %d)", expanded, src.visits, innerVisits)
		}
	}
}

func TestFindAnyAll(t *testing.T) {
	var c counter
	s := streams.From(c.All())
	isTwo := func(v int) bool { return v == 2 }
	if v, ok := s.Find(isTwo); !ok || v != 2 || c.visits != 3 {
		t.Fatalf("Find returned (%d, %t) after %d visits", v, ok, c.visits)
	}
	c.visits = 0
	if !s.Any(isTwo) || c.visits != 3 {
		t.Fatalf("Any failed after %d visits", c.visits)
	}
	c.visits = 0
	if s.Any(func(i int) bool { return i < 0 }) || c.visits != 10 {
		t.Fatalf("Any should exhaust the source on a miss, got %d visits", c.visits)
	}
	c.visits = 0
	if s.All(func(v int) bool { return v < 2 }) || c.visits != 3 {
		t.Fatalf("All failed after %d visits", c.visits)
	}
	empty := s.Take(0)
	if v, ok := empty.Find(isTwo); ok || v != 0 || empty.Any(isTwo) || !empty.All(isTwo) {
		t.Fatal("unexpected search result for empty stream")
	}
}

func TestCountAndFold(t *testing.T) {
	s := streams.From(slices.Values([]int{1, 2, 3}))
	appendDigit := func(prefix string, n int) string { return prefix + strconv.Itoa(n) }
	if got := s.Skip(-1).Fold("#", appendDigit); got != "#123" {
		t.Fatalf("Fold returned %q", got)
	}
	if got := s.Skip(4).Fold("#", appendDigit); got != "#" {
		t.Fatalf("empty Fold returned %q", got)
	}
	if s.Count() != 3 || s.Skip(3).Count() != 0 {
		t.Fatal("unexpected count")
	}
}

func TestDistinctSortedGroups(t *testing.T) {
	type user struct {
		id   int
		name string
		team string
	}
	users := []user{
		{1, "Zoe", "red"},
		{2, "Ada", "blue"},
		{3, "Ada", "red"},
		{1, "Amy", "blue"},
		{4, "Ada", "red"},
	}
	team := func(u user) string { return u.team }
	s := streams.From(slices.Values(users)).
		DistinctBy(func(u user) int { return u.id }).
		SortedBy(func(u user) string { return u.name })
	groups := s.GroupBy(team)
	if len(groups) != 2 || !slices.Equal(groups["red"], []user{users[2], users[4], users[0]}) ||
		!slices.Equal(groups["blue"], []user{users[1]}) {
		t.Fatal(groups)
	}
	empty := s.Take(0).GroupBy(team)
	if empty == nil || len(empty) != 0 {
		t.Fatalf("empty GroupBy returned %#v", empty)
	}
}

func TestDistinctAndSortedTraversal(t *testing.T) {
	var c counter
	distinct := streams.From(c.All()).DistinctBy(func(n int) int { return n / 2 })
	sorted := distinct.SortedBy(func(n int) int { return -n })
	if c.visits != 0 {
		t.Fatal("source visited before iteration")
	}
	for pass := 1; pass <= 2; pass++ {
		if got := distinct.Take(2).Collect(); !slices.Equal(got, []int{0, 2}) || c.visits != 3*pass {
			t.Fatalf("distinct pass %d: got %v after %d visits", pass, got, c.visits)
		}
	}
	c.visits = 0
	if got := sorted.Take(1).Collect(); !slices.Equal(got, []int{8}) || c.visits != 10 {
		t.Fatalf("sorted: got %v after %d visits", got, c.visits)
	}
}

func TestCollectSortedBy(t *testing.T) {
	input := []string{"two", "bb", "a", "one", "cc", "d"}
	original := slices.Clone(input)
	s := streams.FromSlice(input)
	for range 2 {
		var calls []string
		got := s.CollectSortedBy(func(v string) int {
			calls = append(calls, v)
			return len(v)
		})
		if !slices.Equal(calls, original) {
			t.Fatalf("key calls %v, want %v", calls, original)
		}
		if want := []string{"a", "d", "bb", "cc", "two", "one"}; !slices.Equal(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
		got[0] = "changed"
		if !slices.Equal(input, original) {
			t.Fatalf("source changed to %v", input)
		}
	}
}

func TestCollectSortedByEmptyAndSingleton(t *testing.T) {
	calls := 0
	key := func(v int) int {
		calls++
		return v
	}
	s := streams.FromSlice([]int{42})
	if got := s.Take(0).CollectSortedBy(key); got != nil || calls != 0 {
		t.Fatalf("empty stream returned %#v after %d key calls", got, calls)
	}
	if got := s.CollectSortedBy(key); !slices.Equal(got, []int{42}) || calls != 1 {
		t.Fatalf("singleton returned %v after %d key calls", got, calls)
	}
}

func TestCollectSortedByNaN(t *testing.T) {
	keys := []float64{2, math.NaN(), 1, math.NaN(), 1}
	got := streams.FromSlice([]int{0, 1, 2, 3, 4}).CollectSortedBy(func(i int) float64 { return keys[i] })
	if !slices.Equal(got, []int{1, 3, 2, 4, 0}) {
		t.Fatalf("unexpected order for NaN and equal keys: %v", got)
	}
}

func TestKeyAggregatesAndPartition(t *testing.T) {
	s := streams.From(slices.Values([]string{"one", "four", "five", "a", "b"}))
	length := func(word string) int { return len(word) }
	if got, ok := s.MinBy(length); !ok || got != "a" {
		t.Fatalf("MinBy: %q, %t", got, ok)
	}
	if got, ok := s.MaxBy(length); !ok || got != "four" {
		t.Fatalf("MaxBy: %q, %t", got, ok)
	}
	if got := s.CountBy(length); !maps.Equal(got, map[int]int{1: 2, 3: 1, 4: 2}) {
		t.Fatal(got)
	}
	short, long := s.Partition(func(word string) bool { return len(word) <= 3 })
	if !slices.Equal(short, []string{"one", "a", "b"}) || !slices.Equal(long, []string{"four", "five"}) {
		t.Fatal(short, long)
	}
	empty := s.Take(0)
	minimum, hasMin := empty.MinBy(length)
	maximum, hasMax := empty.MaxBy(length)
	if minimum != "" || hasMin || maximum != "" || hasMax || len(empty.CountBy(length)) != 0 {
		t.Fatal("unexpected empty aggregate")
	}
}

func TestPrefixesAndChain(t *testing.T) {
	source := streams.From(slices.Values([]int{0, 0, 2, 0, 3, 4}))
	var calls int
	body := source.SkipWhile(func(n int) bool {
		calls++
		return n == 0
	}).TakeWhile(func(n int) bool { return n < 3 })
	var tail counter
	chain := body.Chain(streams.From(tail.All()))
	if got := chain.Take(2).Collect(); !slices.Equal(got, []int{2, 0}) || tail.visits != 0 || calls != 3 {
		t.Fatalf("first pass: %v, tail visits %d, predicate calls %d", got, tail.visits, calls)
	}
	if got := chain.Take(4).Collect(); !slices.Equal(got, []int{2, 0, 0, 1}) || tail.visits != 2 || calls != 6 {
		t.Fatalf("second pass: %v, tail visits %d, predicate calls %d", got, tail.visits, calls)
	}
}

func TestTryForEach(t *testing.T) {
	var c counter
	failure := errors.New("stop")
	err := streams.From(c.All()).TryForEach(func(n int) error {
		if n == 2 {
			return failure
		}
		return nil
	})
	if err != failure || c.visits != 3 {
		t.Fatalf("got %v after %d visits", err, c.visits)
	}
	if err := streams.From(c.All()).TryForEach(func(int) error { return nil }); err != nil || c.visits != 13 {
		t.Fatalf("got %v after %d total visits", err, c.visits)
	}
}

func TestZip(t *testing.T) {
	names := streams.From(slices.Values([]string{"a", "b", "c"}))
	active := 0
	var c counter
	scores := streams.From(func(yield func(int) bool) {
		active++
		defer func() { active-- }()
		c.All()(yield)
	})
	want := []streams.Entry[string, int]{{Key: "a", Value: 0}, {Key: "b", Value: 1}}
	zipped := streams.Zip(names, scores)
	if got := zipped.Take(2).Collect(); !slices.Equal(got, want) || c.visits != 2 || active != 0 {
		t.Fatalf("early stop: %v, visits %d, active %d", got, c.visits, active)
	}
	if got := zipped.Count(); got != 3 || c.visits != 5 || active != 0 {
		t.Fatalf("left exhausted: %d pairs, visits %d, active %d", got, c.visits, active)
	}
	if got := streams.Zip(names, scores.Take(2)).Collect(); !slices.Equal(got, want) || active != 0 {
		t.Fatalf("right exhausted: %v, active %d", got, active)
	}
	if got := streams.Zip(names.Take(0), scores).Count(); got != 0 || c.visits != 7 {
		t.Fatalf("empty left: %d pairs, visits %d", got, c.visits)
	}
}
