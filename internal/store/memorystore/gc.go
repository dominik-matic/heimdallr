package memorystore

// Reserved for shared GC infrastructure once we extract the sweeper pattern
// across stores. Currently each store has its own gc goroutine and sweep
// method, which is duplicated work. Plan: extract the common ticker + select +
// sweep callback shape into something reusable here, ideally alongside the
// sharded-locking refactor.
