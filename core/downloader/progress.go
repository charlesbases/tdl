package downloader

import "time"

type Progress interface {
	OnAdd(elem Elem)
	OnDownload(elem Elem, state ProgressState)
	OnDone(elem Elem, err error)
}

// RetryObserver is an optional extension of Progress for live stall and retry visibility.
type RetryObserver interface {
	OnRetry(elem Elem, state RetryState)
}

type ProgressState struct {
	Downloaded int64
	Total      int64
	Resumed    bool
}

type RetryState struct {
	Attempt      int
	TotalRetries int
	Err          error
	NextRetryIn  time.Duration
	StalledSince time.Time
}
