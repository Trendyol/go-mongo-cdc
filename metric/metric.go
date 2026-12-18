package metric

import (
	"sync/atomic"
	"time"
)

type Metric interface {
	Database() string
	Collection() string

	IncInsertTotal()
	IncUpdateTotal()
	IncDeleteTotal()
	IncReplaceTotal()

	SetCDCLatency(latencyMs int64)

	IncCheckpointSaveTotal()
	IncCheckpointSaveErrorTotal()
	SetCheckpointSaveLatency(latencyMs int64)

	IncBootstrapDocumentTotal()
	SetBootstrapStatus(isActive bool)
	IncBootstrapActive()
	DecBootstrapActive()

	IncPartitionAcquireTotal()
	IncPartitionReleaseTotal()
	SetActivePartitionCount(count int)

	IncResumeTokenExpiredTotal()
	IncChangeStreamErrorTotal()
	IncChangeStreamRestartTotal()

	SetLastEventTime(t time.Time)
	SetListenerLatency(latencyNs int64)
	SetLastCheckpointTime(t time.Time)
	IncListenerErrorTotal()
	IncPartitionRebalanceTotal()

	SetReady(ready bool)
	IsReady() bool

	GetInsertTotal() int64
	GetUpdateTotal() int64
	GetDeleteTotal() int64
	GetReplaceTotal() int64
	GetCDCLatency() int64
	GetCheckpointSaveTotal() int64
	GetCheckpointSaveErrorTotal() int64
	GetCheckpointSaveLatency() int64
	GetBootstrapDocumentTotal() int64
	GetBootstrapStatus() bool
	GetActivePartitionCount() int
	GetPartitionAcquireTotal() int64
	GetPartitionReleaseTotal() int64
	GetResumeTokenExpiredTotal() int64
	GetChangeStreamErrorTotal() int64
	GetChangeStreamRestartTotal() int64
	GetLastEventTime() int64
	GetListenerLatency() int64
	GetLastCheckpointTime() int64
	GetListenerErrorTotal() int64
	GetPartitionRebalanceTotal() int64
}

type metric struct {
	database   string
	collection string

	insertTotal  atomic.Int64
	updateTotal  atomic.Int64
	deleteTotal  atomic.Int64
	replaceTotal atomic.Int64

	cdcLatency atomic.Int64

	checkpointSaveTotal      atomic.Int64
	checkpointSaveErrorTotal atomic.Int64
	checkpointSaveLatency    atomic.Int64

	bootstrapDocumentTotal atomic.Int64
	bootstrapActiveCount   atomic.Int64

	activePartitionCount  atomic.Int64
	partitionAcquireTotal atomic.Int64
	partitionReleaseTotal atomic.Int64

	resumeTokenExpiredTotal  atomic.Int64
	changeStreamErrorTotal   atomic.Int64
	changeStreamRestartTotal atomic.Int64

	lastEventTime           atomic.Int64
	listenerLatency         atomic.Int64
	lastCheckpointTime      atomic.Int64
	listenerErrorTotal      atomic.Int64
	partitionRebalanceTotal atomic.Int64

	ready atomic.Bool
}

func NewMetric(database, collection string) Metric {
	return &metric{
		database:   database,
		collection: collection,
	}
}

func (m *metric) Database() string   { return m.database }
func (m *metric) Collection() string { return m.collection }

func (m *metric) IncInsertTotal()  { m.insertTotal.Add(1) }
func (m *metric) IncUpdateTotal()  { m.updateTotal.Add(1) }
func (m *metric) IncDeleteTotal()  { m.deleteTotal.Add(1) }
func (m *metric) IncReplaceTotal() { m.replaceTotal.Add(1) }

func (m *metric) SetCDCLatency(latencyMs int64) { m.cdcLatency.Store(latencyMs) }

func (m *metric) IncCheckpointSaveTotal()                  { m.checkpointSaveTotal.Add(1) }
func (m *metric) IncCheckpointSaveErrorTotal()             { m.checkpointSaveErrorTotal.Add(1) }
func (m *metric) SetCheckpointSaveLatency(latencyMs int64) { m.checkpointSaveLatency.Store(latencyMs) }

func (m *metric) IncBootstrapDocumentTotal() { m.bootstrapDocumentTotal.Add(1) }
func (m *metric) IncBootstrapActive()        { m.bootstrapActiveCount.Add(1) }
func (m *metric) DecBootstrapActive() {
	for {
		cur := m.bootstrapActiveCount.Load()
		if cur <= 0 {
			return
		}
		if m.bootstrapActiveCount.CompareAndSwap(cur, cur-1) {
			return
		}
	}
}

func (m *metric) SetBootstrapStatus(isActive bool) {
	if isActive {
		m.bootstrapActiveCount.Store(1)
	} else {
		m.bootstrapActiveCount.Store(0)
	}
}

func (m *metric) IncPartitionAcquireTotal()         { m.partitionAcquireTotal.Add(1) }
func (m *metric) IncPartitionReleaseTotal()         { m.partitionReleaseTotal.Add(1) }
func (m *metric) SetActivePartitionCount(count int) { m.activePartitionCount.Store(int64(count)) }

func (m *metric) IncResumeTokenExpiredTotal()  { m.resumeTokenExpiredTotal.Add(1) }
func (m *metric) IncChangeStreamErrorTotal()   { m.changeStreamErrorTotal.Add(1) }
func (m *metric) IncChangeStreamRestartTotal() { m.changeStreamRestartTotal.Add(1) }

func (m *metric) SetLastEventTime(t time.Time)       { m.lastEventTime.Store(t.Unix()) }
func (m *metric) SetListenerLatency(latencyNs int64) { m.listenerLatency.Store(latencyNs) }
func (m *metric) SetLastCheckpointTime(t time.Time)  { m.lastCheckpointTime.Store(t.Unix()) }
func (m *metric) IncListenerErrorTotal()             { m.listenerErrorTotal.Add(1) }
func (m *metric) IncPartitionRebalanceTotal()        { m.partitionRebalanceTotal.Add(1) }

func (m *metric) SetReady(ready bool) { m.ready.Store(ready) }
func (m *metric) IsReady() bool       { return m.ready.Load() }

func (m *metric) GetInsertTotal() int64              { return m.insertTotal.Load() }
func (m *metric) GetUpdateTotal() int64              { return m.updateTotal.Load() }
func (m *metric) GetDeleteTotal() int64              { return m.deleteTotal.Load() }
func (m *metric) GetReplaceTotal() int64             { return m.replaceTotal.Load() }
func (m *metric) GetCDCLatency() int64               { return m.cdcLatency.Load() }
func (m *metric) GetCheckpointSaveTotal() int64      { return m.checkpointSaveTotal.Load() }
func (m *metric) GetCheckpointSaveErrorTotal() int64 { return m.checkpointSaveErrorTotal.Load() }
func (m *metric) GetCheckpointSaveLatency() int64    { return m.checkpointSaveLatency.Load() }
func (m *metric) GetBootstrapDocumentTotal() int64   { return m.bootstrapDocumentTotal.Load() }
func (m *metric) GetBootstrapStatus() bool           { return m.bootstrapActiveCount.Load() > 0 }
func (m *metric) GetActivePartitionCount() int       { return int(m.activePartitionCount.Load()) }
func (m *metric) GetPartitionAcquireTotal() int64    { return m.partitionAcquireTotal.Load() }
func (m *metric) GetPartitionReleaseTotal() int64    { return m.partitionReleaseTotal.Load() }
func (m *metric) GetResumeTokenExpiredTotal() int64  { return m.resumeTokenExpiredTotal.Load() }
func (m *metric) GetChangeStreamErrorTotal() int64   { return m.changeStreamErrorTotal.Load() }
func (m *metric) GetChangeStreamRestartTotal() int64 { return m.changeStreamRestartTotal.Load() }
func (m *metric) GetLastEventTime() int64            { return m.lastEventTime.Load() }
func (m *metric) GetListenerLatency() int64          { return m.listenerLatency.Load() }
func (m *metric) GetLastCheckpointTime() int64       { return m.lastCheckpointTime.Load() }
func (m *metric) GetListenerErrorTotal() int64       { return m.listenerErrorTotal.Load() }
func (m *metric) GetPartitionRebalanceTotal() int64  { return m.partitionRebalanceTotal.Load() }
