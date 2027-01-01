package common

import (
	"sync/atomic"
	"time"
)

// ManifestStats is owned by one host attempt, including any transfers that
// outlive its scan. Worker times overlap; they are not job elapsed times.
type ManifestStats struct {
	Started     time.Time
	OnFirstPart func(transfers int)

	SourceFiles, SourceDirs, ActiveDirs, RootsSubmitted atomic.Int64
	SourceNS, RootWaitNS, TargetWaitNS, TargetListNS    atomic.Int64
	Lookups, LookupNS, Heads, Lists, PropertyGets       atomic.Int64
	ComparePlanNS, Unchanged, UnchangedDirs             atomic.Int64
	PlannedFiles, PlannedMetadata, PlannedDirs          atomic.Int64
	Parts, DispatchNS, FirstPartNS, FinalPartNS         atomic.Int64
	FilesDone, BytesDone, MetadataDone, DirsDone        atomic.Int64
	FirstSuccessNS, LastSuccessNS                       atomic.Int64
}

func (s *ManifestStats) CountSource(kind EntityType) {
	switch kind {
	case EEntityType.File(), EEntityType.Hardlink():
		s.SourceFiles.Add(1)
	case EEntityType.Folder():
		s.SourceDirs.Add(1)
	}
}

func (s *ManifestStats) CountPlanned(kind EntityType) {
	switch kind {
	case EEntityType.File(), EEntityType.Hardlink():
		s.PlannedFiles.Add(1)
	case EEntityType.FileProperties():
		s.PlannedMetadata.Add(1)
	case EEntityType.Folder():
		s.PlannedDirs.Add(1)
	}
}

// RecordSuccess counts logical payload only, never attempts, skipped work,
// directory properties, or bytes restored from an earlier plan.
func (s *ManifestStats) RecordSuccess(kind EntityType, size int64) {
	switch kind {
	case EEntityType.File(), EEntityType.Hardlink():
		s.FilesDone.Add(1)
		s.BytesDone.Add(size)
	case EEntityType.FileProperties():
		s.MetadataDone.Add(1)
	case EEntityType.Folder():
		s.DirsDone.Add(1)
	}
	elapsed := time.Since(s.Started).Nanoseconds()
	s.FirstSuccessNS.CompareAndSwap(0, elapsed)
	for last := s.LastSuccessNS.Load(); elapsed > last; last = s.LastSuccessNS.Load() {
		if s.LastSuccessNS.CompareAndSwap(last, elapsed) {
			break
		}
	}
}
