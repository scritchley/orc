package orc

import (
	"sort"
	"time"

	"github.com/wgzhao/orc-go/proto"
)

type statisticsMap map[int]ColumnStatistics

func NewColumnStatistics(category Category) ColumnStatistics {
	switch category {
	case CategoryByte, CategoryShort, CategoryInt, CategoryLong:
		return NewIntegerStatistics()
	case CategoryString, CategoryVarchar, CategoryChar:
		return NewStringStatistics()
	case CategoryBoolean:
		return NewBucketStatistics()
	case CategoryTimestamp:
		return NewTimestampStatistics()
	default:
		return NewBaseStatistics()
	}
}

func (e statisticsMap) add(id int, stats ColumnStatistics) {
	if _, ok := e[id]; ok {
		e[id].Merge(stats)
	} else {
		e[id] = stats
	}
}

func (e statisticsMap) reset() {
	for k := range e {
		delete(e, k)
	}
}

func (e statisticsMap) statistics() []*proto.ColumnStatistics {
	if len(e) == 0 {
		return []*proto.ColumnStatistics{}
	}
	maxID := -1
	for id := range e {
		if id > maxID {
			maxID = id
		}
	}
	if maxID < 0 {
		return []*proto.ColumnStatistics{}
	}
	statistics := make([]*proto.ColumnStatistics, maxID+1)
	for id := range e {
		if id >= 0 {
			statistics[id] = e[id].Statistics()
		}
	}
	for i := range statistics {
		if statistics[i] == nil {
			statistics[i] = NewBaseStatistics().Statistics()
		}
	}
	return statistics
}

func (e statisticsMap) merge(other statisticsMap) {
	for i := range other {
		if _, ok := e[i]; ok {
			e[i].Merge(other[i])
		} else {
			e[i] = other[i]
		}
	}
}

func (e statisticsMap) forEach(fn func(i int, c ColumnStatistics)) {
	ids := make([]int, 0, len(e))
	for id := range e {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	for _, id := range ids {
		fn(id, e[id])
	}
}

type ColumnStatistics interface {
	Statistics() *proto.ColumnStatistics
	Add(value interface{})
	Merge(other ColumnStatistics)
	Reset()
}

type BaseStatistics struct {
	*proto.ColumnStatistics
}

func NewBaseStatistics() BaseStatistics {
	var hasNull bool
	var numValues uint64
	return BaseStatistics{
		&proto.ColumnStatistics{
			NumberOfValues: &numValues,
			HasNull:        &hasNull,
		},
	}
}

func (b BaseStatistics) Add(value interface{}) {
	if value == nil {
		*b.HasNull = true
		return
	}
	*b.ColumnStatistics.NumberOfValues = b.GetNumberOfValues() + 1
}

func baseStatisticsOf(other ColumnStatistics) (BaseStatistics, bool) {
	switch o := other.(type) {
	case BaseStatistics:
		return o, true
	case *BaseStatistics:
		if o != nil {
			return *o, true
		}
	case *IntegerStatistics:
		if o != nil {
			return o.BaseStatistics, true
		}
	case *StringStatistics:
		if o != nil {
			return o.BaseStatistics, true
		}
	case *BucketStatistics:
		if o != nil {
			return o.BaseStatistics, true
		}
	case *TimestampStatistics:
		if o != nil {
			return o.BaseStatistics, true
		}
	}
	return BaseStatistics{}, false
}

func (b BaseStatistics) Merge(other ColumnStatistics) {
	bs, ok := baseStatisticsOf(other)
	if !ok {
		return
	}
	*b.NumberOfValues = b.GetNumberOfValues() + bs.GetNumberOfValues()
	if bs.GetHasNull() {
		*b.HasNull = true
	}
}

func (b BaseStatistics) Statistics() *proto.ColumnStatistics {
	return b.ColumnStatistics
}

type IntegerStatistics struct {
	BaseStatistics
	minSet bool
}

func (i *IntegerStatistics) Merge(other ColumnStatistics) {
	if is, ok := other.(*IntegerStatistics); ok {
		if is.IntStatistics.Maximum != nil && (i.IntStatistics.Maximum == nil || *is.IntStatistics.Maximum > *i.IntStatistics.Maximum) {
			v := *is.IntStatistics.Maximum
			i.IntStatistics.Maximum = &v
		}
		if is.IntStatistics.Minimum != nil && (!i.minSet || *is.IntStatistics.Minimum < *i.IntStatistics.Minimum) {
			v := *is.IntStatistics.Minimum
			i.IntStatistics.Minimum = &v
			i.minSet = true
		}
		if i.IntStatistics.Sum == nil {
			zero := int64(0)
			i.IntStatistics.Sum = &zero
		}
		*i.IntStatistics.Sum += is.IntStatistics.GetSum()
		i.BaseStatistics.Merge(is.BaseStatistics)
	}
}

func (i *IntegerStatistics) Add(value interface{}) {
	var val int64
	var ok bool
	switch v := value.(type) {
	case int64:
		val, ok = v, true
	case int32:
		val, ok = int64(v), true
	case int16:
		val, ok = int64(v), true
	case int8:
		val, ok = int64(v), true
	case int:
		val, ok = int64(v), true
	case uint8:
		val, ok = int64(v), true
	case uint16:
		val, ok = int64(v), true
	case uint32:
		val, ok = int64(v), true
	case uint64:
		if v <= uint64(^uint64(0)>>1) {
			val, ok = int64(v), true
		}
	}
	if ok {
		if i.IntStatistics.Maximum == nil || val > *i.IntStatistics.Maximum {
			valCopy := val
			i.IntStatistics.Maximum = &valCopy
		}
		if !i.minSet || val < *i.IntStatistics.Minimum {
			valCopy := val
			i.IntStatistics.Minimum = &valCopy
			i.minSet = true
		}
		if i.IntStatistics.Sum == nil {
			zero := int64(0)
			i.IntStatistics.Sum = &zero
		}
		*i.IntStatistics.Sum += val
	}
	i.BaseStatistics.Add(value)
}

func (i *IntegerStatistics) Statistics() *proto.ColumnStatistics {
	return i.ColumnStatistics
}

func (i *IntegerStatistics) Reset() {
	*i = *NewIntegerStatistics()
}

func NewIntegerStatistics() *IntegerStatistics {
	base := NewBaseStatistics()
	var sumValue int64
	base.IntStatistics = &proto.IntegerStatistics{
		Sum: &sumValue,
	}
	return &IntegerStatistics{
		BaseStatistics: base,
	}
}

type StringStatistics struct {
	BaseStatistics
	minSet bool
}

func NewStringStatistics() *StringStatistics {
	base := NewBaseStatistics()
	var sumValue int64
	base.StringStatistics = &proto.StringStatistics{
		Sum: &sumValue,
	}
	return &StringStatistics{
		BaseStatistics: base,
	}
}

func (s *StringStatistics) Merge(other ColumnStatistics) {
	if ss, ok := other.(*StringStatistics); ok {
		if ss.StringStatistics.Maximum != nil && (s.StringStatistics.Maximum == nil || *ss.StringStatistics.Maximum > *s.StringStatistics.Maximum) {
			v := *ss.StringStatistics.Maximum
			s.StringStatistics.Maximum = &v
		}
		if ss.StringStatistics.Minimum != nil && (!s.minSet || *ss.StringStatistics.Minimum < *s.StringStatistics.Minimum) {
			v := *ss.StringStatistics.Minimum
			s.StringStatistics.Minimum = &v
			s.minSet = true
		}
		if s.StringStatistics.Sum == nil {
			zero := int64(0)
			s.StringStatistics.Sum = &zero
		}
		*s.StringStatistics.Sum += ss.StringStatistics.GetSum()
		s.BaseStatistics.Merge(ss.BaseStatistics)
	}
}

func (s *StringStatistics) Add(value interface{}) {
	if val, ok := value.(string); ok {
		if s.StringStatistics.Maximum == nil || val > *s.StringStatistics.Maximum {
			valCopy := val
			s.StringStatistics.Maximum = &valCopy
		}
		if !s.minSet || val < *s.StringStatistics.Minimum {
			valCopy := val
			s.StringStatistics.Minimum = &valCopy
			s.minSet = true
		}
		if s.StringStatistics.Sum == nil {
			zero := int64(0)
			s.StringStatistics.Sum = &zero
		}
		*s.StringStatistics.Sum += int64(len(val))
	}
	s.BaseStatistics.Add(value)
}

func (s *StringStatistics) Reset() {
	*s = *NewStringStatistics()
}

func (s *StringStatistics) Statistics() *proto.ColumnStatistics {
	return s.ColumnStatistics
}

type BucketStatistics struct {
	BaseStatistics
}

func NewBucketStatistics() *BucketStatistics {
	base := NewBaseStatistics()
	base.BucketStatistics = &proto.BucketStatistics{Count: []uint64{0}}
	return &BucketStatistics{
		base,
	}
}

func (b *BucketStatistics) Add(value interface{}) {
	if v, ok := value.(bool); ok && v {
		if len(b.BucketStatistics.Count) == 0 {
			b.BucketStatistics.Count = []uint64{0}
		}
		b.BucketStatistics.Count[0]++
	}
	b.BaseStatistics.Add(value)
}

func (b *BucketStatistics) Merge(other ColumnStatistics) {
	ob, ok := other.(*BucketStatistics)
	if !ok {
		return
	}
	if len(b.BucketStatistics.Count) == 0 {
		b.BucketStatistics.Count = []uint64{0}
	}
	if len(ob.BucketStatistics.Count) > 0 {
		b.BucketStatistics.Count[0] += ob.BucketStatistics.Count[0]
	}
	b.BaseStatistics.Merge(ob.BaseStatistics)
}

func (b *BucketStatistics) Reset() {
	*b = *NewBucketStatistics()
}

type TimestampStatistics struct {
	BaseStatistics
	minSet bool
	maxSet bool
}

func NewTimestampStatistics() *TimestampStatistics {
	base := NewBaseStatistics()
	base.TimestampStatistics = &proto.TimestampStatistics{}
	return &TimestampStatistics{
		BaseStatistics: base,
	}
}

func (i *TimestampStatistics) Merge(other ColumnStatistics) {
	is, ok := other.(*TimestampStatistics)
	if !ok {
		return
	}
	if is.maxSet && (!i.maxSet || is.TimestampStatistics.GetMaximum() > i.TimestampStatistics.GetMaximum()) {
		v := is.TimestampStatistics.GetMaximum()
		vUTC := is.TimestampStatistics.GetMaximumUtc()
		i.TimestampStatistics.Maximum = &v
		i.TimestampStatistics.MaximumUtc = &vUTC
		i.maxSet = true
	}
	if is.minSet && (!i.minSet || is.TimestampStatistics.GetMinimum() < i.TimestampStatistics.GetMinimum()) {
		v := is.TimestampStatistics.GetMinimum()
		vUTC := is.TimestampStatistics.GetMinimumUtc()
		i.TimestampStatistics.Minimum = &v
		i.TimestampStatistics.MinimumUtc = &vUTC
		i.minSet = true
	}
	i.BaseStatistics.Merge(is.BaseStatistics)
}

func timestampStatMillis(val time.Time) (minMs, maxMs int64) {
	us := val.UnixMicro()
	// Round the lower bound down and the upper bound up to milliseconds so
	// Hive 3.1 predicate pushdown never prunes a stripe containing a
	// sub-millisecond boundary value.
	minMs = us / 1000
	if us < 0 && us%1000 != 0 {
		minMs--
	}
	maxMs = us / 1000
	if us > 0 && us%1000 != 0 {
		maxMs++
	}
	return minMs, maxMs
}

func (i *TimestampStatistics) Add(value interface{}) {
	if val, ok := value.(time.Time); ok {
		minMs, maxMs := timestampStatMillis(val)
		utc := val.UTC()
		minUTC, maxUTC := timestampStatMillis(utc)
		if !i.maxSet || maxMs > i.TimestampStatistics.GetMaximum() {
			v := maxMs
			vUTC := maxUTC
			i.TimestampStatistics.Maximum = &v
			i.TimestampStatistics.MaximumUtc = &vUTC
			i.maxSet = true
		}
		if !i.minSet || minMs < i.TimestampStatistics.GetMinimum() {
			v := minMs
			vUTC := minUTC
			i.TimestampStatistics.Minimum = &v
			i.TimestampStatistics.MinimumUtc = &vUTC
			i.minSet = true
		}
	}
	i.BaseStatistics.Add(value)
}

func (i *TimestampStatistics) Statistics() *proto.ColumnStatistics {
	return i.ColumnStatistics
}

func (i *TimestampStatistics) Reset() {
	*i = *NewTimestampStatistics()
}
