// Package snowflake
package snowflake

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

const (
	MachineBits  uint8 = 10
	SequenceBits uint8 = 12

	MaxMachineID uint64 = (1 << MachineBits) - 1
	MaxSequence  uint64 = (1 << SequenceBits) - 1

	MachineShift   = SequenceBits
	TimestampShift = MachineBits + SequenceBits
)

// Epoch is 2026-12-07T00:00:00Z in milliseconds.
var Epoch int64 = 1796601600000

var (
	currentShiftedTS atomic.Uint64
	snowflake        = &Snowflake{
		machineID: 1 << MachineShift,
	}
)

type Snowflake struct {
	mx            sync.Mutex
	lastTimestamp uint64
	machineID     uint64
	sequence      uint64
}

func init() {
	currentShiftedTS.Store(nextTimestamp())

	go func() {
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()

		for range ticker.C {
			currentShiftedTS.Store(nextTimestamp())
		}
	}()
}

func nextTimestamp() uint64 {
	return uint64(max(time.Now().UnixMilli()-Epoch, 0)) << TimestampShift
}

func New(machineID uint64) (*Snowflake, error) {
	if machineID > MaxMachineID {
		return nil, fmt.Errorf("machineID %d out of range [0..%d]", machineID, MaxMachineID)
	}
	return &Snowflake{
		machineID: machineID << MachineShift,
	}, nil
}

func Next() (uint64, error) {
	return snowflake.Next()
}

func (p *Snowflake) Next() (uint64, error) {
	p.mx.Lock()
	defer p.mx.Unlock()

	ts := currentShiftedTS.Load()
	if ts < p.lastTimestamp {
		now := nextTimestamp()
		if now < p.lastTimestamp {
			return 0, fmt.Errorf("clock moved backwards: current %d < last %d", now>>TimestampShift, p.lastTimestamp>>TimestampShift)
		}
		ts = now
	}

	if ts > p.lastTimestamp {
		p.lastTimestamp = ts
		p.sequence = 0
		return ts | p.machineID | p.sequence, nil
	}

	if p.sequence < MaxSequence {
		p.sequence++
		return p.lastTimestamp | p.machineID | p.sequence, nil
	}

	for {
		ts = currentShiftedTS.Load()
		if ts > p.lastTimestamp {
			p.lastTimestamp = ts
			p.sequence = 0
			return ts | p.machineID | p.sequence, nil
		}
		time.Sleep(50 * time.Microsecond)
	}
}
