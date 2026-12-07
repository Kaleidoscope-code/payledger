package snowflake

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

const (
	customEpoch int64 = 1704067200000 // 2024-01-01T00:00:00Z in ms
	nodeBits    uint8 = 10
	stepBits    uint8 = 12
	maxNodeID   int64 = (1 << nodeBits) - 1
	maxStep     int64 = (1 << stepBits) - 1
	nodeShift   uint8 = stepBits
	timeShift   uint8 = nodeBits + stepBits
)

// Generator emits monotonically trending 64-bit IDs (timestamp + node + sequence)
// to prevent InnoDB secondary/clustered index page splits caused by random UUIDs.
type Generator struct {
	mu      sync.Mutex
	nodeID  int64
	lastMs  int64
	step    int64
	nowFunc func() int64
}

func New(nodeID int64) (*Generator, error) {
	if nodeID < 0 || nodeID > maxNodeID {
		return nil, fmt.Errorf("nodeID %d out of range [0, %d]", nodeID, maxNodeID)
	}
	return &Generator{
		nodeID: nodeID,
		nowFunc: func() int64 {
			return time.Now().UnixMilli()
		},
	}, nil
}

func (g *Generator) NextID() (int64, error) {
	g.mu.Lock()
	defer g.mu.Unlock()

	now := g.nowFunc()
	if now < g.lastMs {
		// Handle minor clock drift (<= 50ms) by waiting; reject severe rollback.
		drift := g.lastMs - now
		if drift > 50 {
			return 0, errors.New("system clock moved backwards beyond tolerance")
		}
		time.Sleep(time.Duration(drift+1) * time.Millisecond)
		now = g.nowFunc()
		if now < g.lastMs {
			return 0, errors.New("system clock rollback persists")
		}
	}

	if now == g.lastMs {
		g.step = (g.step + 1) & maxStep
		if g.step == 0 {
			for now <= g.lastMs {
				time.Sleep(time.Millisecond)
				now = g.nowFunc()
			}
		}
	} else {
		g.step = 0
	}

	g.lastMs = now
	id := ((now - customEpoch) << timeShift) | (g.nodeID << nodeShift) | g.step
	return id, nil
}

func (g *Generator) NextString(prefix string) string {
	id, err := g.NextID()
	if err != nil {
		return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
	}
	return fmt.Sprintf("%s-%d", prefix, id)
}
