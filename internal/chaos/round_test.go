package chaos_test

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/LucasNobrega/mapreduce/internal/fault"
)

// round is one chaos round: a job's shape, its input and a fault mix, all
// drawn from the round's seed.
type round struct {
	seed    uint64
	files   bool       // the file plug-ins, rather than the memory ones
	splits  [][]string // the input: lines, by split
	reduces int
	workers int
	faults  fault.Rates
}

var vocabulary = strings.Fields("ant bee cat dog eel fox gnu hen ibis jay koi lynx")

func newRound(seed uint64) round {
	random := rand.New(rand.NewPCG(seed, 0x6368616f73)) // a stream no worker uses
	r := round{
		seed:    seed,
		files:   random.IntN(2) == 1,
		reduces: 1 + random.IntN(5),
		workers: 1 + random.IntN(6),
	}
	for range 1 + random.IntN(8) {
		r.splits = append(r.splits, randomLines(random))
	}
	r.faults = fault.Rates{
		DropRequest:      someRate(random, 0.3),
		DropReply:        someRate(random, 0.3),
		Delay:            someRate(random, 0.5),
		MaxDelay:         time.Duration(random.Int64N(int64(3 * time.Second))),
		WriteError:       someRate(random, 0.01),
		ReadError:        someRate(random, 0.01),
		KillOnAssign:     someRate(random, 0.1),
		KillMidWrite:     someRate(random, 0.01),
		KillBeforeReport: someRate(random, 0.1),
	}
	return r
}

func (r round) String() string {
	return fmt.Sprintf("files=%v splits=%d reduces=%d workers=%d faults=%+v", r.files, len(r.splits), r.reduces, r.workers, r.faults)
}

// randomLines returns up to 20 lines of up to 6 words; a split may be empty.
func randomLines(random *rand.Rand) []string {
	lines := make([]string, random.IntN(21))
	for i := range lines {
		words := make([]string, 1+random.IntN(6))
		for j := range words {
			words[j] = vocabulary[random.IntN(len(vocabulary))]
		}
		lines[i] = strings.Join(words, " ")
	}
	return lines
}

// someRate is zero half the time, and otherwise a rate below limit, so rounds
// mix a few kinds of fault rather than always all of them.
func someRate(random *rand.Rand, limit float64) float64 {
	if random.IntN(2) == 0 {
		return 0
	}
	return random.Float64() * limit
}
