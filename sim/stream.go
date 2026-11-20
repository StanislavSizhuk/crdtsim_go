package sim

import (
	"encoding/binary"
	"hash/fnv"
	"math/rand/v2"
)

// Stream gives every source of randomness its own stream, so changing one
// does not shift the others.
func Stream(seed uint64, name string) *rand.Rand {
	h := fnv.New64a()
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], seed)
	h.Write(b[:])
	h.Write([]byte(name))
	s := h.Sum64()
	return rand.New(rand.NewPCG(s, splitmix(s)))
}

func splitmix(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}
