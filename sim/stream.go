package sim

import (
	"encoding/binary"
	"hash/fnv"
	"math/rand/v2"
)

// Stream returns the random stream name of a run with the given seed. Each
// source of randomness has its own stream, so changing how one is used does
// not shift the others: new network parameters keep the same trace
// (tech.md §8.1).
func Stream(seed uint64, name string) *rand.Rand {
	h := fnv.New64a()
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], seed)
	h.Write(b[:])
	h.Write([]byte(name))
	s := h.Sum64()
	return rand.New(rand.NewPCG(s, splitmix(s)))
}

// splitmix scrambles the first PCG seed into the second, so streams whose
// hashes differ in few bits still start far apart.
func splitmix(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}
