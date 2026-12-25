package service

import "unsafe"

// Compile-time alignment verification for 32-bit architectures (e.g. ARM).
// 64-bit atomic operations (used in stat.increment) require 8-byte aligned
// addresses on 32-bit ARM; misaligned access panics with
// "unaligned 64-bit atomic operation".
//
// On 32-bit, struct field offsets are multiples of 4, so offset%8 is either
// 0 (aligned) or 4 (misaligned). The array length 1-(offset%8) is 1 when
// aligned and negative when misaligned, making the build fail.
//
// Build for ARM to verify: GOARCH=arm GOOS=linux go vet ./service/
// or: GOARCH=arm GOOS=linux go test -c ./service/

var _ [1 - unsafe.Offsetof(service{}.inStat)%8]struct{}
var _ [1 - unsafe.Offsetof(service{}.outStat)%8]struct{}
var _ [1 - unsafe.Offsetof(stat{}.bytes)%8]struct{}
var _ [1 - unsafe.Offsetof(stat{}.msgs)%8]struct{}
