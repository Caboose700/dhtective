module dhtective

go 1.27

require (
	github.com/anacrolix/dht/v2 v2.25.0
	// dht v2.25.0 only asks for v1.61.0, whose bencode decoder can be crashed
	// remotely (GHSA-2wrx-84qj-4pcg). Never go below v1.62.0.
	github.com/anacrolix/torrent v1.66.2
	golang.org/x/time v0.16.0
)

require (
	github.com/anacrolix/generics v0.3.0 // indirect
	github.com/anacrolix/missinggo/v2 v2.13.0 // indirect
	github.com/klauspost/cpuid/v2 v2.2.3 // indirect
	github.com/minio/sha256-simd v1.0.0 // indirect
	github.com/mr-tron/base58 v1.2.0 // indirect
	github.com/multiformats/go-multihash v0.2.3 // indirect
	github.com/multiformats/go-varint v0.0.6 // indirect
	github.com/spaolacci/murmur3 v1.1.0 // indirect
	golang.org/x/crypto v0.57.0 // indirect
	golang.org/x/exp v0.0.0-20251113190631-e25ba8c21ef6 // indirect
	golang.org/x/sys v0.48.0 // indirect
	lukechampine.com/blake3 v1.1.6 // indirect
)
