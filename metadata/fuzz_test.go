package metadata_test

import (
	"bytes"
	"io"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/ipfs/go-test/random"
	"github.com/ipni/go-libipni/metadata"
	"github.com/multiformats/go-multicodec"
	"github.com/multiformats/go-varint"
	"github.com/stretchr/testify/require"
)

// fuzzSeeds returns valid metadata of each known transport, alone and
// combined, plus a few malformed entries.
func fuzzSeeds(t testing.TB) [][]byte {
	gs := &metadata.GraphsyncFilecoinV1{
		PieceCID:      random.Cids(1)[0],
		VerifiedDeal:  true,
		FastRetrieval: true,
	}
	gsBytes, err := gs.MarshalBinary()
	require.NoError(t, err)

	return [][]byte{
		bitswapBytes,
		gatewayBytes,
		pieceBytes,
		unknownEmptyBytes,
		gsBytes,
		makeUnknownData(0x0923),
		aclBytes,
		concat([]byte{0xa2, 0x12, 0x05}, []byte("hello")),
		concat(gatewayBytes, aclBytes, unknownEmptyBytes, pieceBytes),
		concat(bitswapBytes, gsBytes, gatewayBytes, unknownEmptyBytes, pieceBytes),
		concat(gatewayBytes, unknownEmptyBytes, pieceBytes),
		// An unknown transport declaring a payload length of 2^62.
		concat([]byte{0xa3, 0x12}, varint.ToUvarint(1<<62)),
		gsBytes[:len(gsBytes)-5],
		{0xa2, 0x12, 0x80},
		{0x80},
		{},
	}
}

// FuzzMetadataUnmarshalBinary checks that decoding arbitrary metadata does
// not panic, and that metadata that decodes re-encodes to bytes that decode
// and re-encode to the same bytes.
func FuzzMetadataUnmarshalBinary(f *testing.F) {
	for _, seed := range fuzzSeeds(f) {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		md := metadata.Default.New()
		err := md.UnmarshalBinary(data)
		if err != nil {
			// UnmarshalBinary turns a decoder panic into an error. For the
			// fuzzer that is still a bug.
			if strings.Contains(err.Error(), "panic while decoding metadata") {
				t.Fatalf("decoder panicked on %x: %v", data, err)
			}
			return
		}
		require.LessOrEqual(t, len(data), metadata.MaxMetadataSize)
		require.NotEmpty(t, md.Protocols())

		// The first encoding may differ from data: MarshalBinary sorts the
		// transports, and the graphsync CBOR may be written differently.
		// From then on the encoding must be stable.
		enc1, err := md.MarshalBinary()
		require.NoError(t, err)
		md2 := metadata.Default.New()
		require.NoError(t, md2.UnmarshalBinary(enc1), "re-decoding %x", enc1)
		enc2, err := md2.MarshalBinary()
		require.NoError(t, err)
		require.Equal(t, enc1, enc2)
	})
}

// FuzzProtocolReadFrom checks that each transport decodes the same whether
// its input arrives all at once, one byte at a time, or with the last byte
// together with io.EOF, and that ReadFrom never reports more bytes than it
// was given.
func FuzzProtocolReadFrom(f *testing.F) {
	for _, seed := range fuzzSeeds(f) {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 2*metadata.MaxMetadataSize {
			return
		}
		v, _, err := varint.FromUvarint(data)
		if err != nil {
			return
		}
		code := multicodec.Code(v)

		decode := func(r io.Reader) (int64, []byte, bool) {
			p := newProtocol(code)
			n, err := p.ReadFrom(r)
			require.LessOrEqual(t, n, int64(len(data)))
			if err != nil {
				return n, nil, false
			}
			enc, err := p.MarshalBinary()
			require.NoError(t, err)
			return n, enc, true
		}

		n1, enc1, ok1 := decode(bytes.NewReader(data))
		n2, enc2, ok2 := decode(iotest.OneByteReader(bytes.NewReader(data)))
		n3, enc3, ok3 := decode(iotest.DataErrReader(bytes.NewReader(data)))

		require.Equal(t, ok1, ok2, "one byte at a time, input %x", data)
		require.Equal(t, ok1, ok3, "last byte with EOF, input %x", data)
		if ok1 {
			require.Equal(t, n1, n2)
			require.Equal(t, n1, n3)
			require.Equal(t, enc1, enc2)
			require.Equal(t, enc1, enc3)
		}
	})
}

// newProtocol returns an empty Protocol for code, as metadata.Default
// would decode it.
func newProtocol(code multicodec.Code) metadata.Protocol {
	switch code {
	case multicodec.TransportBitswap:
		return &metadata.Bitswap{}
	case multicodec.TransportGraphsyncFilecoinv1:
		return &metadata.GraphsyncFilecoinV1{}
	case multicodec.TransportIpfsGatewayHttp:
		return &metadata.IpfsGatewayHttp{}
	case multicodec.TransportFilecoinPieceHttp:
		return &metadata.FilecoinPieceHttp{}
	case aclCode:
		return &metadata.FilecoinPieceAcl{}
	default:
		return &metadata.Unknown{}
	}
}
