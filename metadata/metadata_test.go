package metadata_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/ipfs/go-test/random"
	"github.com/ipni/go-libipni/metadata"
	"github.com/multiformats/go-multicodec"
	"github.com/multiformats/go-varint"
	"github.com/stretchr/testify/require"
)

func TestMetadata(t *testing.T) {
	cids := random.Cids(4)
	tests := []struct {
		name            string
		givenTransports []metadata.Protocol
		wantValidateErr string
	}{
		{
			name: "Out of order transports",
			givenTransports: []metadata.Protocol{
				&metadata.GraphsyncFilecoinV1{
					PieceCID:      cids[0],
					VerifiedDeal:  false,
					FastRetrieval: false,
				},
				&metadata.Bitswap{},
			},
		},
		{
			name:            "No transports is invalid",
			wantValidateErr: "at least one transport must be specified",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			subject := metadata.Default.New(test.givenTransports...)
			require.Equal(t, len(test.givenTransports), subject.Len())

			err := subject.Validate()
			if test.wantValidateErr != "" {
				require.EqualError(t, err, test.wantValidateErr)
				return
			}
			require.NoError(t, err)

			tps := test.givenTransports
			rand.Shuffle(len(tps), func(i, j int) { tps[i], tps[j] = tps[j], tps[i] })

			// Assert transports are sorted
			anotherSubject := metadata.Default.New(tps...)
			require.Equal(t, subject, anotherSubject)

			gotBytes, err := subject.MarshalBinary()
			require.NoError(t, err)

			subjectFromBytes := metadata.Default.New()
			err = subjectFromBytes.UnmarshalBinary(gotBytes)
			require.NoError(t, err)
			require.Equal(t, subject, subjectFromBytes)
			require.True(t, subject.Equal(subjectFromBytes))

			err = subject.Validate()
			if test.wantValidateErr != "" {
				require.EqualError(t, err, test.wantValidateErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestMetadata_UnmarshalBinary(t *testing.T) {
	unknownID := multicodec.Libp2pRelayRsvp
	unknownData := makeUnknownData(unknownID)
	unknownMetadata := &metadata.Unknown{
		Code:    unknownID,
		Payload: unknownData,
	}

	tests := []struct {
		name         string
		givenBytes   []byte
		wantMetadata metadata.Metadata
		wantErr      string
	}{
		{
			name:    "Empty bytes is error",
			wantErr: "at least one transport must be specified",
		},
		{
			name:         "Unknown transport ID is not error",
			givenBytes:   unknownData,
			wantMetadata: metadata.Default.New(unknownMetadata),
		},
		{
			name:         "Known transport ID is not error",
			givenBytes:   varint.ToUvarint(uint64(multicodec.TransportBitswap)),
			wantMetadata: metadata.Default.New(&metadata.Bitswap{}),
		},

		{
			name:         "Known transport ID mixed with unknown ID is not error",
			givenBytes:   append(unknownData, varint.ToUvarint(uint64(multicodec.TransportBitswap))...),
			wantMetadata: metadata.Default.New(unknownMetadata, &metadata.Bitswap{}),
		},
		{
			name:         "Three known transports",
			givenBytes:   concat(bitswapBytes, gatewayBytes, pieceBytes),
			wantMetadata: metadata.Default.New(&metadata.Bitswap{}, &metadata.IpfsGatewayHttp{}, &metadata.FilecoinPieceHttp{}),
		},
		{
			name:       "Gateway, ACL and piece",
			givenBytes: concat(gatewayBytes, aclBytes, pieceBytes),
			wantMetadata: metadata.Default.New(
				&metadata.IpfsGatewayHttp{},
				&metadata.FilecoinPieceAcl{},
				&metadata.FilecoinPieceHttp{},
			),
		},
		{
			name:       "Three transports with an unknown one in the middle",
			givenBytes: concat(gatewayBytes, unknownEmptyBytes, pieceBytes),
			wantMetadata: metadata.Default.New(
				&metadata.IpfsGatewayHttp{},
				&metadata.Unknown{Code: unknownEmptyID, Payload: unknownEmptyBytes},
				&metadata.FilecoinPieceHttp{},
			),
		},
		{
			name:       "Four transports",
			givenBytes: concat(bitswapBytes, gatewayBytes, unknownEmptyBytes, pieceBytes),
			wantMetadata: metadata.Default.New(
				&metadata.Bitswap{},
				&metadata.IpfsGatewayHttp{},
				&metadata.Unknown{Code: unknownEmptyID, Payload: unknownEmptyBytes},
				&metadata.FilecoinPieceHttp{},
			),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			subject := metadata.Default.New()
			err := subject.UnmarshalBinary(test.givenBytes)
			if test.wantErr == "" {
				require.NoError(t, err)
				require.Equal(t, subject, test.wantMetadata)
				require.NoError(t, subject.Validate())
			} else {
				require.EqualError(t, err, test.wantErr)
			}
		})
	}
}

var (
	bitswapBytes = []byte{0x80, 0x12}
	gatewayBytes = []byte{0xa0, 0x12, 0x00}
	pieceBytes   = []byte{0xb0, 0x12, 0x00}
	// unknownEmptyID is not registered in metadata.Default; its entry is
	// length-prefixed with an empty payload. It sorts between the gateway and
	// piece transports, so tests can put it in the middle of sorted metadata.
	unknownEmptyID    = multicodec.Code(0x0923)
	unknownEmptyBytes = []byte{0xa3, 0x12, 0x00}
	aclBytes          = []byte{0xa2, 0x12, 0x00}
)

func concat(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

func TestMetadata_UnmarshalBinaryKeepsDecodedTransportsOnError(t *testing.T) {
	subject := metadata.Default.New()
	// The gateway entry is missing its trailing 0x00.
	err := subject.UnmarshalBinary(concat(bitswapBytes, unknownEmptyBytes, []byte{0xa0, 0x12}))
	require.Error(t, err)
	require.Equal(t, []multicodec.Code{multicodec.TransportBitswap, unknownEmptyID}, subject.Protocols())
}

func makeUnknownData(code multicodec.Code) []byte {
	id := uint64(code)
	contents := []byte("hello")
	codeSize := varint.UvarintSize(id)
	sizeSize := varint.UvarintSize(uint64(len(contents)))
	data := make([]byte, codeSize+sizeSize+len(contents))
	varint.PutUvarint(data, id)
	varint.PutUvarint(data[codeSize:], uint64(len(contents)))
	copy(data[codeSize+sizeSize:], contents)
	return data
}

// badLengthProtocol is a Protocol whose ReadFrom reports a fixed number of
// bytes read, to test how Metadata handles a wrong count.
type badLengthProtocol struct {
	n     int64
	calls *int
}

func (p *badLengthProtocol) ID() multicodec.Code               { return unknownEmptyID }
func (p *badLengthProtocol) MarshalBinary() ([]byte, error)    { return unknownEmptyBytes, nil }
func (p *badLengthProtocol) UnmarshalBinary(data []byte) error { return nil }

func (p *badLengthProtocol) ReadFrom(r io.Reader) (int64, error) {
	// Without the length check, a count of 0 makes UnmarshalBinary decode
	// the same bytes again and again, adding a protocol each time, until
	// memory runs out. Fail on the second call instead.
	*p.calls++
	if *p.calls > 1 {
		return 0, errors.New("ReadFrom called again: decoded length was not checked")
	}
	return p.n, nil
}

func TestMetadata_UnmarshalBinaryRejectsInvalidDecodedLength(t *testing.T) {
	for _, n := range []int64{0, -1, int64(len(unknownEmptyBytes)) + 1} {
		var calls int
		mc := metadata.Default.WithProtocol(unknownEmptyID, func() metadata.Protocol {
			return &badLengthProtocol{n: n, calls: &calls}
		})
		subject := mc.New()
		// Without the check, 0 calls ReadFrom again and -1 or len+1 panic.
		err := subject.UnmarshalBinary(slices.Concat(gatewayBytes, unknownEmptyBytes))
		require.ErrorContains(t, err, fmt.Sprintf("invalid decoded length %d", n))
		require.Equal(t, []multicodec.Code{multicodec.TransportIpfsGatewayHttp}, subject.Protocols())
	}
}

func TestMetadata_UnmarshalBinaryLength(t *testing.T) {
	// MaxMetadataSize bytes of bitswap entries, the smallest transport.
	maxBitswaps := bytes.Repeat(bitswapBytes, metadata.MaxMetadataSize/len(bitswapBytes))
	require.Len(t, maxBitswaps, metadata.MaxMetadataSize)

	subject := metadata.Default.New()
	require.NoError(t, subject.UnmarshalBinary(maxBitswaps))
	require.Len(t, subject.Protocols(), metadata.MaxMetadataSize/len(bitswapBytes))

	subject = metadata.Default.New()
	err := subject.UnmarshalBinary(slices.Concat(maxBitswaps, []byte{0x00}))
	require.ErrorIs(t, err, metadata.ErrTooLong)
	require.Empty(t, subject.Protocols())
}

// panickingProtocol is a Protocol whose ReadFrom panics, standing in for a
// decoder bug.
type panickingProtocol struct{}

func (p *panickingProtocol) ID() multicodec.Code               { return unknownEmptyID }
func (p *panickingProtocol) MarshalBinary() ([]byte, error)    { return unknownEmptyBytes, nil }
func (p *panickingProtocol) UnmarshalBinary(data []byte) error { return nil }
func (p *panickingProtocol) ReadFrom(r io.Reader) (int64, error) {
	panic("decoder bug")
}

func TestMetadata_UnmarshalBinaryRecoversPanic(t *testing.T) {
	mc := metadata.Default.WithProtocol(unknownEmptyID, func() metadata.Protocol {
		return &panickingProtocol{}
	})
	subject := mc.New()
	var err error
	require.NotPanics(t, func() {
		err = subject.UnmarshalBinary(slices.Concat(gatewayBytes, unknownEmptyBytes))
	})
	require.ErrorContains(t, err, "panic while decoding metadata: decoder bug")
	require.Equal(t, []multicodec.Code{multicodec.TransportIpfsGatewayHttp}, subject.Protocols())
}

func TestMetadata_UnmarshalBinaryReplacesTransports(t *testing.T) {
	subject := metadata.Default.New()
	require.NoError(t, subject.UnmarshalBinary(concat(bitswapBytes, gatewayBytes)))
	require.NoError(t, subject.UnmarshalBinary(pieceBytes))
	require.Equal(t, []multicodec.Code{multicodec.TransportFilecoinPieceHttp}, subject.Protocols())

	// A failed decode also starts from no transports.
	require.Error(t, subject.UnmarshalBinary(concat(gatewayBytes, []byte{0x80})))
	require.Equal(t, []multicodec.Code{multicodec.TransportIpfsGatewayHttp}, subject.Protocols())
}

func TestMetadata_MarshalBinaryKeepsOrderOfSameCode(t *testing.T) {
	// Enough transports to go past the insertion sort that sort.Sort uses
	// for short slices. Codes 0x0923 and 0x0924 are interleaved, so sorting
	// has to move entries; within each code the payloads are in order.
	var data, want23, want24 []byte
	for i := range 60 {
		entry := unknownEntry(0x0923, 1, []byte{byte(i)})
		if i%3 == 0 {
			entry = unknownEntry(0x0924, 1, []byte{byte(i)})
			want24 = append(want24, entry...)
		} else {
			want23 = append(want23, entry...)
		}
		data = append(data, entry...)
	}

	subject := metadata.Default.New()
	require.NoError(t, subject.UnmarshalBinary(data))
	got, err := subject.MarshalBinary()
	require.NoError(t, err)
	require.Equal(t, concat(want23, want24), got)
}
