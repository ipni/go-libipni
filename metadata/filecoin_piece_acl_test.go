package metadata_test

import (
	"bytes"
	"testing"

	"github.com/ipni/go-libipni/metadata"
	"github.com/multiformats/go-multicodec"
	"github.com/stretchr/testify/require"
)

// aclCode is the FilecoinPieceAcl transport code. The value itself (0x0922)
// is checked by the round trip, which expects the bytes a2 12 00.
var aclCode = (&metadata.FilecoinPieceAcl{}).ID()

func TestFilecoinPieceAcl_RoundTrip(t *testing.T) {
	tests := []struct {
		name    string
		acl     metadata.FilecoinPieceAcl
		wantBin []byte
	}{
		{
			name:    "empty payload",
			acl:     metadata.FilecoinPieceAcl{},
			wantBin: aclBytes,
		},
		{
			name:    "payload",
			acl:     metadata.FilecoinPieceAcl{Payload: []byte("hello")},
			wantBin: concat([]byte{0xa2, 0x12, 0x05}, []byte("hello")),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			bin, err := test.acl.MarshalBinary()
			require.NoError(t, err)
			require.Equal(t, test.wantBin, bin)

			var decoded metadata.FilecoinPieceAcl
			require.NoError(t, decoded.UnmarshalBinary(bin))
			require.Equal(t, test.acl, decoded)

			md := metadata.Default.New()
			require.NoError(t, md.UnmarshalBinary(bin))
			require.Equal(t, []multicodec.Code{aclCode}, md.Protocols())
			require.Equal(t, &test.acl, md.Get(aclCode))
		})
	}
}

func TestFilecoinPieceAcl_ReadFromLeavesTheRestUnread(t *testing.T) {
	var decoded metadata.FilecoinPieceAcl
	n, err := decoded.ReadFrom(bytes.NewReader(concat(aclBytes, pieceBytes)))
	require.NoError(t, err)
	require.Equal(t, int64(len(aclBytes)), n)
	require.Nil(t, decoded.Payload)
}

func TestFilecoinPieceAcl_DecodeErrors(t *testing.T) {
	tests := []struct {
		name        string
		data        []byte
		wantTooLong bool
		wantErr     string
	}{
		{
			name:    "wrong transport code",
			data:    gatewayBytes,
			wantErr: "transport id does not match transport-filecoin-piece-acl: transport-ipfs-gateway-http",
		},
		{
			name:    "bytes after the entry",
			data:    concat(aclBytes, pieceBytes),
			wantErr: "unexpected 3 bytes after transport-filecoin-piece-acl metadata",
		},
		{
			name:        "payload length over MaxMetadataSize",
			data:        unknownEntry(aclCode, metadata.MaxMetadataSize+1, nil),
			wantTooLong: true,
		},
		{
			// The entry is a 2-byte code, a 2-byte length and 1021 bytes of
			// payload: 1025 bytes, which MarshalBinary would reject.
			name:        "entry longer than MaxMetadataSize",
			data:        unknownEntry(aclCode, metadata.MaxMetadataSize-3, make([]byte, metadata.MaxMetadataSize-3)),
			wantTooLong: true,
		},
		{
			name:        "payload length 2^62",
			data:        unknownEntry(aclCode, 1<<62, nil),
			wantTooLong: true,
		},
		{
			name:    "payload shorter than its length",
			data:    unknownEntry(aclCode, 2, []byte{0x01}),
			wantErr: "expected 2 readable bytes but read 1",
		},
		{
			name:    "missing payload length",
			data:    []byte{0xa2, 0x12},
			wantErr: "EOF",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var decoded metadata.FilecoinPieceAcl
			err := decoded.UnmarshalBinary(test.data)
			if test.wantTooLong {
				require.ErrorIs(t, err, metadata.ErrTooLong)
			} else {
				require.ErrorContains(t, err, test.wantErr)
			}
		})
	}
}

func TestFilecoinPieceAcl_MarshalBinaryTooLong(t *testing.T) {
	// The whole entry must fit in MaxMetadataSize: a 2-byte code, a 2-byte
	// length and the payload.
	maxPayload := metadata.MaxMetadataSize - 4

	acl := metadata.FilecoinPieceAcl{Payload: make([]byte, maxPayload)}
	bin, err := acl.MarshalBinary()
	require.NoError(t, err)
	require.Len(t, bin, metadata.MaxMetadataSize)
	var decoded metadata.FilecoinPieceAcl
	require.NoError(t, decoded.UnmarshalBinary(bin))
	md := metadata.Default.New()
	require.NoError(t, md.UnmarshalBinary(bin))

	acl = metadata.FilecoinPieceAcl{Payload: make([]byte, maxPayload+1)}
	_, err = acl.MarshalBinary()
	require.ErrorIs(t, err, metadata.ErrTooLong)
}

func TestFilecoinPieceAcl_CodeNotInGoMulticodec(t *testing.T) {
	// go-multicodec does not know the ACL code yet. When it does, this
	// fails: switch to the go-multicodec constant.
	require.Equal(t, "Code(2338)", aclCode.String(),
		"go-multicodec now knows 0x0922: in metadata/filecoin_piece_acl.go, "+
			"replace transportFilecoinPieceAcl with "+
			"multicodec.TransportFilecoinPieceAcl, then delete this test")
}

func TestFilecoinPieceAcl_EqualOnlyForValidMetadata(t *testing.T) {
	// The largest payload that still encodes compares equal.
	payload := make([]byte, metadata.MaxMetadataSize-4)
	one := metadata.Default.New(&metadata.FilecoinPieceAcl{Payload: payload})
	other := metadata.Default.New(&metadata.FilecoinPieceAcl{Payload: payload})
	require.True(t, one.Equal(other))

	// One byte more cannot be encoded, so it is not equal even to itself.
	tooLong := metadata.Default.New(&metadata.FilecoinPieceAcl{Payload: make([]byte, metadata.MaxMetadataSize-3)})
	require.False(t, tooLong.Equal(tooLong))
}
