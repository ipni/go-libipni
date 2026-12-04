package metadata_test

import (
	"bytes"
	"io"
	"slices"
	"testing"
	"testing/iotest"

	"github.com/ipni/go-libipni/metadata"
	"github.com/multiformats/go-multicodec"
	"github.com/multiformats/go-varint"
	"github.com/stretchr/testify/require"
)

func unknownEntry(code multicodec.Code, size uint64, payload []byte) []byte {
	return concat(varint.ToUvarint(uint64(code)), varint.ToUvarint(size), payload)
}

func TestUnknown_ReadFromPayloadLength(t *testing.T) {
	maxPayload := bytes.Repeat([]byte{0x01}, metadata.MaxMetadataSize)

	tests := []struct {
		name        string
		data        []byte
		wantPayload []byte
		wantTooLong bool
		wantErr     string
		wantErrIs   error
	}{
		{
			name:        "empty payload",
			data:        unknownEmptyBytes,
			wantPayload: unknownEmptyBytes,
		},
		{
			name:        "payload of MaxMetadataSize",
			data:        unknownEntry(unknownEmptyID, metadata.MaxMetadataSize, maxPayload),
			wantPayload: unknownEntry(unknownEmptyID, metadata.MaxMetadataSize, maxPayload),
		},
		{
			name:        "length one over MaxMetadataSize",
			data:        unknownEntry(unknownEmptyID, metadata.MaxMetadataSize+1, append(maxPayload, 0x01)),
			wantTooLong: true,
		},
		{
			// Allocated 2 GiB before the check.
			name:        "length 2 GiB",
			data:        unknownEntry(unknownEmptyID, 1<<31, nil),
			wantTooLong: true,
		},
		{
			// Panicked in makeslice before the check.
			name:        "length 2^62",
			data:        unknownEntry(unknownEmptyID, 1<<62, nil),
			wantTooLong: true,
		},
		{
			name:      "payload shorter than its length",
			data:      unknownEntry(unknownEmptyID, 2, []byte{0x01}),
			wantErr:   "expected 2 readable bytes but read 1",
			wantErrIs: io.ErrUnexpectedEOF,
		},
		{
			name:      "input ends inside the length",
			data:      []byte{0xa2, 0x12, 0x80},
			wantErr:   "unexpected EOF",
			wantErrIs: io.ErrUnexpectedEOF,
		},
		{
			name:      "input ends right after the length",
			data:      unknownEntry(unknownEmptyID, 5, nil),
			wantErr:   "expected 5 readable bytes but read 0",
			wantErrIs: io.EOF,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var u metadata.Unknown
			n, err := u.ReadFrom(bytes.NewReader(test.data))
			switch {
			case test.wantTooLong:
				require.ErrorIs(t, err, metadata.ErrTooLong)
			case test.wantErr != "":
				require.ErrorContains(t, err, test.wantErr)
				require.ErrorIs(t, err, test.wantErrIs)
			default:
				require.NoError(t, err)
				require.Equal(t, int64(len(test.data)), n)
				require.Equal(t, unknownEmptyID, u.Code)
				require.Equal(t, test.wantPayload, u.Payload)
			}
		})
	}
}

func TestUnknown_UnmarshalBinaryEmptyPayload(t *testing.T) {
	// UnmarshalBinary reads from a bytes.Reader, which returns io.EOF for a
	// Read at the end of the input, even with an empty buffer.
	var u metadata.Unknown
	require.NoError(t, u.UnmarshalBinary(unknownEmptyBytes))
	require.Equal(t, unknownEmptyID, u.Code)
	require.Equal(t, unknownEmptyBytes, u.Payload)
}

func TestUnknown_ReadFromShortReads(t *testing.T) {
	data := unknownEntry(unknownEmptyID, 5, []byte("hello"))
	var u metadata.Unknown
	n, err := u.ReadFrom(iotest.OneByteReader(bytes.NewReader(data)))
	require.NoError(t, err)
	require.Equal(t, int64(len(data)), n)
	require.Equal(t, data, u.Payload)
}

func TestMetadata_UnmarshalBinaryRejectsTooLongUnknown(t *testing.T) {
	subject := metadata.Default.New()
	err := subject.UnmarshalBinary(concat(gatewayBytes, unknownEntry(unknownEmptyID, 1<<62, nil)))
	require.ErrorIs(t, err, metadata.ErrTooLong)
	require.Equal(t, []multicodec.Code{multicodec.TransportIpfsGatewayHttp}, subject.Protocols())
}

func TestUnknown_UnmarshalBinaryRejectsBytesAfterEntry(t *testing.T) {
	var u metadata.Unknown
	err := u.UnmarshalBinary(slices.Concat(unknownEmptyBytes, gatewayBytes))
	require.ErrorContains(t, err, "unexpected 3 bytes after")
}

// noProgressReader returns neither data nor an error.
type noProgressReader struct{}

func (noProgressReader) Read([]byte) (int, error) { return 0, nil }

func TestUnknown_ReadFromReaderWithoutProgress(t *testing.T) {
	var u metadata.Unknown
	_, err := u.ReadFrom(noProgressReader{})
	require.ErrorIs(t, err, io.ErrNoProgress)
}

// stutteringReader returns (0, nil) before every successful Read.
type stutteringReader struct {
	r     io.Reader
	empty bool
}

func (s *stutteringReader) Read(b []byte) (int, error) {
	s.empty = !s.empty
	if s.empty {
		return 0, nil
	}
	return s.r.Read(b)
}

func TestUnknown_ReadFromRetriesEmptyReads(t *testing.T) {
	data := unknownEntry(unknownEmptyID, 2, []byte{0x01, 0x02})
	var u metadata.Unknown
	n, err := u.ReadFrom(&stutteringReader{r: bytes.NewReader(data)})
	require.NoError(t, err)
	require.Equal(t, int64(len(data)), n)
	require.Equal(t, data, u.Payload)
}

func TestUnknown_ReadFromLastByteWithEOF(t *testing.T) {
	// DataErrReader returns the last bytes together with io.EOF.
	var u metadata.Unknown
	n, err := u.ReadFrom(iotest.DataErrReader(bytes.NewReader(unknownEmptyBytes)))
	require.NoError(t, err)
	require.Equal(t, int64(len(unknownEmptyBytes)), n)
	require.Equal(t, unknownEmptyBytes, u.Payload)
}

func TestUnknown_UnmarshalBinaryTruncated(t *testing.T) {
	var u metadata.Unknown
	err := u.UnmarshalBinary(unknownEntry(unknownEmptyID, 5, []byte("he")))
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
}
