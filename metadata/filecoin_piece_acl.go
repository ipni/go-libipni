package metadata

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"

	"github.com/multiformats/go-multicodec"
	"github.com/multiformats/go-varint"
)

// transportFilecoinPieceAcl is HTTP retrieval of an access-controlled
// Filecoin piece: GET {provider-http-address}/download/{pieceCid} with an
// access grant.
//
// The code is proposed in https://github.com/multiformats/multicodec/pull/414
// and is not in go-multicodec yet. It is unexported so that it does not
// become API to keep; once go-multicodec has it, use the go-multicodec
// constant instead. Callers get the code from FilecoinPieceAcl.ID().
const transportFilecoinPieceAcl = multicodec.Code(0x0922)

const transportFilecoinPieceAclName = "transport-filecoin-piece-acl"

var _ Protocol = (*FilecoinPieceAcl)(nil)

// FilecoinPieceAcl represents the indexing metadata for HTTP retrieval of an
// access-controlled Filecoin piece, transport code 0x0922
// (transport-filecoin-piece-acl).
//
// Its wire form is the transport code, a uvarint payload length, and the
// payload. The payload is empty today, so the usual form is a2 12 00.
type FilecoinPieceAcl struct {
	// Payload is the bytes after the length prefix. Decoding keeps them, so
	// that metadata with a payload added later still decodes and re-encodes
	// unchanged.
	Payload []byte
}

func (a *FilecoinPieceAcl) ID() multicodec.Code {
	return transportFilecoinPieceAcl
}

// MarshalBinary implements encoding.BinaryMarshaler. It fails with
// ErrTooLong when the encoded entry, not only the payload, is longer than
// MaxMetadataSize, because Metadata.UnmarshalBinary rejects such metadata.
func (a *FilecoinPieceAcl) MarshalBinary() ([]byte, error) {
	code := uint64(transportFilecoinPieceAcl)
	size := uint64(len(a.Payload))
	entryLen := varint.UvarintSize(code) + varint.UvarintSize(size) + len(a.Payload)
	if entryLen > MaxMetadataSize {
		return nil, fmt.Errorf("%w: entry length %d exceeds %d", ErrTooLong, entryLen, MaxMetadataSize)
	}
	buf := make([]byte, 0, entryLen)
	buf = binary.AppendUvarint(buf, code)
	buf = binary.AppendUvarint(buf, size)
	return append(buf, a.Payload...), nil
}

// UnmarshalBinary implements encoding.BinaryUnmarshaler. data must hold
// exactly one entry.
func (a *FilecoinPieceAcl) UnmarshalBinary(data []byte) error {
	n, err := a.ReadFrom(bytes.NewReader(data))
	if err != nil {
		return err
	}
	if n != int64(len(data)) {
		return fmt.Errorf("unexpected %d bytes after %s metadata", int64(len(data))-n, transportFilecoinPieceAclName)
	}
	return nil
}

// ReadFrom reads one entry from r and leaves the rest of r unread.
func (a *FilecoinPieceAcl) ReadFrom(r io.Reader) (int64, error) {
	cr := &countingReader{r: r}
	v, err := varint.ReadUvarint(cr)
	if err != nil {
		return cr.readCount, err
	}
	if id := multicodec.Code(v); id != transportFilecoinPieceAcl {
		return cr.readCount, fmt.Errorf("transport id does not match %s: %s", transportFilecoinPieceAclName, id)
	}
	size, err := varint.ReadUvarint(cr)
	if err != nil {
		return cr.readCount, err
	}
	// Check the whole entry, as MarshalBinary does, so that what decodes can
	// be encoded again. cr.readCount is the 2-byte code and the length read
	// so far, at most 11 bytes, so the subtraction cannot underflow.
	if size > MaxMetadataSize-uint64(cr.readCount) {
		return cr.readCount, fmt.Errorf("%w: entry length %d exceeds %d", ErrTooLong, uint64(cr.readCount)+size, MaxMetadataSize)
	}
	if size == 0 {
		// Keep nil, so a decoded empty entry equals FilecoinPieceAcl{}.
		a.Payload = nil
		return cr.readCount, nil
	}
	payload := make([]byte, size)
	n, err := io.ReadFull(cr, payload)
	if err != nil {
		return cr.readCount, fmt.Errorf("expected %d readable bytes but read %d: %w", size, n, err)
	}
	a.Payload = payload
	return cr.readCount, nil
}
