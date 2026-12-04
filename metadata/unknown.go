package metadata

import (
	"bytes"
	"errors"
	"fmt"
	"io"

	"github.com/multiformats/go-multicodec"
	"github.com/multiformats/go-varint"
)

const MaxMetadataSize = 1024

var (
	ErrTooLong = errors.New("too long")
)

// Unknown represents an unparsed metadata payload
type Unknown struct {
	Code multicodec.Code
	// Payload is the whole entry: the code, the uvarint length and the
	// payload bytes, as MarshalBinary returns it. Typed protocols such as
	// FilecoinPieceAcl keep only the bytes after the length instead.
	Payload []byte
}

func (u *Unknown) ID() multicodec.Code {
	return u.Code
}

func (u *Unknown) MarshalBinary() ([]byte, error) {
	return u.Payload, nil
}

// UnmarshalBinary implements encoding.BinaryUnmarshaler. data must hold
// exactly one entry.
func (u *Unknown) UnmarshalBinary(data []byte) error {
	r := bytes.NewReader(data)
	n, err := u.ReadFrom(r)
	if err != nil {
		return err
	}
	if n != int64(len(data)) {
		return fmt.Errorf("unexpected %d bytes after %s metadata", int64(len(data))-n, u.Code)
	}
	return nil
}

func (u *Unknown) ReadFrom(r io.Reader) (int64, error) {
	cr := &countingReader{r: r}
	v, err := varint.ReadUvarint(cr)
	if err != nil {
		return cr.readCount, err
	}
	u.Code = multicodec.Code(v)

	size, err := varint.ReadUvarint(cr)
	if err != nil {
		return cr.readCount, err
	}
	// The payload length comes from the input. Check it before allocating
	// the buffer: metadata is never longer than MaxMetadataSize.
	if size > MaxMetadataSize {
		return cr.readCount, fmt.Errorf("%w: payload length %d exceeds %d", ErrTooLong, size, MaxMetadataSize)
	}

	codeSize := varint.UvarintSize(v)
	sizeSize := varint.UvarintSize(size)
	buf := make([]byte, codeSize+sizeSize+int(size))
	varint.PutUvarint(buf, v)
	varint.PutUvarint(buf[codeSize:], size)
	// io.ReadFull, not r.Read: a single Read may return fewer bytes than
	// asked, and with an empty payload it reads nothing, so it does not get
	// io.EOF from a bytes.Reader at the end of the input.
	n, err := io.ReadFull(r, buf[codeSize+sizeSize:])
	readLen := codeSize + sizeSize + n
	if err != nil {
		u.Payload = buf[:readLen]
		return int64(readLen), fmt.Errorf("expected %d readable bytes but read %d: %w", size, n, err)
	}
	u.Payload = buf

	return int64(readLen), nil
}
