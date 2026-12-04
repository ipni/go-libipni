package metadata

import "io"

var (
	_ io.Reader     = (*countingReader)(nil)
	_ io.ByteReader = (*countingReader)(nil)
)

type countingReader struct {
	readCount int64
	r         io.Reader
}

// ReadByte implements io.ByteReader. It returns the byte whenever one was
// read, even if Read returned it together with an error such as io.EOF, and
// returns io.ErrNoProgress when Read returns neither a byte nor an error.
func (c *countingReader) ReadByte() (byte, error) {
	var b [1]byte
	n, err := c.Read(b[:])
	if n == 1 {
		return b[0], nil
	}
	if err == nil {
		err = io.ErrNoProgress
	}
	return 0, err
}

func (c *countingReader) Read(b []byte) (n int, err error) {
	read, err := c.r.Read(b)
	c.readCount += int64(read)
	return read, err
}
