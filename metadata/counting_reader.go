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

// maxConsecutiveEmptyReads is how many times in a row ReadByte accepts a Read
// that returns neither a byte nor an error, as bufio.Reader does.
const maxConsecutiveEmptyReads = 100

// ReadByte implements io.ByteReader. It returns the byte whenever one was
// read, even if Read returned it together with an error such as io.EOF. A Read
// that returns neither a byte nor an error is retried, and after
// maxConsecutiveEmptyReads such reads ReadByte returns io.ErrNoProgress.
func (c *countingReader) ReadByte() (byte, error) {
	var b [1]byte
	for range maxConsecutiveEmptyReads {
		n, err := c.Read(b[:])
		if n == 1 {
			return b[0], nil
		}
		if err != nil {
			return 0, err
		}
	}
	return 0, io.ErrNoProgress
}

func (c *countingReader) Read(b []byte) (n int, err error) {
	read, err := c.r.Read(b)
	c.readCount += int64(read)
	return read, err
}
