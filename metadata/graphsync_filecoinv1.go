package metadata

import (
	"bytes"
	_ "embed"
	"fmt"
	"io"

	"github.com/ipfs/go-cid"
	"github.com/ipld/go-ipld-prime"
	"github.com/ipld/go-ipld-prime/codec/dagcbor"
	"github.com/ipld/go-ipld-prime/node/bindnode"
	"github.com/ipld/go-ipld-prime/schema"
	"github.com/multiformats/go-multicodec"
	"github.com/multiformats/go-varint"
)

var (
	_ Protocol = (*GraphsyncFilecoinV1)(nil)

	//go:embed graphsync_filecoinv1.ipldsch
	schemaBytes                  []byte
	graphSyncFilecoinV1Prototype schema.TypedPrototype
)

func init() {
	typeSystem, err := ipld.LoadSchemaBytes(schemaBytes)
	if err != nil {
		panic(fmt.Errorf("failed to load schema: %w", err))
	}
	t := typeSystem.TypeByName("GraphsyncFilecoinV1")
	graphSyncFilecoinV1Prototype = bindnode.Prototype((*GraphsyncFilecoinV1)(nil), t)
}

// GraphsyncFilecoinV1 represents the indexing metadata for multicodec.TransportGraphsyncFilecoinv1.
type GraphsyncFilecoinV1 struct {
	// PieceCID identifies the piece this data can be found in
	PieceCID cid.Cid
	// VerifiedDeal indicates if the deal is verified
	VerifiedDeal bool
	// FastRetrieval indicates whether the provider claims there is an unsealed copy
	FastRetrieval bool
}

func (dtm *GraphsyncFilecoinV1) ID() multicodec.Code {
	return multicodec.TransportGraphsyncFilecoinv1
}

// MarshalBinary implements encoding.BinaryMarshaler.
func (dtm *GraphsyncFilecoinV1) MarshalBinary() ([]byte, error) {
	buf := bytes.NewBuffer(varint.ToUvarint(uint64(dtm.ID())))
	nd := bindnode.Wrap(dtm, graphSyncFilecoinV1Prototype.Type())
	if err := dagcbor.Encode(nd, buf); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// UnmarshalBinary implements encoding.BinaryUnmarshaler. data must hold
// exactly one graphsync metadata entry.
func (dtm *GraphsyncFilecoinV1) UnmarshalBinary(data []byte) error {
	r := bytes.NewReader(data)
	n, err := dtm.ReadFrom(r)
	if err != nil {
		return err
	}
	if n != int64(len(data)) {
		return fmt.Errorf("unexpected %d bytes after %s metadata", int64(len(data))-n, multicodec.TransportGraphsyncFilecoinv1)
	}
	return nil
}

// ReadFrom reads one graphsync metadata entry from r. The entry has no length
// prefix, so ReadFrom stops at the end of its DAG-CBOR object and leaves the
// rest of r unread, for the transports that follow it in Metadata.
func (dtm *GraphsyncFilecoinV1) ReadFrom(r io.Reader) (n int64, err error) {
	cr := &countingReader{r: r}
	v, err := varint.ReadUvarint(cr)
	if err != nil {
		return cr.readCount, err
	}
	id := multicodec.Code(v)
	if id != multicodec.TransportGraphsyncFilecoinv1 {
		return cr.readCount, fmt.Errorf("transport id does not match %s: %s", multicodec.TransportGraphsyncFilecoinv1, id)
	}

	nb := graphSyncFilecoinV1Prototype.NewBuilder()
	// Same options as dagcbor.Decode, but without reading past the object.
	err = dagcbor.DecodeOptions{
		AllowLinks:         true,
		DontParseBeyondEnd: true,
	}.Decode(nb, cr)
	if err != nil {
		return cr.readCount, err
	}
	nd := nb.Build()
	gm := bindnode.Unwrap(nd).(*GraphsyncFilecoinV1)
	dtm.VerifiedDeal = gm.VerifiedDeal
	dtm.FastRetrieval = gm.FastRetrieval
	dtm.PieceCID = gm.PieceCID
	return cr.readCount, nil
}
