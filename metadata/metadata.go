package metadata

import (
	"bytes"
	"encoding"
	"errors"
	"fmt"
	"io"
	"maps"
	"sort"

	"github.com/multiformats/go-multicodec"
	"github.com/multiformats/go-varint"
)

type ErrInvalidMetadata struct {
	Message string
}

func (e ErrInvalidMetadata) Error() string {
	return fmt.Sprintf("invalid metadata: %v", e.Message)
}

var (
	_ sort.Interface             = (*Metadata)(nil)
	_ encoding.BinaryMarshaler   = (*Metadata)(nil)
	_ encoding.BinaryUnmarshaler = (*Metadata)(nil)
)

type (
	// Metadata is data that provides information about how to retrieve the advertised content.
	// Note that the content may be avaiable for retrieval over multiple protocols.
	Metadata struct {
		mc        *metadataContext
		protocols []Protocol
	}

	// Protocol represents the retrieval transport protocol of an advertisement.
	//
	// When UnmarshalBinary or ReadFrom returns an error, the state of the
	// Protocol is undefined: it may hold partly decoded or earlier values,
	// and must not be used.
	Protocol interface {
		encoding.BinaryMarshaler
		encoding.BinaryUnmarshaler
		io.ReaderFrom // Implement io.ReaderFrom so that transport can be incrementally decoded.

		// ID is the multicodec of the transport protocol represented by this Protocol.
		ID() multicodec.Code
	}
)

// metadataContext holds context for metadata serialization and deserialization.
type metadataContext struct {
	protocols map[multicodec.Code]func() Protocol
}

// MetadataContext holds context for metadata serialization and deserialization.
type MetadataContext interface {
	WithProtocol(id multicodec.Code, factory func() Protocol) MetadataContext
	New(t ...Protocol) Metadata
}

var Default MetadataContext

func init() {
	d := metadataContext{
		protocols: make(map[multicodec.Code]func() Protocol),
	}
	d.protocols[multicodec.TransportBitswap] = func() Protocol { return &Bitswap{} }
	d.protocols[multicodec.TransportGraphsyncFilecoinv1] = func() Protocol { return &GraphsyncFilecoinV1{} }
	d.protocols[multicodec.TransportIpfsGatewayHttp] = func() Protocol { return &IpfsGatewayHttp{} }
	d.protocols[multicodec.TransportFilecoinPieceHttp] = func() Protocol { return &FilecoinPieceHttp{} }
	d.protocols[transportFilecoinPieceAcl] = func() Protocol { return &FilecoinPieceAcl{} }
	Default = &d
}

// WithProtocol dervies a new MetadataContext including the additional protocol mapping.
func (mc *metadataContext) WithProtocol(id multicodec.Code, factory func() Protocol) MetadataContext {
	derived := metadataContext{
		protocols: make(map[multicodec.Code]func() Protocol),
	}
	maps.Copy(derived.protocols, mc.protocols)
	derived.protocols[id] = factory
	return &derived
}

// New instantiates a new Metadata with the given transports, sorted by
// transport code. Transports with the same code keep their order.
func (mc *metadataContext) New(t ...Protocol) Metadata {
	metadata := Metadata{
		mc:        mc,
		protocols: t,
	}
	sort.Stable(&metadata)
	return metadata
}

func (m *Metadata) Len() int {
	return len(m.protocols)
}

func (m *Metadata) Less(one, other int) bool {
	return m.protocols[one].ID() < m.protocols[other].ID()
}

func (m *Metadata) Swap(one, other int) {
	m.protocols[one], m.protocols[other] = m.protocols[other], m.protocols[one]
}

// Validate checks whether this Metadata is valid.
func (m *Metadata) Validate() error {
	if len(m.protocols) == 0 {
		return errors.New("at least one transport must be specified")
	}

	var lastID multicodec.Code
	for _, transport := range m.protocols {
		if lastID > transport.ID() {
			return errors.New("metadata transports must be sorted by ID")
		}
	}

	//TODO: Assert all IDs are known and transports are unique once we discuss what's techincally valid?
	//      For example, is it valid to have repeated graphsync metadata with different values?
	return nil
}

// Get determines if a given protocol is included in metadata, and if so returned the parsed protocol.
func (m *Metadata) Get(protocol multicodec.Code) Protocol {
	for _, p := range m.protocols {
		if p.ID() == protocol {
			return p
		}
	}
	return nil
}

// Protocols returns the transport protocols advertised in this metadata
func (m *Metadata) Protocols() []multicodec.Code {
	var out []multicodec.Code
	for _, p := range m.protocols {
		out = append(out, p.ID())
	}
	return out
}

// MarshalBinary implements encoding.BinaryMarshaler. It sorts the transports
// by code. Transports with the same code keep their order, so the encoding
// does not depend on the sort algorithm.
func (m *Metadata) MarshalBinary() ([]byte, error) {
	sort.Stable(m)
	var buf bytes.Buffer
	for _, meta := range m.protocols {
		binary, err := meta.MarshalBinary()
		if err != nil {
			return nil, err
		}
		if _, err := buf.Write(binary); err != nil {
			return nil, err
		}
	}
	return buf.Bytes(), nil
}

// UnmarshalBinary implements encoding.BinaryUnmarshaler.
//
// UnmarshalBinary replaces the transports in m with those decoded from data.
// If a transport fails to decode, it returns the error and m keeps the
// transports decoded before it.
//
// data longer than MaxMetadataSize is rejected with ErrTooLong before
// decoding, which also bounds the number of transports decoded.
//
// Metadata comes from providers and is not trusted. If decoding a transport
// panics, UnmarshalBinary recovers and returns the panic as an error, so that
// a decoder bug costs the caller one metadata value, not the process.
func (m *Metadata) UnmarshalBinary(data []byte) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic while decoding metadata: %v", r)
		}
	}()
	m.protocols = nil
	if len(data) > MaxMetadataSize {
		return fmt.Errorf("%w: metadata length %d exceeds %d", ErrTooLong, len(data), MaxMetadataSize)
	}
	for len(data) > 0 {
		v, _, err := varint.FromUvarint(data)
		if err != nil {
			return err
		}
		id := multicodec.Code(v)
		t := m.mc.newTransport(id)

		buf := bytes.NewBuffer(data)
		tLen, err := t.ReadFrom(buf)
		if err != nil {
			return err
		}
		if tLen <= 0 || tLen > int64(len(data)) {
			return fmt.Errorf("transport %s: invalid decoded length %d", id, tLen)
		}
		m.protocols = append(m.protocols, t)
		data = data[tLen:]
	}
	return m.Validate()
}

// Equal checks whether this Metadata is equal with the other Metadata.
// The two are considered equal if they have the same transports with the same order.
//
// Equal covers only valid metadata: transports are compared by their
// encoding, so a transport that cannot be encoded, for example because it
// exceeds MaxMetadataSize, is never equal to anything, not even to itself.
func (m Metadata) Equal(other Metadata) bool {
	if len(m.protocols) != len(other.protocols) {
		return false
	}
	for i, this := range m.protocols {
		equal, err := protocolEqual(this, other.protocols[i])
		if err != nil || !equal {
			return false
		}
	}
	return true
}

// protocolEqual reports whether two transports have the same ID and the same
// encoding. It returns an error if either cannot be encoded.
func protocolEqual(one, other Protocol) (bool, error) {
	if one.ID() != other.ID() {
		return false, nil
	}
	oneBytes, err := one.MarshalBinary()
	if err != nil {
		return false, fmt.Errorf("encoding %s: %w", one.ID(), err)
	}
	otherBytes, err := other.MarshalBinary()
	if err != nil {
		return false, fmt.Errorf("encoding %s: %w", other.ID(), err)
	}
	return bytes.Equal(oneBytes, otherBytes), nil
}

func (mc *metadataContext) newTransport(id multicodec.Code) Protocol {
	if factory, ok := mc.protocols[id]; ok {
		return factory()
	}
	return &Unknown{}
}
