package metadata_test

import (
	"bytes"
	"io"
	"slices"
	"testing"

	"github.com/ipfs/go-test/random"
	"github.com/ipni/go-libipni/metadata"
	"github.com/multiformats/go-multicodec"
	"github.com/multiformats/go-varint"
	"github.com/stretchr/testify/require"
)

func TestRoundTripDataTransferFilecoin(t *testing.T) {
	cids := random.Cids(4)
	filecoinV1Datas := []*metadata.GraphsyncFilecoinV1{
		{
			PieceCID:      cids[0],
			VerifiedDeal:  false,
			FastRetrieval: false,
		},
		{
			PieceCID:      cids[1],
			VerifiedDeal:  false,
			FastRetrieval: true,
		},
		{
			PieceCID:      cids[2],
			VerifiedDeal:  true,
			FastRetrieval: true,
		},
		{
			PieceCID:      cids[3],
			VerifiedDeal:  true,
			FastRetrieval: true,
		},
	}
	for _, src := range filecoinV1Datas {
		require.Equal(t, multicodec.TransportGraphsyncFilecoinv1, src.ID())

		asBytes, err := src.MarshalBinary()
		require.NoError(t, err)

		dst := &metadata.GraphsyncFilecoinV1{}
		err = dst.UnmarshalBinary(asBytes)
		require.NoError(t, err)
		require.Equal(t, src, dst)
	}
}

func TestGraphsyncFilecoinV1Metadata_FromIndexerMetadataErr(t *testing.T) {
	dst := &metadata.GraphsyncFilecoinV1{}
	err := dst.UnmarshalBinary(varint.ToUvarint(uint64(multicodec.TransportBitswap)))
	require.Errorf(t, err, "invalid transport ID: transport-bitswap")
}

func TestGraphsyncFilecoinV1_FollowedByOtherTransports(t *testing.T) {
	gs := &metadata.GraphsyncFilecoinV1{
		PieceCID:      random.Cids(1)[0],
		VerifiedDeal:  true,
		FastRetrieval: true,
	}
	gsBytes, err := gs.MarshalBinary()
	require.NoError(t, err)

	t.Run("Metadata decodes the transports after graphsync", func(t *testing.T) {
		data := slices.Concat(
			bitswapBytes,
			gsBytes,
			gatewayBytes,
			aclBytes,
			unknownEmptyBytes,
			pieceBytes,
		)
		subject := metadata.Default.New()
		require.NoError(t, subject.UnmarshalBinary(data))
		want := metadata.Default.New(
			&metadata.Bitswap{},
			gs,
			&metadata.IpfsGatewayHttp{},
			&metadata.FilecoinPieceAcl{},
			&metadata.Unknown{Code: unknownEmptyID, Payload: unknownEmptyBytes},
			&metadata.FilecoinPieceHttp{},
		)
		require.True(t, want.Equal(subject))

		// Round trip.
		got, err := subject.MarshalBinary()
		require.NoError(t, err)
		require.Equal(t, data, got)
	})

	t.Run("ReadFrom stops at the end of the graphsync entry", func(t *testing.T) {
		var decoded metadata.GraphsyncFilecoinV1
		n, err := decoded.ReadFrom(bytes.NewReader(concat(gsBytes, gatewayBytes)))
		require.NoError(t, err)
		require.Equal(t, int64(len(gsBytes)), n)
		require.Equal(t, *gs, decoded)
	})

	t.Run("UnmarshalBinary rejects bytes after the graphsync entry", func(t *testing.T) {
		var decoded metadata.GraphsyncFilecoinV1
		err := decoded.UnmarshalBinary(concat(gsBytes, gatewayBytes))
		require.ErrorContains(t, err, "unexpected 3 bytes after")
	})

	t.Run("truncated graphsync entry is an error", func(t *testing.T) {
		truncated := gsBytes[:len(gsBytes)-5]

		var decoded metadata.GraphsyncFilecoinV1
		_, err := decoded.ReadFrom(bytes.NewReader(truncated))
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)

		// Through Metadata, the transports before it are kept.
		subject := metadata.Default.New()
		err = subject.UnmarshalBinary(concat(bitswapBytes, truncated))
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.Equal(t, []multicodec.Code{multicodec.TransportBitswap}, subject.Protocols())
	})
}
