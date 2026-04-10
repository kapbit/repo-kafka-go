package common

import "github.com/mus-format/mus-go/varint"

type ChptCodec struct{}

func (c ChptCodec) Marshal(chpt int64) []byte {
	bs := make([]byte, varint.Int64.Size(chpt))
	varint.Int64.Marshal(chpt, bs)
	return bs
}

func (c ChptCodec) Unmarshal(bs []byte) (int64, error) {
	chpt, _, err := varint.Int64.Unmarshal(bs)
	return chpt, err
}
