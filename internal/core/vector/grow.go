package vector

import (
	"errors"
	"math"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
)

// GrowFlat 扩容标量 Flat Vector，保留已有值、NULL 和字符串堆引用
func (v *Vector) GrowFlat(count int) error {
	if v == nil || v.Kind != Flat || v.bm == nil || v.scope == nil || (v.count > 0 && v.data == nil) || (v.Type.ID == types.Varchar && v.heap == nil) || count < 0 || count > math.MaxInt-63 {
		return errors.New("vector: invalid flat growth")
	}
	width, fixed := v.Type.FixedSize()
	if v.Type.ID == types.Varchar {
		width, fixed = 24, true
	}
	if !fixed || width <= 0 || v.Type.ID == types.List || v.Type.ID == types.Struct || count > math.MaxInt/width {
		return errors.New("vector: flat growth requires a scalar type and bounded size")
	}
	if count <= v.count {
		return nil
	}
	if v.data == nil {
		data, err := v.bm.Allocate(v.scope, memory.TagVector, count*width)
		if err != nil {
			return err
		}
		v.data = data
	} else if err := v.bm.Resize(v.data, count*width); err != nil {
		return err
	}
	validity := NewValidityMask(count)
	copy(validity.valid, v.validity.valid)
	for row := v.count; row < min(count, (v.count+63)/64*64); row++ {
		validity.SetValid(row, true)
	}
	v.validity, v.count = validity, count
	return nil
}
