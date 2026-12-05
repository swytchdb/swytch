/*
 * Copyright 2026 Swytch Labs BV
 *
 * This file is part of Swytch.
 *
 * Swytch is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of
 * the License, or (at your option) any later version.
 *
 * Swytch is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with Swytch. If not, see <https://www.gnu.org/licenses/>.
 */

package mysql

import (
	"encoding/binary"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/vitess/go/sqltypes"
	"github.com/shopspring/decimal"
	pb "github.com/swytchdb/engine/cluster/proto"
)

// Stored values. A row is a composite with one scalar entry per column ID; NULL is an absent entry. Integers and
// floating-point values are native engine integers and floats. Every other type is stored as its MySQL text form,
// which the column's type converts back losslessly.

type storage uint8

const (
	storeSigned storage = iota
	storeUnsigned
	storeFloat
	storeText
)

func storageOf(t sql.Type) storage {
	switch {
	case types.IsSigned(t):
		return storeSigned
	case types.IsUnsigned(t), types.IsYear(t), types.IsEnum(t), types.IsSet(t), types.IsBit(t):
		return storeUnsigned
	case types.IsFloat(t):
		return storeFloat
	default:
		return storeText
	}
}

// encodeValue returns the stored form of v, a non-NULL value of type t, as a keyed-entry write.
func encodeValue(ctx *sql.Context, t sql.Type, v any) (*pb.DataEffect, error) {
	d := &pb.DataEffect{Op: pb.EffectOp_INSERT_OP, Merge: pb.MergeRule_LAST_WRITE_WINS}
	switch storageOf(t) {
	case storeSigned:
		i, err := toInt64(v)
		if err != nil {
			return nil, err
		}
		d.Value = &pb.DataEffect_IntVal{IntVal: i}
	case storeUnsigned:
		u, err := toUint64(ctx, t, v)
		if err != nil {
			return nil, err
		}
		d.Value = &pb.DataEffect_IntVal{IntVal: int64(u)}
	case storeFloat:
		switch f := v.(type) {
		case float64:
			d.Value = &pb.DataEffect_FloatVal{FloatVal: f}
		case float32:
			d.Value = &pb.DataEffect_FloatVal{FloatVal: float64(f)}
		default:
			return nil, fmt.Errorf("unexpected %T for %s", v, t)
		}
	default:
		text, err := textOf(ctx, t, v)
		if err != nil {
			return nil, err
		}
		d.Value = &pb.DataEffect_Raw{Raw: append([]byte(nil), text...)}
	}
	return d, nil
}

// textOf returns the MySQL text form of v.
func textOf(ctx *sql.Context, t sql.Type, v any) ([]byte, error) {
	switch s := v.(type) {
	case string:
		return []byte(s), nil
	case []byte:
		return s, nil
	}
	val, err := t.SQL(ctx, nil, v)
	if err != nil {
		return nil, err
	}
	return val.ToBytes(), nil
}

func toInt64(v any) (int64, error) {
	switch i := v.(type) {
	case int8:
		return int64(i), nil
	case int16:
		return int64(i), nil
	case int32:
		return int64(i), nil
	case int64:
		return i, nil
	case int:
		return int64(i), nil
	}
	return 0, fmt.Errorf("unexpected %T for a signed integer column", v)
}

func toUint64(ctx *sql.Context, t sql.Type, v any) (uint64, error) {
	switch i := v.(type) {
	case uint8:
		return uint64(i), nil
	case uint16:
		return uint64(i), nil
	case uint32:
		return uint64(i), nil
	case uint64:
		return i, nil
	case int16: // YEAR
		return uint64(i), nil
	case int8, int32, int64, int:
		n, err := toInt64(v)
		return uint64(n), err
	}
	return 0, fmt.Errorf("unexpected %T for %s", v, t)
}

// decodeValue converts a stored entry back to a value of type t.
func decodeValue(ctx *sql.Context, t sql.Type, d *pb.DataEffect) (any, error) {
	switch storageOf(t) {
	case storeSigned:
		v, _, err := t.Convert(ctx, d.GetIntVal())
		return v, err
	case storeUnsigned:
		u := uint64(d.GetIntVal())
		switch {
		case types.IsYear(t):
			return int16(u), nil
		case types.IsEnum(t):
			return uint16(u), nil
		case types.IsSet(t), types.IsBit(t):
			return u, nil
		}
		v, _, err := t.Convert(ctx, u)
		return v, err
	case storeFloat:
		if t.Type() == sqltypes.Float32 {
			return float32(d.GetFloatVal()), nil
		}
		return d.GetFloatVal(), nil
	default:
		b := d.Decompress()
		if types.IsBinaryType(t) {
			return append([]byte(nil), b...), nil
		}
		if types.IsTextOnly(t) {
			return string(b), nil
		}
		v, _, err := t.Convert(ctx, string(b))
		return v, err
	}
}

// Keys. Index and primary keys are byte strings whose unsigned order is the order in which GMS compares the
// values, and in which values GMS considers equal encode identically. Each component starts with a NULL marker
// (NULL sorts first, as in MySQL); components are prefix-free, so a tuple encoding is the concatenation of its
// components.

const (
	keyNull  = 0x00
	keyValue = 0x01
)

// appendKey appends the encoding of v, a value of type t, to dst.
func appendKey(ctx *sql.Context, dst []byte, t sql.Type, v any) ([]byte, error) {
	if v == nil {
		return append(dst, keyNull), nil
	}
	dst = append(dst, keyValue)
	switch {
	case types.IsSigned(t):
		i, err := toInt64(v)
		if err != nil {
			return nil, err
		}
		return binary.BigEndian.AppendUint64(dst, uint64(i)^(1<<63)), nil
	case types.IsUnsigned(t), types.IsYear(t), types.IsEnum(t), types.IsSet(t), types.IsBit(t):
		u, err := toUint64(ctx, t, v)
		if err != nil {
			return nil, err
		}
		return binary.BigEndian.AppendUint64(dst, u), nil
	case types.IsFloat(t):
		var f float64
		switch x := v.(type) {
		case float64:
			f = x
		case float32:
			f = float64(x)
		default:
			return nil, fmt.Errorf("unexpected %T for %s", v, t)
		}
		if f == 0 {
			f = 0 // -0 and +0 compare equal
		}
		bits := math.Float64bits(f)
		if bits&(1<<63) != 0 {
			bits = ^bits
		} else {
			bits |= 1 << 63
		}
		return binary.BigEndian.AppendUint64(dst, bits), nil
	case types.IsDecimal(t):
		d, ok := v.(decimal.Decimal)
		if !ok {
			return nil, fmt.Errorf("unexpected %T for %s", v, t)
		}
		return appendDecimalKey(dst, d), nil
	case types.IsTime(t):
		tm, ok := v.(time.Time)
		if !ok {
			return nil, fmt.Errorf("unexpected %T for %s", v, t)
		}
		return binary.BigEndian.AppendUint64(dst, uint64(tm.UnixMicro())^(1<<63)), nil
	case types.IsTimespan(t):
		ts, ok := v.(types.Timespan)
		if !ok {
			return nil, fmt.Errorf("unexpected %T for %s", v, t)
		}
		return binary.BigEndian.AppendUint64(dst, uint64(int64(ts))^(1<<63)), nil
	case types.IsText(t):
		st := t.(sql.StringType)
		collation := st.Collation()
		s, err := asString(v)
		if err != nil {
			return nil, err
		}
		if collation == sql.Collation_binary {
			return appendBytesKey(dst, []byte(s)), nil
		}
		if collation.IsPadSpace() {
			s = collation.TrimRightSpace(s)
		}
		scanner := sql.NewWeightScanner(collation, s)
		for {
			w, ok := scanner.Next()
			if !ok {
				break
			}
			dst = append(dst, 0x01)
			dst = binary.BigEndian.AppendUint32(dst, uint32(w))
		}
		return append(dst, 0x00), nil
	default:
		text, err := textOf(ctx, t, v)
		if err != nil {
			return nil, err
		}
		return appendBytesKey(dst, text), nil
	}
}

func asString(v any) (string, error) {
	switch s := v.(type) {
	case string:
		return s, nil
	case []byte:
		return string(s), nil
	}
	return "", fmt.Errorf("unexpected %T for a string column", v)
}

// appendBytesKey escapes 0x00 as 0x00 0xFF and terminates with 0x00 0x00, which keeps byte order and is prefix-free.
func appendBytesKey(dst, b []byte) []byte {
	for _, c := range b {
		if c == 0 {
			dst = append(dst, 0x00, 0xFF)
		} else {
			dst = append(dst, c)
		}
	}
	return append(dst, 0x00, 0x00)
}

// appendDecimalKey encodes a decimal as its sign, then its decimal exponent and digits, inverted for negative values.
func appendDecimalKey(dst []byte, d decimal.Decimal) []byte {
	switch d.Sign() {
	case 0:
		return append(dst, 0x80)
	case -1:
		dst = append(dst, 0x7F)
		start := len(dst)
		dst = appendMagnitude(dst, d.Neg())
		for i := start; i < len(dst); i++ {
			dst[i] = ^dst[i]
		}
		return dst
	default:
		return appendMagnitude(append(dst, 0x81), d)
	}
}

// appendMagnitude encodes a positive decimal as 0.d1d2… × 10^e: e as a sign-flipped big-endian int32, then the
// digits without trailing zeros, each as '1'+digit (so that no digit byte is the 0x00 terminator), then 0x00.
func appendMagnitude(dst []byte, d decimal.Decimal) []byte {
	digits := d.Coefficient().String()
	exp := int32(d.Exponent()) + int32(len(digits))
	digits = strings.TrimRight(digits, "0")
	dst = binary.BigEndian.AppendUint32(dst, uint32(exp)^(1<<31))
	for i := 0; i < len(digits); i++ {
		dst = append(dst, digits[i]-'0'+1)
	}
	return append(dst, 0x00)
}
