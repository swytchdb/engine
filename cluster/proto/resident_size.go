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
 *
 * Additional permissions under GNU AGPL version 3 section 7 apply to
 * this file. See the NOTICE.md file distributed with this source code
 * for the current set of additional permissions.
 */

package proto

import (
	"unsafe"

	"github.com/swytchdb/engine/memsize"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func sliceBytes[T any](s []T) int64 {
	var item T

	return memsize.Alloc(int64(cap(s)) * int64(unsafe.Sizeof(item)))
}

func mapBytes[K comparable, V any](m map[K]V) int64 {
	if m == nil {
		return 0
	}

	var (
		key   K
		value V
	)

	return memsize.Map(len(m), int64(unsafe.Sizeof(key)+unsafe.Sizeof(value)))
}

func timestampBytes(ts *timestamppb.Timestamp) int64 {
	if ts == nil {
		return 0
	}

	return memsize.Alloc(int64(unsafe.Sizeof(*ts))) + sliceBytes(ts.ProtoReflect().GetUnknown())
}

// EstimatedResidentBytes charges the effect's decoded messages and backing buffers
// independently, even when another vertex shares them. Byte buffers are sized by
// capacity without reading their contents.
func (x *Effect) EstimatedResidentBytes() int64 {
	if x == nil {
		return 0
	}

	n := memsize.Alloc(int64(unsafe.Sizeof(*x))) + sliceBytes(x.unknownFields)
	n += sliceBytes(x.GetKey())
	n += timestampBytes(x.GetHlc())

	n += sliceBytes(x.GetDeps())
	for _, item := range x.GetDeps() {
		n += item.residentBytes()
	}

	n += memsize.Alloc(int64(len(x.GetTxnId())))
	n += sliceBytes(x.GetForkChoiceHash())
	n += sliceBytes(x.GetVirtual())

	n += sliceBytes(x.GetEvidencePackage())
	for _, item := range x.GetEvidencePackage() {
		n += item.residentBytes()
	}

	n += sliceBytes(x.GetIKey())
	switch value := x.GetKind().(type) {
	case *Effect_Data:
		n += memsize.Alloc(int64(unsafe.Sizeof(*value))) + value.Data.residentBytes()
	case *Effect_Meta:
		n += memsize.Alloc(int64(unsafe.Sizeof(*value))) + value.Meta.residentBytes()
	case *Effect_TxnBind:
		n += memsize.Alloc(int64(unsafe.Sizeof(*value))) + value.TxnBind.residentBytes()
	case *Effect_Snapshot:
		n += memsize.Alloc(int64(unsafe.Sizeof(*value))) + value.Snapshot.residentBytes()
	case *Effect_Subscription:
		n += memsize.Alloc(int64(unsafe.Sizeof(*value))) + value.Subscription.residentBytes()
	case *Effect_Noop:
		n += memsize.Alloc(int64(unsafe.Sizeof(*value))) + value.Noop.residentBytes()
	case *Effect_Observation:
		n += memsize.Alloc(int64(unsafe.Sizeof(*value))) + value.Observation.residentBytes()
	case *Effect_RowWrite:
		n += memsize.Alloc(int64(unsafe.Sizeof(*value))) + value.RowWrite.residentBytes()
	case *Effect_PubsubMessage:
		n += memsize.Alloc(int64(unsafe.Sizeof(*value))) + value.PubsubMessage.residentBytes()
	}

	return n
}

func (x *EffectRef) residentBytes() int64 {
	if x == nil {
		return 0
	}

	return memsize.Alloc(int64(unsafe.Sizeof(*x))) + sliceBytes(x.unknownFields)
}

func (x *EvidenceRecord) residentBytes() int64 {
	if x == nil {
		return 0
	}

	n := memsize.Alloc(int64(unsafe.Sizeof(*x))) + sliceBytes(x.unknownFields)
	n += x.GetRef().residentBytes()
	n += sliceBytes(x.GetEffectData())

	return n
}

func (x *DataEffect) residentBytes() int64 {
	if x == nil {
		return 0
	}

	n := memsize.Alloc(int64(unsafe.Sizeof(*x))) + sliceBytes(x.unknownFields)
	n += sliceBytes(x.GetReference())

	n += sliceBytes(x.GetId())
	switch value := x.GetValue().(type) {
	case *DataEffect_Raw:
		n += memsize.Alloc(int64(unsafe.Sizeof(*value))) + sliceBytes(value.Raw)
	case *DataEffect_IntVal:
		n += memsize.Alloc(int64(unsafe.Sizeof(*value)))
	case *DataEffect_FloatVal:
		n += memsize.Alloc(int64(unsafe.Sizeof(*value)))
	case *DataEffect_Compressed:
		n += memsize.Alloc(int64(unsafe.Sizeof(*value))) + value.Compressed.residentBytes()
	case *DataEffect_Child:
		n += memsize.Alloc(int64(unsafe.Sizeof(*value))) + sliceBytes(value.Child)
	}

	return n
}

func (x *MetaEffect) residentBytes() int64 {
	if x == nil {
		return 0
	}

	n := memsize.Alloc(int64(unsafe.Sizeof(*x))) + sliceBytes(x.unknownFields)
	n += timestampBytes(x.GetExpiresAt())
	n += sliceBytes(x.GetElementId())

	return n
}

func (x *TransactionalBindEffect) residentBytes() int64 {
	if x == nil {
		return 0
	}

	n := memsize.Alloc(int64(unsafe.Sizeof(*x))) + sliceBytes(x.unknownFields)

	n += sliceBytes(x.GetKeys())
	for _, item := range x.GetKeys() {
		n += item.residentBytes()
	}

	n += timestampBytes(x.GetTxnHlc())

	n += x.GetSubscribers().residentBytes()

	return n
}

func (x *SnapshotEffect) residentBytes() int64 {
	if x == nil {
		return 0
	}

	n := memsize.Alloc(int64(unsafe.Sizeof(*x))) + sliceBytes(x.unknownFields)
	n += x.GetState().residentBytes()

	n += mapBytes(x.GetTxnVerdicts())
	for key := range x.GetTxnVerdicts() {
		n += memsize.Alloc(int64(len(key)))
	}

	n += x.GetPrevSnapshot().residentBytes()
	n += x.GetEvidence().residentBytes()
	n += x.GetOutstandingSubscribers().residentBytes()

	return n
}

func (x *SubscriptionEffect) residentBytes() int64 {
	if x == nil {
		return 0
	}

	return memsize.Alloc(int64(unsafe.Sizeof(*x))) + sliceBytes(x.unknownFields)
}

func (x *NoopEffect) residentBytes() int64 {
	if x == nil {
		return 0
	}

	return memsize.Alloc(int64(unsafe.Sizeof(*x))) + sliceBytes(x.unknownFields)
}

func (x *ObservationEffect) residentBytes() int64 {
	if x == nil {
		return 0
	}

	n := memsize.Alloc(int64(unsafe.Sizeof(*x))) + sliceBytes(x.unknownFields)
	n += x.GetPredicate().residentBytes()

	return n
}

func (x *RowWriteEffect) residentBytes() int64 {
	if x == nil {
		return 0
	}

	n := memsize.Alloc(int64(unsafe.Sizeof(*x))) + sliceBytes(x.unknownFields)
	n += sliceBytes(x.GetPk())

	n += sliceBytes(x.GetColumns())
	for _, item := range x.GetColumns() {
		n += item.residentBytes()
	}

	return n
}

func (x *PubSubMessage) residentBytes() int64 {
	if x == nil {
		return 0
	}

	n := memsize.Alloc(int64(unsafe.Sizeof(*x))) + sliceBytes(x.unknownFields)
	n += sliceBytes(x.GetChannel())
	n += sliceBytes(x.GetPayload())

	return n
}

func (x *CompressedValue) residentBytes() int64 {
	if x == nil {
		return 0
	}

	n := memsize.Alloc(int64(unsafe.Sizeof(*x))) + sliceBytes(x.unknownFields)
	n += sliceBytes(x.GetData())

	return n
}

func (x *TransactionalBindEffect_KeyBind) residentBytes() int64 {
	if x == nil {
		return 0
	}

	n := memsize.Alloc(int64(unsafe.Sizeof(*x))) + sliceBytes(x.unknownFields)
	n += sliceBytes(x.GetKey())

	n += sliceBytes(x.GetConsumedTips())
	for _, item := range x.GetConsumedTips() {
		n += item.residentBytes()
	}

	n += x.GetNewTip().residentBytes()

	return n
}

func (x *SubscriberSet) residentBytes() int64 {
	if x == nil {
		return 0
	}

	n := memsize.Alloc(int64(unsafe.Sizeof(*x))) + sliceBytes(x.unknownFields)
	n += sliceBytes(x.GetNodeIds())

	return n
}

func (x *ReducedEffect) residentBytes() int64 {
	if x == nil {
		return 0
	}

	n := memsize.Alloc(int64(unsafe.Sizeof(*x))) + sliceBytes(x.unknownFields)
	n += timestampBytes(x.GetHlc())
	n += x.GetScalar().residentBytes()

	n += mapBytes(x.GetNetAdds())
	for key, value := range x.GetNetAdds() {
		n += memsize.Alloc(int64(len(key))) + value.residentBytes()
	}

	n += mapBytes(x.GetNetRemoves())
	for key := range x.GetNetRemoves() {
		n += memsize.Alloc(int64(len(key)))
	}

	n += sliceBytes(x.GetOrderedElements())
	for _, item := range x.GetOrderedElements() {
		n += item.residentBytes()
	}

	n += timestampBytes(x.GetExpiresAt())

	n += mapBytes(x.GetSubscribers())

	n += sliceBytes(x.GetForkChoiceHash())

	n += mapBytes(x.GetPartitions())
	for key, value := range x.GetPartitions() {
		n += memsize.Alloc(int64(len(key))) + value.residentBytes()
	}

	return n
}

func (x *BindEvidence) residentBytes() int64 {
	if x == nil {
		return 0
	}

	n := memsize.Alloc(int64(unsafe.Sizeof(*x))) + sliceBytes(x.unknownFields)

	n += sliceBytes(x.GetBinds())
	for _, item := range x.GetBinds() {
		n += item.residentBytes()
	}

	n += sliceBytes(x.GetDeps())
	for _, item := range x.GetDeps() {
		n += item.residentBytes()
	}

	return n
}

func (x *Predicate) residentBytes() int64 {
	if x == nil {
		return 0
	}

	n := memsize.Alloc(int64(unsafe.Sizeof(*x))) + sliceBytes(x.unknownFields)

	n += sliceBytes(x.GetChildren())
	for _, item := range x.GetChildren() {
		n += item.residentBytes()
	}

	n += x.GetChild().residentBytes()
	n += x.GetLiteral().residentBytes()

	return n
}

func (x *TypedValue) residentBytes() int64 {
	if x == nil {
		return 0
	}

	n := memsize.Alloc(int64(unsafe.Sizeof(*x))) + sliceBytes(x.unknownFields)
	n += memsize.Alloc(int64(len(x.GetTextVal())))
	n += sliceBytes(x.GetBlobVal())

	return n
}

func (x *ReducedElement) residentBytes() int64 {
	if x == nil {
		return 0
	}

	n := memsize.Alloc(int64(unsafe.Sizeof(*x))) + sliceBytes(x.unknownFields)
	n += x.GetData().residentBytes()
	n += timestampBytes(x.GetHlc())
	n += timestampBytes(x.GetExpiresAt())
	n += sliceBytes(x.GetForkChoiceHash())

	return n
}
