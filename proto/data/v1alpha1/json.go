// JSON adapters for the API messages. Schemas remain defined in generated.proto.
package v1alpha1

import valuev1alpha1 "xdts.io/mysql/proto/value/v1alpha1"

// MarshalJSON encodes the API JSON representation.
func (v *RowEvent) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *RowEvent) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (v *DataBatch) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *DataBatch) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (v *FileEvent) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *FileEvent) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// JSONSize reports the size that the JSON of the event has, without making the JSON. ok is false when
// only the encoder can say, and then it also says whether the event can be encoded at all.
func (v *RowEvent) JSONSize() (int, bool) { return valuev1alpha1.MessageJSONSize(v) }

// JSONSize reports the size that the JSON of the batch has, without making the JSON. ok is false when
// only the encoder can say, and then it also says whether the batch can be encoded at all.
func (v *DataBatch) JSONSize() (int, bool) { return valuev1alpha1.MessageJSONSize(v) }

// JSONSize reports the size that the JSON of the file event has, without making the JSON. ok is false
// when only the encoder can say, and then it also says whether the event can be encoded at all.
func (v *FileEvent) JSONSize() (int, bool) { return valuev1alpha1.MessageJSONSize(v) }

// RowsJSONSize reports the size of the JSON array that json.Marshal writes for the events, without
// making it. A nil list is null, and a nil event in it is too, as the encoder writes them. ok is false
// when only the encoder can say.
func RowsJSONSize(events []*RowEvent) (int, bool) {
	if events == nil {
		return len("null"), true
	}
	total := 2
	for _, event := range events {
		size, ok := event.JSONSize()
		if !ok {
			return 0, false
		}
		total += size
	}
	return total + max(0, len(events)-1), true
}
