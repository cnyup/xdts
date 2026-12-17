package engine

import (
	"errors"
	"sort"
	"strconv"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/iproto"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	valuev1alpha1 "xdts.io/mysql/proto/value/v1alpha1"
)

// estimatedRowSize is the size a row has as JSON. A row that cannot be encoded has none
// yet: a later stage may still cure it, by rereading the row from the source or by
// dropping the column in a script. It is then sized as Protobuf, which is of the same
// order, so that it still counts against the limits on the size of a batch.
func estimatedRowSize(event *datav1alpha1.RowEvent) int {
	if size, err := iproto.EncodedJSONSize(event); err == nil {
		return size
	}
	return proto.Size(event)
}

// estimatedRowsSize is estimatedRowSize for the rows of a transaction.
func estimatedRowsSize(events []*datav1alpha1.RowEvent) int {
	if size, ok := datav1alpha1.RowsJSONSize(events); ok {
		return size
	}
	if size, err := iproto.EncodedJSONSize(events); err == nil {
		return size
	}
	total := 0
	for _, event := range events {
		total += proto.Size(event)
	}
	return total
}

// newEncodeError says that the rows of a batch cannot be encoded as JSON, where the batch is
// final and nothing can cure it. Text that is not valid UTF-8 is what does it in practice,
// and is named by its table and column, never by its value: it is a column of a character
// set that the pipeline does not transcode.
func newEncodeError(what string, events []*datav1alpha1.RowEvent) error {
	message := what + " cannot be encoded as json"
	for _, event := range events {
		if event.Kind == "ddl" {
			if !utf8.ValidString(event.Sql) {
				return errors.New(message + ": the ddl statement for " + event.Schema + "." + event.Table + " is not valid utf-8; transcoding is not supported")
			}
			continue
		}
		for _, image := range []map[string]*valuev1alpha1.SQLValue{event.After, event.Before} {
			names := make([]string, 0, len(image))
			for name := range image {
				names = append(names, name)
			}
			sort.Strings(names)
			for _, name := range names {
				if !utf8.ValidString(image[name].GetStringValue()) {
					return errors.New(message + ": column " + strconv.Quote(name) + " of " + event.Schema + "." + event.Table + " holds text that is not valid utf-8; transcoding is not supported")
				}
			}
		}
	}
	return errors.New(message)
}
