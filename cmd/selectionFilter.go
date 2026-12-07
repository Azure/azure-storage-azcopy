package cmd

import (
	"errors"

	"github.com/Azure/azure-storage-azcopy/v10/common"
)

// SelectionFilter applies a host-compiled file selector to job-root-relative paths.
// Directories remain traversable; folder-property transfers are disabled separately.
// Match must be immutable and safe for concurrent calls.
type SelectionFilter struct {
	match  func(string) bool
	prefix string
}

func NewSelectionFilter(match func(string) bool) (*SelectionFilter, error) {
	if match == nil {
		return nil, errors.New("selection requires a compiled path matcher")
	}
	return &SelectionFilter{match: match}, nil
}

func (f *SelectionFilter) DoesSupportThisOS() (string, bool) { return "", true }
func (f *SelectionFilter) AppliesOnlyToFiles() bool          { return false }

func (f *SelectionFilter) DoesPass(object StoredObject) bool {
	if object.entityType == common.EEntityType.Folder() {
		return true
	}
	path := object.relativePath
	if path == "" {
		path = object.name
	}
	if f.prefix != "" {
		path = f.prefix + common.AZCOPY_PATH_SEPARATOR_STRING + path
	}
	return f.match(path)
}

func scopeSelectionFilters(filters []ObjectFilter, prefix string) []ObjectFilter {
	var scoped []ObjectFilter
	for index, filter := range filters {
		if selection, ok := filter.(*SelectionFilter); ok {
			if scoped == nil {
				scoped = append([]ObjectFilter(nil), filters...)
			}
			local := *selection
			local.prefix = prefix
			scoped[index] = &local
		}
	}
	if scoped == nil {
		return filters
	}
	return scoped
}
