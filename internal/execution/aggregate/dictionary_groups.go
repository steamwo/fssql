package aggregate

import (
	"context"
	"encoding/binary"
	"errors"

	"github.com/steamwo/fssql/internal/core/vector"
	exechash "github.com/steamwo/fssql/internal/execution/hash"
)

const maxGroupDictionaryEntries = 512

// findDictionaryGroups hashes and compares each referenced dictionary entry
// once, then scatters its group ID. Unreferenced dictionary entries must never
// create empty groups, and distinct entries with equal values share a group.
func (a *HashAggregate) findDictionaryGroups(ctx context.Context, projected *vector.DataChunk, groupIDs []int) (bool, error) {
	if len(projected.Columns) != 1 {
		return false, nil
	}
	key := projected.Columns[0]
	child := key
	var selections [16]vector.SelectionVector
	depth := 0
	for {
		base, selection, dictionary := child.Dictionary()
		if !dictionary {
			break
		}
		if depth == len(selections) {
			return false, nil
		}
		selections[depth] = selection
		depth++
		child = base
	}
	if depth == 0 {
		return false, nil
	}
	entries := child.Count()
	if child.Kind == vector.Constant && entries > 0 {
		entries = 1
	}
	if entries > maxGroupDictionaryEntries {
		return false, nil
	}
	if projected.Cardinality > key.Count() {
		return true, errors.New("aggregate dictionary cardinality mismatch")
	}
	var entryToUnique [maxGroupDictionaryEntries]int
	for i := 0; i < entries; i++ {
		entryToUnique[i] = -1
	}
	var used [maxGroupDictionaryEntries]int
	unique := 0
	for row := 0; row < projected.Cardinality; row++ {
		if row&255 == 0 {
			if err := ctx.Err(); err != nil {
				return true, err
			}
		}
		entry := row
		for i := 0; i < depth; i++ {
			if entry < 0 || entry >= selections[i].Len() {
				return true, errors.New("aggregate dictionary selection out of range")
			}
			entry = selections[i].Get(entry)
		}
		if child.Kind == vector.Constant {
			entry = 0
		}
		if entry < 0 || entry >= entries {
			return true, errors.New("aggregate dictionary index out of range")
		}
		if entryToUnique[entry] < 0 {
			entryToUnique[entry] = unique
			used[unique] = entry
			unique++
		}
		groupIDs[row] = entryToUnique[entry]
	}
	if unique*2 > projected.Cardinality {
		return false, nil
	}
	var groups [maxGroupDictionaryEntries]int
	if err := a.resolveDictionaryGroups(ctx, child, used[:unique], groups[:unique]); err != nil {
		return true, err
	}
	for row := range groupIDs {
		groupIDs[row] = groups[groupIDs[row]]
	}
	return true, nil
}

// resolveDictionaryGroups preserves full key equality (including NULL,
// duplicate dictionary entries, NaNs and signed zero) and first-seen order.
func (a *HashAggregate) resolveDictionaryGroups(ctx context.Context, child *vector.Vector, used, groups []int) error {
	uniqueKeys, err := vector.NewDictionary(child, vector.SelectionFromRows(used))
	if err != nil {
		return err
	}
	defer uniqueKeys.Release()
	keys := &vector.DataChunk{Columns: []*vector.Vector{uniqueKeys}, Cardinality: len(used)}
	var hashes [maxGroupDictionaryEntries]uint64
	if err := exechash.HashChunk(keys, a.groupKeys, hashes[:len(used)]); err != nil {
		return err
	}
	return a.findOrCreateGroups(ctx, keys, hashes[:len(used)], groups)
}

// consumeDictionaryCounts reduces GROUP BY key, COUNT(*) and DISTINCT to
// a bounded histogram. Only referenced entries reach the real hash table;
// dictionary IDs are local to one batch and must never be reused as groups.
func (a *HashAggregate) consumeDictionaryCounts(ctx context.Context, projected *vector.DataChunk) (bool, error) {
	if len(a.specs) > 1 || len(a.specs) == 1 && a.specs[0].Spec.Kind != CountStar {
		return false, nil
	}
	child, sel, ok := projected.Columns[0].Dictionary()
	if !ok || child.Kind != vector.Flat || child.Count() > maxGroupDictionaryEntries || child.Count()*2 > projected.Cardinality {
		return false, nil
	}
	if projected.Cardinality > sel.Len() {
		return true, errors.New("aggregate dictionary cardinality mismatch")
	}
	var counts [maxGroupDictionaryEntries]uint32
	var used, groups [maxGroupDictionaryEntries]int
	unique := 0
	for row := 0; row < projected.Cardinality; row++ {
		if row&255 == 0 {
			if err := ctx.Err(); err != nil {
				return true, err
			}
		}
		id := sel.Get(row)
		if id < 0 || id >= child.Count() {
			return true, errors.New("aggregate dictionary index out of range")
		}
		if counts[id] == 0 {
			used[unique] = id
			unique++
		}
		counts[id]++
	}
	if err := a.resolveDictionaryGroups(ctx, child, used[:unique], groups[:unique]); err != nil {
		return true, err
	}
	if len(a.specs) != 0 {
		states := a.states.Bytes()
		for i, id := range used[:unique] {
			st := a.stateAt(states, groups[i], 0)
			binary.LittleEndian.PutUint64(st[8:], binary.LittleEndian.Uint64(st[8:])+uint64(counts[id]))
			st[0] = 1
		}
	}
	return true, nil
}
