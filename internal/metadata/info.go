// Package metadata fetches torrent metadata from peers (BEP 9 and 10) and
// parses it. Everything it reads is untrusted.
package metadata

import (
	"cmp"
	"crypto/sha1"
	"crypto/sha256"
	"errors"
	"math"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
)

const (
	maxNameLen   = 512
	maxPathLen   = 1024
	maxPathDepth = 64
)

// Info describes a torrent's contents.
type Info struct {
	Name      string
	Size      int64
	Files     []File
	FileCount int // stays the same when KeepLargest shortens Files

	// The full infohashes. Hybrid torrents have both, others only one.
	V1 []byte // SHA-1; nil if v1 clients can't use the torrent
	V2 []byte // SHA-256; nil if it is not a v2 torrent
}

// File is one file in a torrent. Path is for display only.
type File struct {
	Path string
	Size int64
}

type rawInfo struct {
	Name     string            `bencode:"name"`
	NameUTF8 string            `bencode:"name.utf-8"`
	Length   *int64            `bencode:"length"`
	Files    []rawFile         `bencode:"files"`
	FileTree metainfo.FileTree `bencode:"file tree"`
}

type rawFile struct {
	Length   int64    `bencode:"length"`
	Path     []string `bencode:"path"`
	PathUTF8 []string `bencode:"path.utf-8"`
	Attr     string   `bencode:"attr"`
}

// Matches reports whether b is the metadata that hash stands for: its SHA-1,
// or for v2 torrents its SHA-256 cut to 20 bytes.
func Matches(b []byte, hash [20]byte) bool {
	if sha1.Sum(b) == hash {
		return true
	}
	v2 := sha256.Sum256(b)
	return [20]byte(v2[:20]) == hash
}

// ParseInfo decodes an info dictionary.
func ParseInfo(b []byte) (*Info, error) {
	var raw rawInfo
	if err := bencode.Unmarshal(b, &raw); err != nil {
		return nil, err
	}
	info := &Info{Name: clean(raw.Name, maxNameLen)}
	if name := clean(raw.NameUTF8, maxNameLen); name != "" {
		info.Name = name
	}
	if info.Name == "" {
		info.Name = "(unnamed)"
	}

	var err error
	switch {
	case len(raw.Files) > 0:
		for _, f := range raw.Files {
			if strings.Contains(f.Attr, "p") { // padding, BEP 47
				continue
			}
			path := f.Path
			if len(f.PathUTF8) > 0 {
				path = f.PathUTF8
			}
			if err = info.add(path, f.Length); err != nil {
				return nil, err
			}
		}
	case raw.Length != nil:
		err = info.add([]string{info.Name}, *raw.Length)
	default:
		err = info.addTree(nil, &raw.FileTree)
	}
	if err != nil {
		return nil, err
	}
	if info.FileCount == 0 {
		return nil, errors.New("torrent has no files")
	}
	// Each version has its own way to list files, and hybrids use both.
	if len(raw.Files) > 0 || raw.Length != nil {
		v1 := sha1.Sum(b)
		info.V1 = v1[:]
	}
	if len(raw.FileTree.Dir) > 0 {
		v2 := sha256.Sum256(b)
		info.V2 = v2[:]
	}
	return info, nil
}

func (i *Info) add(path []string, size int64) error {
	if size < 0 || size > math.MaxInt64-i.Size {
		return errors.New("impossible file size")
	}
	i.Size += size
	i.FileCount++
	i.Files = append(i.Files, File{Path: joinPath(path), Size: size})
	return nil
}

// KeepLargest reduces Files to the n largest, in their original order.
func (i *Info) KeepLargest(n int) {
	if len(i.Files) <= n {
		return
	}
	order := make([]int, len(i.Files))
	for k := range order {
		order[k] = k
	}
	slices.SortStableFunc(order, func(a, b int) int { return cmp.Compare(i.Files[b].Size, i.Files[a].Size) })
	order = order[:n]
	slices.Sort(order)
	kept := make([]File, n)
	for k, index := range order {
		kept[k] = i.Files[index]
	}
	i.Files = kept
}

// addTree walks a v2 file tree. The bencode decoder has already limited its
// depth.
func (i *Info) addTree(path []string, tree *metainfo.FileTree) error {
	if len(tree.Dir) == 0 {
		if len(path) == 0 {
			return nil
		}
		return i.add(path, tree.File.Length)
	}
	names := make([]string, 0, len(tree.Dir))
	for name := range tree.Dir {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		sub := tree.Dir[name]
		if err := i.addTree(append(slices.Clip(path), name), &sub); err != nil {
			return err
		}
	}
	return nil
}

func joinPath(parts []string) string {
	parts = parts[:min(len(parts), maxPathDepth)]
	cleaned := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.ReplaceAll(clean(p, maxPathLen), "/", "_"); p != "" {
			cleaned = append(cleaned, p)
		}
	}
	return truncate(strings.Join(cleaned, "/"), maxPathLen)
}

// clean makes a hostile string safe to log and show: valid UTF-8, no control
// characters, no text-direction tricks, and at most limit bytes.
func clean(s string, limit int) string {
	s = strings.ToValidUTF8(truncate(s, 4*limit), "\uFFFD")
	s = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || unicode.Is(unicode.Bidi_Control, r) ||
			r == '\u2028' || r == '\u2029' {
			return -1
		}
		return r
	}, s)
	return strings.TrimSpace(truncate(s, limit))
}

// truncate cuts s to at most limit bytes without splitting a character.
func truncate(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	for i := limit; i > limit-utf8.UTFMax; i-- {
		if utf8.RuneStart(s[i]) {
			return s[:i]
		}
	}
	return s[:limit]
}
