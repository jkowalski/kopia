package diff_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/fs"
	"github.com/kopia/kopia/internal/diff"
	"github.com/kopia/kopia/internal/mockfs"
)

// diffTestDir is a directory whose child names are stored verbatim, so tests
// can represent crafted snapshot entry names (e.g. "../../evil.txt") that a
// real filesystem directory could never contain.
type diffTestDir struct {
	name     string
	children []fs.Entry
}

func (d *diffTestDir) Name() string                { return d.name }
func (d *diffTestDir) IsDir() bool                 { return true }
func (d *diffTestDir) Mode() os.FileMode           { return os.ModeDir | 0o755 }
func (d *diffTestDir) ModTime() time.Time          { return time.Unix(0, 0).UTC() }
func (d *diffTestDir) Size() int64                 { return 0 }
func (d *diffTestDir) Sys() any                    { return nil }
func (d *diffTestDir) Owner() fs.OwnerInfo         { return fs.OwnerInfo{} }
func (d *diffTestDir) Device() fs.DeviceInfo       { return fs.DeviceInfo{} }
func (d *diffTestDir) LocalFilesystemPath() string { return "" }
func (d *diffTestDir) Close()                      {}
func (d *diffTestDir) Child(_ context.Context, name string) (fs.Entry, error) {
	for _, c := range d.children {
		if c.Name() == name {
			return c, nil
		}
	}

	return nil, fs.ErrEntryNotFound
}
func (d *diffTestDir) Iterate(_ context.Context) (fs.DirectoryIterator, error) {
	return fs.StaticIterator(append([]fs.Entry{}, d.children...), nil), nil
}
func (d *diffTestDir) SupportsMultipleIterations() bool { return true }

// A crafted snapshot entry name must never make compareFiles write outside
// the Comparer's temporary directory. The diff command records the relative
// path it was invoked with; a path containing ".." escapes the temp dir.
func TestCompareFiles_EntryNameCannotEscapeTempDir(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "newname.txt")

	var buf bytes.Buffer

	c, err := diff.NewComparer(&buf, false)
	require.NoError(t, err)

	t.Cleanup(func() { _ = c.Close() })

	c.DiffCommand = "sh"
	c.DiffArguments = []string{"-c", `printf '%s' "$2" > ` + marker, "sh"}

	_, err = c.Compare(context.Background(),
		&diffTestDir{name: "one"},
		&diffTestDir{name: "two", children: []fs.Entry{
			mockfs.NewFile("../../escaped.txt", []byte("pwned"), 0o644),
		}},
	)
	require.NoError(t, err)

	newName, err := os.ReadFile(marker)
	require.NoError(t, err)
	require.NotContains(t, string(newName), "..", "diff path must stay inside the temp dir")
	require.True(t, bytes.HasPrefix(newName, []byte("new/")), "unexpected diff path %q", newName)
}

// Legitimate nested entry names must keep working: the file is staged under
// old/ or new/ preserving its subdirectory structure.
func TestCompareFiles_NestedEntryNamePreserved(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "newname.txt")

	var buf bytes.Buffer

	c, err := diff.NewComparer(&buf, false)
	require.NoError(t, err)

	t.Cleanup(func() { _ = c.Close() })

	c.DiffCommand = "sh"
	c.DiffArguments = []string{"-c", `printf '%s' "$2" > ` + marker, "sh"}

	_, err = c.Compare(context.Background(),
		&diffTestDir{name: "one"},
		&diffTestDir{name: "two", children: []fs.Entry{
			&diffTestDir{name: "sub", children: []fs.Entry{
				mockfs.NewFile("file.txt", []byte("hello"), 0o644),
			}},
		}},
	)
	require.NoError(t, err)

	newName, err := os.ReadFile(marker)
	require.NoError(t, err)
	require.Equal(t, "new/sub/file.txt", string(newName))
}
