// Modified by the retnd project in December 2026: tests that walked directories are closed.

package snapshotfs_test

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"weak"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/fs"
	"github.com/kopia/kopia/internal/mockfs"
	"github.com/kopia/kopia/internal/repotesting"
	"github.com/kopia/kopia/repo/object"
	"github.com/kopia/kopia/snapshot"
	"github.com/kopia/kopia/snapshot/snapshotfs"
	"github.com/kopia/kopia/snapshot/upload"
)

func TestSnapshotTreeWalker(t *testing.T) {
	var callbackCounter atomic.Int32

	ctx, env := repotesting.NewEnvironment(t, repotesting.FormatNotImportant)

	w, err := snapshotfs.NewTreeWalker(
		ctx,
		snapshotfs.TreeWalkerOptions{
			EntryCallback: func(ctx context.Context, entry fs.Entry, oid object.ID, entryPath string) error {
				callbackCounter.Add(1)
				return nil
			},
		})
	require.NoError(t, err)

	defer w.Close(ctx)

	sourceRoot := mockfs.NewDirectory()
	require.Error(t, w.Process(ctx, sourceRoot, "."))

	dir1 := sourceRoot.AddDir("dir1", 0o755)
	dir2 := sourceRoot.AddDir("dir2", 0o755)

	dir1.AddFile("file11", []byte{1, 2, 3}, 0o644)
	dir2.AddFile("file21", []byte{1, 2, 3, 4}, 0o644)
	dir2.AddFile("file22", []byte{1, 2, 3}, 0o644) // same content as dir11/file11

	// root directory, 2 subdirectories + 2 unique files (dir1/file11 === dir2/file22)
	const numUniqueObjects = 5

	u := upload.NewUploader(env.RepositoryWriter)
	man, err := u.Upload(ctx, sourceRoot, nil, snapshot.SourceInfo{})
	require.NoError(t, err)

	uploadedRoot, err := snapshotfs.SnapshotRoot(env.Repository, man)
	require.NoError(t, err)

	require.NoError(t, env.RepositoryWriter.Flush(ctx))
	require.NoError(t, w.Process(ctx, uploadedRoot, "."))

	require.EqualValues(t, numUniqueObjects, callbackCounter.Load())

	require.NoError(t, w.Process(ctx, uploadedRoot, "."))

	// callback not invoked again
	require.EqualValues(t, numUniqueObjects, callbackCounter.Load())

	// add one more file, upload again
	dir2.AddFile("file23", []byte{1, 2, 3, 4, 5}, 0o644)

	man, err = u.Upload(ctx, sourceRoot, nil, snapshot.SourceInfo{})
	require.NoError(t, err)

	uploadedRoot, err = snapshotfs.SnapshotRoot(env.Repository, man)
	require.NoError(t, err)

	require.NoError(t, env.RepositoryWriter.Flush(ctx))
	require.NoError(t, w.Process(ctx, uploadedRoot, "."))

	// uploading new object causes 3 new objects: 1 object, 1 update dir2, 1 updated root
	require.EqualValues(t, numUniqueObjects+3, callbackCounter.Load())
}

func TestSnapshotTreeWalker_Errors(t *testing.T) {
	someErr1 := errors.New("some error")

	ctx, env := repotesting.NewEnvironment(t, repotesting.FormatNotImportant)

	w, err := snapshotfs.NewTreeWalker(
		ctx,
		snapshotfs.TreeWalkerOptions{
			Parallelism: 1,
			EntryCallback: func(ctx context.Context, entry fs.Entry, oid object.ID, entryPath string) error {
				if entryPath == "root-dir/dir2/file21" {
					return someErr1
				}

				return nil
			},
		})
	require.NoError(t, err)

	defer w.Close(ctx)

	sourceRoot := mockfs.NewDirectory()
	require.Error(t, w.Process(ctx, sourceRoot, "root-dir"))

	dir1 := sourceRoot.AddDir("dir1", 0o755)
	dir2 := sourceRoot.AddDir("dir2", 0o755)

	dir1.AddFile("file11", []byte{1, 2, 3}, 0o644)
	dir2.AddFile("file21", []byte{1, 2, 3, 4}, 0o644)
	dir2.AddFile("file22", []byte{1, 2, 3}, 0o644) // same content as dir11/file11

	u := upload.NewUploader(env.RepositoryWriter)
	man, err := u.Upload(ctx, sourceRoot, nil, snapshot.SourceInfo{})
	require.NoError(t, err)

	uploadedRoot, err := snapshotfs.SnapshotRoot(env.Repository, man)
	require.NoError(t, err)

	require.NoError(t, env.RepositoryWriter.Flush(ctx))
	require.ErrorIs(t, w.Process(ctx, uploadedRoot, "root-dir"), someErr1)
}

func TestSnapshotTreeWalker_MultipleErrors(t *testing.T) {
	someErr1 := errors.New("some error")

	ctx, env := repotesting.NewEnvironment(t, repotesting.FormatNotImportant)

	w, err := snapshotfs.NewTreeWalker(
		ctx,
		snapshotfs.TreeWalkerOptions{
			Parallelism: 1,
			MaxErrors:   -1,
			EntryCallback: func(ctx context.Context, entry fs.Entry, oid object.ID, entryPath string) error {
				if entryPath == "root-dir/dir1/file11" {
					return someErr1
				}

				if entryPath == "root-dir/dir2/file21" {
					return someErr1
				}

				return nil
			},
		})
	require.NoError(t, err)

	defer w.Close(ctx)

	sourceRoot := mockfs.NewDirectory()
	require.Error(t, w.Process(ctx, sourceRoot, "root-dir"))

	dir1 := sourceRoot.AddDir("dir1", 0o755)
	dir2 := sourceRoot.AddDir("dir2", 0o755)

	dir1.AddFile("file11", []byte{1, 2, 3}, 0o644)
	dir2.AddFile("file21", []byte{1, 2, 3, 4}, 0o644)
	dir2.AddFile("file22", []byte{1, 2, 3, 4, 5}, 0o644)

	u := upload.NewUploader(env.RepositoryWriter)
	man, err := u.Upload(ctx, sourceRoot, nil, snapshot.SourceInfo{})
	require.NoError(t, err)

	uploadedRoot, err := snapshotfs.SnapshotRoot(env.Repository, man)
	require.NoError(t, err)

	require.NoError(t, env.RepositoryWriter.Flush(ctx))

	err = w.Process(ctx, uploadedRoot, "root-dir")
	require.Error(t, err)
	require.Equal(t, "encountered 2 errors", err.Error())
}

func TestSnapshotTreeWalker_MultipleErrorsSameOID(t *testing.T) {
	someErr1 := errors.New("some error")

	ctx, env := repotesting.NewEnvironment(t, repotesting.FormatNotImportant)

	w, err := snapshotfs.NewTreeWalker(
		ctx,
		snapshotfs.TreeWalkerOptions{
			Parallelism: 1,
			MaxErrors:   -1,
			EntryCallback: func(ctx context.Context, entry fs.Entry, oid object.ID, entryPath string) error {
				if entryPath == "root-dir/dir1/file11" {
					return someErr1
				}

				if entryPath == "root-dir/dir2/file22" {
					return someErr1
				}

				return nil
			},
		})
	require.NoError(t, err)

	defer w.Close(ctx)

	sourceRoot := mockfs.NewDirectory()
	require.Error(t, w.Process(ctx, sourceRoot, "root-dir"))

	dir1 := sourceRoot.AddDir("dir1", 0o755)
	dir2 := sourceRoot.AddDir("dir2", 0o755)

	dir1.AddFile("file11", []byte{1, 2, 3}, 0o644)
	dir2.AddFile("file21", []byte{1, 2, 3, 4}, 0o644)
	dir2.AddFile("file22", []byte{1, 2, 3}, 0o644) // same content as dir11/file11

	u := upload.NewUploader(env.RepositoryWriter)
	man, err := u.Upload(ctx, sourceRoot, nil, snapshot.SourceInfo{})
	require.NoError(t, err)

	uploadedRoot, err := snapshotfs.SnapshotRoot(env.Repository, man)
	require.NoError(t, err)

	require.NoError(t, env.RepositoryWriter.Flush(ctx))

	err = w.Process(ctx, uploadedRoot, "root-dir")
	require.Error(t, err)
	require.True(t, errors.Is(err, someErr1))
}

type closeTracker struct {
	mu sync.Mutex
	// +checklocks:mu
	closed map[string]int
	// +checklocks:mu
	iterated int
	// +checklocks:mu
	maxOpen int
}

type directoryWithObjectID interface {
	fs.Directory
	object.HasObjectID
}

type closeTrackingDirectory struct {
	directoryWithObjectID

	path    string
	tracker *closeTracker
}

func (d *closeTrackingDirectory) Iterate(ctx context.Context) (fs.DirectoryIterator, error) {
	entries, err := fs.GetAllEntries(ctx, d.directoryWithObjectID)
	if err != nil {
		return nil, err
	}

	for i, e := range entries {
		if dir, ok := e.(directoryWithObjectID); ok {
			entries[i] = &closeTrackingDirectory{dir, d.path + "/" + dir.Name(), d.tracker}
		}
	}

	d.tracker.mu.Lock()
	defer d.tracker.mu.Unlock()

	d.tracker.iterated++
	d.tracker.maxOpen = max(d.tracker.maxOpen, d.tracker.iterated-len(d.tracker.closed))

	return fs.StaticIterator(entries, nil), nil
}

func (d *closeTrackingDirectory) Close() {
	d.directoryWithObjectID.Close()

	d.tracker.mu.Lock()
	defer d.tracker.mu.Unlock()

	d.tracker.closed[d.path]++
}

func TestSnapshotTreeWalker_ClosesDirectories(t *testing.T) {
	const (
		numParents  = 20
		numChildren = 5
		treeDepth   = 3
	)

	ctx, env := repotesting.NewEnvironment(t, repotesting.FormatNotImportant)

	sourceRoot := mockfs.NewDirectory()
	wantClosed := map[string]int{}

	for i := range numParents {
		parent := sourceRoot.AddDir(fmt.Sprintf("parent%v", i), 0o755)
		wantClosed["root/"+parent.Name()] = 1

		for j := range numChildren {
			child := parent.AddDir(fmt.Sprintf("child%v", j), 0o755)
			child.AddFile("file", fmt.Appendf(nil, "%v-%v", i, j), 0o644)

			wantClosed["root/"+parent.Name()+"/"+child.Name()] = 1
		}
	}

	man, err := upload.NewUploader(env.RepositoryWriter).Upload(ctx, sourceRoot, nil, snapshot.SourceInfo{})
	require.NoError(t, err)
	require.NoError(t, env.RepositoryWriter.Flush(ctx))

	for _, parallelism := range []int{1, 8} {
		t.Run(fmt.Sprintf("parallelism-%v", parallelism), func(t *testing.T) {
			w, err := snapshotfs.NewTreeWalker(ctx, snapshotfs.TreeWalkerOptions{Parallelism: parallelism})
			require.NoError(t, err)

			defer w.Close(ctx)

			uploadedRoot, err := snapshotfs.SnapshotRoot(env.Repository, man)
			require.NoError(t, err)

			rootDir, ok := uploadedRoot.(directoryWithObjectID)
			require.True(t, ok)

			tracker := &closeTracker{closed: map[string]int{}}
			root := &closeTrackingDirectory{rootDir, "root", tracker}

			require.NoError(t, w.Process(ctx, root, "root"))
			require.Equal(t, wantClosed, tracker.closed)
			require.LessOrEqual(t, tracker.maxOpen, parallelism*treeDepth)
		})
	}
}

func TestSnapshotTreeWalker_ReleasesDirectoryEntriesDuringWalk(t *testing.T) {
	const numDirs = 20

	ctx, env := repotesting.NewEnvironment(t, repotesting.FormatNotImportant)

	sourceRoot := mockfs.NewDirectory()
	for i := range numDirs {
		sourceRoot.AddDir(fmt.Sprintf("dir%v", i), 0o755).AddFile("file", fmt.Appendf(nil, "%v", i), 0o644)
	}

	man, err := upload.NewUploader(env.RepositoryWriter).Upload(ctx, sourceRoot, nil, snapshot.SourceInfo{})
	require.NoError(t, err)
	require.NoError(t, env.RepositoryWriter.Flush(ctx))

	var (
		visitedFiles []weak.Pointer[snapshot.DirEntry]
		stillHeld    int
	)

	w, err := snapshotfs.NewTreeWalker(ctx, snapshotfs.TreeWalkerOptions{
		Parallelism: 1,
		EntryCallback: func(ctx context.Context, entry fs.Entry, oid object.ID, entryPath string) error {
			if !entry.IsDir() {
				file, ok := entry.(snapshot.HasDirEntry)
				require.True(t, ok)

				visitedFiles = append(visitedFiles, weak.Make(file.DirEntry()))

				return nil
			}

			if len(visitedFiles) == numDirs-1 {
				runtime.GC()

				for _, p := range visitedFiles {
					if p.Value() != nil {
						stillHeld++
					}
				}
			}

			return nil
		},
	})
	require.NoError(t, err)

	defer w.Close(ctx)

	uploadedRoot, err := snapshotfs.SnapshotRoot(env.Repository, man)
	require.NoError(t, err)
	require.NoError(t, w.Process(ctx, uploadedRoot, "root"))

	require.Len(t, visitedFiles, numDirs)
	require.Zero(t, stillHeld, "file entries of finished directories are still reachable while the walk is running")
}
