package content

import (
	"context"
	"maps"
	"testing"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/kopia/kopia/internal/blobtesting"
	"github.com/kopia/kopia/internal/faketime"
	"github.com/kopia/kopia/internal/gather"
	"github.com/kopia/kopia/internal/testlogging"
	"github.com/kopia/kopia/repo/blob"
)

const (
	testFlushPackIndexEntries = 100
	testFlushContentLength    = 25
	testFlushContentsPerPack  = maxPackSize/(testFlushContentLength+encryptionOverhead) + 1
)

type storageState struct {
	data              blobtesting.DataMap
	completedWrites   int
	lastWriteWasIndex bool
}

type stateRecordingStorage struct {
	blob.Storage

	data            blobtesting.DataMap
	completedWrites int
	states          []storageState
	packWriteError  error
}

func (s *stateRecordingStorage) PutBlob(ctx context.Context, id blob.ID, data blob.Bytes, opts blob.PutOptions) error {
	isPack := id[0] == PackBlobIDPrefixRegular[0] || id[0] == PackBlobIDPrefixSpecial[0]
	if isPack && s.packWriteError != nil {
		return s.packWriteError
	}

	if err := s.Storage.PutBlob(ctx, id, data, opts); err != nil {
		return err
	}

	s.states = append(s.states, storageState{maps.Clone(s.data), s.completedWrites, id[0] == 'n' || id[0] == 'x'})

	return nil
}

func (s *stateRecordingStorage) DeleteBlob(ctx context.Context, id blob.ID) error {
	if err := s.Storage.DeleteBlob(ctx, id); err != nil {
		return err
	}

	s.states = append(s.states, storageState{maps.Clone(s.data), s.completedWrites, false})

	return nil
}

func countIndexBlobs(ctx context.Context, t *testing.T, bm *WriteManager) int {
	t.Helper()

	blobs, err := bm.IndexBlobs(ctx, false)
	require.NoError(t, err)

	return len(blobs)
}

func countPendingIndexEntries(bm *WriteManager) int {
	bm.mu.RLock()
	defer bm.mu.RUnlock()

	return len(bm.packIndexBuilder)
}

func (s *contentManagerSuite) newManagerWithSmallPendingIndex(t *testing.T, st blob.Storage) *WriteManager {
	t.Helper()

	bm := s.newTestContentManagerWithCustomTime(t, st, faketime.Frozen(fakeTime))
	bm.flushPackIndexEntries = testFlushPackIndexEntries

	return bm
}

func (s *contentManagerSuite) TestFlushPendingIndexBySize(t *testing.T) {
	const numContents = 1000

	ctx := testlogging.Context(t)
	data := blobtesting.DataMap{}
	st := blobtesting.NewMapStorage(data, nil, nil)
	bm := s.newManagerWithSmallPendingIndex(t, st)

	var (
		ids        []ID
		maxPending int
	)

	for i := range numContents {
		ids = append(ids, writeContentAndVerify(ctx, t, bm, seededRandomData(i, testFlushContentLength)))
		maxPending = max(maxPending, countPendingIndexEntries(bm))
	}

	require.Less(t, maxPending, testFlushPackIndexEntries+testFlushContentsPerPack)

	require.NoError(t, bm.Flush(ctx))
	require.LessOrEqual(t, countIndexBlobs(ctx, t, bm), numContents/testFlushPackIndexEntries+1)

	reopened := s.newTestContentManager(t, st)

	for i, id := range ids {
		verifyContent(ctx, t, bm, id, seededRandomData(i, testFlushContentLength))
		verifyContent(ctx, t, reopened, id, seededRandomData(i, testFlushContentLength))
	}
}

func (s *contentManagerSuite) TestFlushPendingIndexBySize_CrashAfterEveryStorageWrite(t *testing.T) {
	const numContents = 350

	ctx := testlogging.Context(t)
	data := blobtesting.DataMap{}
	st := &stateRecordingStorage{Storage: blobtesting.NewMapStorage(data, nil, nil), data: data}
	bm := s.newManagerWithSmallPendingIndex(t, st)

	contents := map[ID][]byte{}

	for i := range numContents {
		b := seededRandomData(i, testFlushContentLength)
		contents[writeContentAndVerify(ctx, t, bm, b)] = b
		st.completedWrites++
	}

	wantPublished := 0

	for _, state := range st.states {
		if state.lastWriteWasIndex {
			wantPublished = state.completedWrites
		}

		reopenedStorage := blobtesting.NewMapStorage(state.data, nil, nil)
		reopened := s.newTestContentManager(t, reopenedStorage)
		published := 0

		require.NoError(t, reopened.IterateContents(ctx, IterateOptions{IncludeDeleted: true}, func(ci Info) error {
			published++

			require.Contains(t, state.data, ci.PackBlobID)
			verifyContent(ctx, t, reopened, ci.ContentID, contents[ci.ContentID])

			return nil
		}))
		require.Equal(t, wantPublished, published)

		for id, b := range contents {
			require.Equal(t, id, writeContentAndVerify(ctx, t, reopened, b))
		}

		require.NoError(t, reopened.Flush(ctx))

		afterRetry := s.newTestContentManager(t, reopenedStorage)
		for id, b := range contents {
			verifyContent(ctx, t, afterRetry, id, b)
		}
	}

	require.Greater(t, wantPublished, 2*testFlushPackIndexEntries)
}

func (s *contentManagerSuite) TestFlushPendingIndexBySize_FailedPackWrite(t *testing.T) {
	ctx := testlogging.Context(t)
	data := blobtesting.DataMap{}
	st := &stateRecordingStorage{Storage: blobtesting.NewMapStorage(data, nil, nil), data: data}
	bm := s.newManagerWithSmallPendingIndex(t, st)

	metadataID, err := bm.WriteContent(ctx, gather.FromSlice([]byte("metadata")), "k", NoCompression)
	require.NoError(t, err)

	var ids []ID

	for countPendingIndexEntries(bm) < testFlushPackIndexEntries && len(ids) < 2*testFlushPackIndexEntries {
		ids = append(ids, writeContentAndVerify(ctx, t, bm, seededRandomData(len(ids), testFlushContentLength)))
	}

	st.packWriteError = errors.New("pack write failed")
	nextContent := gather.FromSlice(seededRandomData(len(ids), testFlushContentLength))

	for range 3 {
		_, err = bm.WriteContent(ctx, nextContent, "", NoCompression)
		require.ErrorIs(t, err, st.packWriteError)
		require.Zero(t, countIndexBlobs(ctx, t, bm))
	}

	st.packWriteError = nil

	_, err = bm.WriteContent(ctx, nextContent, "", NoCompression)
	require.NoError(t, err)
	require.Equal(t, 1, countIndexBlobs(ctx, t, bm))

	reopened := s.newTestContentManager(t, st)

	_, err = reopened.GetContent(ctx, metadataID)
	require.NoError(t, err)

	for i, id := range ids {
		verifyContent(ctx, t, reopened, id, seededRandomData(i, testFlushContentLength))
	}
}

func (s *contentManagerSuite) TestFlushPendingIndexBySize_IndexFlushDisabled(t *testing.T) {
	const numContents = 3 * testFlushPackIndexEntries

	ctx := testlogging.Context(t)
	data := blobtesting.DataMap{}
	st := blobtesting.NewMapStorage(data, nil, nil)
	bm := s.newManagerWithSmallPendingIndex(t, st)

	bm.DisableIndexFlush(ctx)

	for i := range numContents {
		writeContentAndVerify(ctx, t, bm, seededRandomData(i, testFlushContentLength))
	}

	verifyBlobCount(t, data, map[blob.ID]int{"s": 1, "p": numContents / testFlushContentsPerPack})

	bm.EnableIndexFlush(ctx)
	writeContentAndVerify(ctx, t, bm, seededRandomData(numContents, testFlushContentLength))
	require.Equal(t, 1, countIndexBlobs(ctx, t, bm))
}

func (s *contentManagerSuite) TestFlushPendingIndexBySize_ConcurrentWriters(t *testing.T) {
	const (
		numWriters        = 16
		contentsPerWriter = 250
	)

	ctx := testlogging.Context(t)
	st := blobtesting.NewMapStorage(blobtesting.DataMap{}, nil, nil)
	bm := s.newManagerWithSmallPendingIndex(t, st)

	var eg errgroup.Group

	for w := range numWriters {
		eg.Go(func() error {
			for i := range contentsPerWriter {
				b := seededRandomData(w*contentsPerWriter+i, testFlushContentLength)
				if _, err := bm.WriteContent(ctx, gather.FromSlice(b), "", NoCompression); err != nil {
					return err
				}
			}

			return nil
		})
	}

	require.NoError(t, eg.Wait())
	require.NoError(t, bm.Flush(ctx))
	require.LessOrEqual(t, countIndexBlobs(ctx, t, bm), numWriters*contentsPerWriter/testFlushPackIndexEntries+1)

	reopened := s.newTestContentManager(t, st)

	for i := range numWriters * contentsPerWriter {
		b := seededRandomData(i, testFlushContentLength)
		verifyContent(ctx, t, reopened, hashValue(t, b), b)
	}
}
