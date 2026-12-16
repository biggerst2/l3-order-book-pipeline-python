"""Unit tests for v5.sequencer.intra_seq — deterministic intra-group seq."""
import pytest

from v5.sequencer.intra_seq import intra_seq, INTRA_SEQ_STRIDE


class TestBasics:
    def test_first_element_first_group(self):
        assert intra_seq(0, 0) == 0

    def test_stride_size(self):
        """The k-th group's element 0 sits exactly k*1024."""
        assert intra_seq(1, 0) == INTRA_SEQ_STRIDE
        assert intra_seq(5, 0) == 5 * INTRA_SEQ_STRIDE

    def test_element_offset(self):
        assert intra_seq(3, 7) == 3 * INTRA_SEQ_STRIDE + 7


class TestRejection:
    def test_negative_index(self):
        with pytest.raises(ValueError):
            intra_seq(0, -1)

    def test_negative_parent(self):
        with pytest.raises(ValueError):
            intra_seq(-1, 0)

    def test_overflow_index(self):
        """element_index >= STRIDE would alias into next group → fatal."""
        with pytest.raises(ValueError):
            intra_seq(0, INTRA_SEQ_STRIDE)

    def test_boundary_index_ok(self):
        """STRIDE-1 is the largest legal element index."""
        out = intra_seq(0, INTRA_SEQ_STRIDE - 1)
        assert out == INTRA_SEQ_STRIDE - 1


class TestProperties:
    def test_sequences_dense_within_group(self):
        """Within a single group, seqs are consecutive integers."""
        seqs = [intra_seq(42, i) for i in range(10)]
        # Dense:
        assert seqs == list(range(seqs[0], seqs[0] + 10))

    def test_sequences_monotonic_across_groups(self):
        """Group N's elements always > Group N-1's elements (for any indices)."""
        prev_max = intra_seq(7, INTRA_SEQ_STRIDE - 1)
        next_min = intra_seq(8, 0)
        assert next_min == prev_max + 1

    def test_sequences_unique(self):
        """No two (parent, idx) pairs in 0..N produce the same seq."""
        seen: set[int] = set()
        for p in range(20):
            for i in range(50):
                s = intra_seq(p, i)
                assert s not in seen
                seen.add(s)
        assert len(seen) == 20 * 50
