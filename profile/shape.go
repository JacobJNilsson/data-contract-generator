package profile

import (
	"math"
	"slices"
	"strings"
	"unicode"

	"github.com/JacobJNilsson/data-contract-generator/contract"
)

// maxTrackedMasks bounds the per-column mask map so adversarial data
// cannot bloat it; once exceeded, further unseen masks land in the
// overflowMask bucket.
const maxTrackedMasks = 32

// overflowMask is the bucket that absorbs mask classes beyond the
// tracked bound. It never participates in dominance decisions: an
// overflowing column has no clear dominant by definition.
const overflowMask = "..."

// dominantShareFloor is the share a mask class needs before the
// comparator treats it as the column's clear dominant. Below it the
// column is too mixed for a swap verdict, and DriftsFrom stays quiet.
const dominantShareFloor = 0.6

// MaskCount is one coarse format mask and how many values matched it.
type MaskCount struct {
	Mask  string `json:"mask"`
	Count int    `json:"count"`
}

// ShapeSignature is a column's value-shape evidence: the distribution
// of coarse format masks over its non-null values, the share of the
// most common mask, and the observed length range. It serves two
// consumers at once: an authoring agent reading the contract gets
// explicit shape evidence beside the samples, and the ingestion
// platform compares a landed file's signatures against the ones
// recorded when the pipeline was authored, to catch files whose
// columns swapped meaning under an unchanged schema.
type ShapeSignature struct {
	// Masks holds the mask classes seen, sorted by count descending
	// then mask ascending, so identical input always serializes
	// identically.
	Masks []MaskCount `json:"masks"`

	// DominantShare is the fraction of non-null values matching the
	// most common mask, rounded to two decimals for JSON stability.
	// Zero when the column had no non-null values.
	DominantShare float64 `json:"dominant_share"`

	// LengthMin and LengthMax bound the rune lengths of non-null
	// values. Both zero when the column had no non-null values.
	LengthMin int `json:"length_min"`
	LengthMax int `json:"length_max"`
}

// FormatMask compresses a value into its coarse shape: runs of letters
// become "A", runs of digits become "9", runs of whitespace become
// "_", and any other rune is kept verbatim with identical neighbours
// collapsed. "P-600" masks to "A-9", "Kedjespannare K2" to "A_A9",
// "75.50" to "9.9", "2026-06-07" to "9-9-9".
func FormatMask(value string) string {
	var b strings.Builder
	var last rune
	hasLast := false
	for _, r := range value {
		var class rune
		switch {
		case unicode.IsLetter(r):
			class = 'A'
		case unicode.IsDigit(r):
			class = '9'
		case unicode.IsSpace(r):
			class = '_'
		default:
			class = r
		}
		if hasLast && class == last {
			continue
		}
		b.WriteRune(class)
		last = class
		hasLast = true
	}
	return b.String()
}

// ShapeTracker accumulates the mask statistics of one column, one value
// at a time. Its zero value is ready to use.
type ShapeTracker struct {
	masks    map[string]int
	total    int
	lenMin   int
	lenMax   int
	seenAny  bool
	overflow int
}

// Observe records one non-null value's mask and rune length.
func (t *ShapeTracker) Observe(value string) {
	t.ObserveMask(FormatMask(value), len([]rune(value)))
}

// ObserveMask records one non-null value whose mask the caller computed,
// such as the typed token of an Excel cell. Length is the value's rune
// length.
func (t *ShapeTracker) ObserveMask(mask string, length int) {
	if t.masks == nil {
		t.masks = make(map[string]int)
	}
	t.total++
	if !t.seenAny || length < t.lenMin {
		t.lenMin = length
	}
	if !t.seenAny || length > t.lenMax {
		t.lenMax = length
	}
	t.seenAny = true

	if _, exists := t.masks[mask]; exists {
		t.masks[mask]++
		return
	}
	if len(t.masks) < maxTrackedMasks {
		t.masks[mask] = 1
		return
	}
	t.overflow++
}

// Signature renders the accumulated state, with the masks sorted by
// count descending and then by mask, so equal input gives equal output.
func (t *ShapeTracker) Signature() ShapeSignature {
	masks := make([]MaskCount, 0, len(t.masks)+1)
	for m, c := range t.masks {
		masks = append(masks, MaskCount{Mask: m, Count: c})
	}
	if t.overflow > 0 {
		masks = append(masks, MaskCount{Mask: overflowMask, Count: t.overflow})
	}
	sortMasks(masks)
	return ShapeSignature{
		Masks:         masks,
		DominantShare: dominantShare(masks, t.total),
		LengthMin:     t.lenMin,
		LengthMax:     t.lenMax,
	}
}

// sortMasks sorts masks by count descending and then by mask, so equal
// input gives equal output.
func sortMasks(masks []MaskCount) {
	slices.SortFunc(masks, func(a, b MaskCount) int {
		if a.Count != b.Count {
			return b.Count - a.Count
		}
		return strings.Compare(a.Mask, b.Mask)
	})
}

// dominantShare returns the share of total that the first of the sorted
// masks holds, rounded to two decimals. It returns zero when total is
// zero or the overflow bucket is on top.
func dominantShare(masks []MaskCount, total int) float64 {
	if total == 0 || masks[0].Mask == overflowMask {
		return 0
	}
	return math.Round(float64(masks[0].Count)/float64(total)*100) / 100
}

// Contract copies the signature into the data-only contract type, so a
// contract.FieldProfile can carry it.
func (s ShapeSignature) Contract() contract.ShapeSignature {
	masks := make([]contract.MaskCount, len(s.Masks))
	for i, m := range s.Masks {
		masks[i] = contract.MaskCount{Mask: m.Mask, Count: m.Count}
	}
	return contract.ShapeSignature{
		Masks:         masks,
		DominantShare: s.DominantShare,
		LengthMin:     s.LengthMin,
		LengthMax:     s.LengthMax,
	}
}

// ShapeFromContract copies a signature read from a contract back into
// the profile type, so a caller can compare it with DriftsFrom.
func ShapeFromContract(s contract.ShapeSignature) ShapeSignature {
	masks := make([]MaskCount, len(s.Masks))
	for i, m := range s.Masks {
		masks[i] = MaskCount{Mask: m.Mask, Count: m.Count}
	}
	return ShapeSignature{
		Masks:         masks,
		DominantShare: s.DominantShare,
		LengthMin:     s.LengthMin,
		LengthMax:     s.LengthMax,
	}
}

// signless returns the mask without a "-" or "+" that starts the value
// and that a digit follows. So "-9,9" reads as "9,9" and "+9" reads as
// "9". The value starts at index 0, or after the first space of a typed token
// such as "number -9.9". FormatMask turns every space of a value into
// "_", so only a typed token holds a space.
func signless(mask string) string {
	start := strings.IndexByte(mask, ' ') + 1
	value := mask[start:]
	if len(value) >= 2 && (value[0] == '-' || value[0] == '+') && value[1] == '9' {
		return mask[:start] + value[1:]
	}
	return mask
}

// folded returns the signature with the masks that differ only by a
// leading sign merged into their signless mask. The masks sort as
// Signature sorts them, and folded recomputes the dominant share from
// the counts. The overflow bucket keeps its name and count. An empty
// signature stays as it is.
func (s ShapeSignature) folded() ShapeSignature {
	if len(s.Masks) == 0 {
		return s
	}
	counts := make(map[string]int, len(s.Masks))
	total := 0
	for _, m := range s.Masks {
		counts[signless(m.Mask)] += m.Count
		total += m.Count
	}
	masks := make([]MaskCount, 0, len(counts))
	for m, c := range counts {
		masks = append(masks, MaskCount{Mask: m, Count: c})
	}
	sortMasks(masks)
	s.Masks = masks
	s.DominantShare = dominantShare(masks, total)
	return s
}

// dominant returns the signature's clear dominant mask, or false when
// the column has none: no values, an overflow bucket on top, or a
// share below the floor.
func (s ShapeSignature) dominant() (string, bool) {
	if len(s.Masks) == 0 || s.Masks[0].Mask == overflowMask || s.DominantShare < dominantShareFloor {
		return "", false
	}
	return s.Masks[0].Mask, true
}

// DriftsFrom reports whether the observed signature s has drifted from
// a baseline recorded earlier for the same column. It is a TRIPWIRE
// for wholesale semantic swaps (a column of "A-9" identifiers turning
// into free text), not a statistical drift detector: it fires only
// when both signatures have a clear dominant mask and the dominants
// differ, or when the observed dominant never appeared in the baseline
// at all. Rare new masks, length shifts, and share wobble stay quiet
// on purpose; a false positive parks a run and erodes trust in the
// signal. A leading sign is no change of shape, so "-9,9" and "9,9"
// count as one mask.
func (s ShapeSignature) DriftsFrom(baseline ShapeSignature) bool {
	baseline = baseline.folded()
	observed, ok := s.folded().dominant()
	if !ok {
		return false
	}
	baselineDominant, baseOK := baseline.dominant()
	if baseOK && observed != baselineDominant {
		return true
	}
	if baseOK {
		return false
	}
	// The baseline has no clear dominant: only an observed dominant the
	// baseline NEVER saw counts as drift.
	for _, m := range baseline.Masks {
		if m.Mask == observed {
			return false
		}
	}
	return len(baseline.Masks) > 0
}
