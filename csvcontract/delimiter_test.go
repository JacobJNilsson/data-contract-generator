package csvcontract

import (
	"strings"
	"testing"
)

const decimalRow = "1,5;2,5;3,5;4,5;5,5;6,5\n"

// tieNineToNine ties the comma and the semicolon at nine lines each, so the
// old order rule picked the comma.
var tieNineToNine = strings.Repeat(decimalRow, 9) + strings.Repeat("1,5;2,5;3,5;4,5;5,5;6,5;7,5\n", 2)

func TestDetectDelimiterDecimalCommas(t *testing.T) {
	tests := []struct {
		name    string
		content string
		want    rune
	}{
		{"nine to nine tie", tieNineToNine, ';'},
		{
			"eleven to eleven tie with three title lines",
			strings.Repeat("Report, Nordics, 2024\n", 3) + strings.Repeat("a;b;1,5;2,5\n", 11),
			';',
		},
		{
			"comma wins ten to nine without a tie",
			"Report, 2024\n" + strings.Repeat("a;b;1,5;c\n", 9),
			';',
		},
		{"semicolon numeric columns without header", "1,5;2,5\n3,5;4,5\n", ';'},
		{"semicolon numeric columns with header", "a;b\n1,5;2,5\n3,5;4,5\n", ';'},
		{"tab with decimal commas", "1,5\t2,5\n3,5\t4,5\n", '\t'},
		{"pipe with decimal commas", "1,5|2,5\n3,5|4,5\n", '|'},
		{"plain numeric comma file", "1,2,3\n4,5,6\n", ','},
		{"comma inside quotes", "\"a,b\";c\n\"d,e\";f\n", ';'},
		{"larger field count wins a tie", "a,b;c;d\ne,f;g;h\n", ';'},
		{"candidate order wins a tie", "a;b|c\nd;e|f\n", ';'},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := detectDelimiterFromBytes([]byte(tt.content))
			if got != tt.want {
				t.Errorf("delimiter = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestDetectDelimiterKnownLimitCommaFileWithSemicolonList(t *testing.T) {
	// The bad row leaves four comma lines against five semicolon lines.
	content := "1,a,x;y\n2,b,x;y\n3,c,x;y\n4,d,x;y\n5 e,x;y\n"
	got := detectDelimiterFromBytes([]byte(content))
	if got != ';' {
		t.Errorf("delimiter = %q, want ';' (the known wrong pick)", got)
	}
}

func TestScoreDelimiterEqualCountsPickLargerFieldCount(t *testing.T) {
	lines := splitLines([]byte("a,b\nc,d\ne,f,g\nh,i,j\n"))
	for range 200 {
		score, fields := scoreDelimiter(lines, ',')
		if score != 2 || fields != 3 {
			t.Fatalf("scoreDelimiter = (%d, %d), want (2, 3)", score, fields)
		}
	}
}

func TestAnalyzeReaderSemicolonTieNineToNine(t *testing.T) {
	contract, err := AnalyzeReader(ctx, strings.NewReader(tieNineToNine), nil)
	if err != nil {
		t.Fatalf("AnalyzeReader: %v", err)
	}
	if contract.Delimiter != ";" || len(contract.Fields) != 6 {
		t.Errorf("delimiter = %q with %d columns, want \";\" with 6", contract.Delimiter, len(contract.Fields))
	}
}

func TestDetectDelimiterComma(t *testing.T) {
	d := detectDelimiterFromBytes([]byte("a,b,c\n1,2,3\n"))
	if d != ',' {
		t.Errorf("delimiter = %c, want ,", d)
	}
}

func TestDetectDelimiterSemicolon(t *testing.T) {
	d := detectDelimiterFromBytes([]byte("a;b;c\n1;2;3\n"))
	if d != ';' {
		t.Errorf("delimiter = %c, want ;", d)
	}
}

func TestDetectDelimiterTab(t *testing.T) {
	d := detectDelimiterFromBytes([]byte("a\tb\tc\n1\t2\t3\n"))
	if d != '\t' {
		t.Errorf("delimiter = %c, want tab", d)
	}
}

func TestDetectDelimiterPipe(t *testing.T) {
	d := detectDelimiterFromBytes([]byte("a|b|c\n1|2|3\n"))
	if d != '|' {
		t.Errorf("delimiter = %c, want |", d)
	}
}

func TestDetectDelimiterEmptyContent(t *testing.T) {
	d := detectDelimiterFromBytes([]byte(""))
	if d != ',' {
		t.Errorf("delimiter = %c, want , (default)", d)
	}
}

func TestDetectDelimiterNoDelimiter(t *testing.T) {
	d := detectDelimiterFromBytes([]byte("hello\nworld\n"))
	if d != ',' {
		t.Errorf("delimiter = %c, want , (default)", d)
	}
}

func TestCountFieldsEmpty(t *testing.T) {
	n := countFields(nil, ',')
	if n != 0 {
		t.Errorf("countFields(nil) = %d, want 0", n)
	}
}

func TestSplitLinesQuoted(t *testing.T) {
	// Newline inside quotes should not split.
	data := []byte("a,\"b\nc\",d\ne,f,g\n")
	lines := splitLines(data)
	if len(lines) != 2 {
		t.Errorf("splitLines count = %d, want 2", len(lines))
	}
}

func TestSplitLinesNoTrailingNewline(t *testing.T) {
	data := []byte("a,b\nc,d")
	lines := splitLines(data)
	if len(lines) != 2 {
		t.Errorf("splitLines count = %d, want 2", len(lines))
	}
}

func TestScoreDelimiterSingleFieldAllLines(t *testing.T) {
	// If every line has 1 field, the delimiter doesn't split anything -> score 0.
	lines := [][]byte{[]byte("hello"), []byte("world")}
	score, fields := scoreDelimiter(lines, ',')
	if score != 0 || fields != 0 {
		t.Errorf("scoreDelimiter = (%d, %d), want (0, 0)", score, fields)
	}
}
