package csvcontract

import (
	"bytes"
)

// delimiterCandidates lists delimiters to try, ordered by preference.
var delimiterCandidates = []byte{',', ';', '\t', '|'}

// detectDelimiterFromBytes picks the delimiter that produces the most
// consistent column count across lines from the (already decoded) content.
//
// The heuristic: for each candidate, parse the first N lines and count
// how many fields each line produces. The candidate where the most lines
// agree on the same field count wins. Ties are broken by candidate order.
func detectDelimiterFromBytes(content []byte) rune {
	// Take at most 8KB for sniffing.
	sniffSize := 8192
	if len(content) < sniffSize {
		sniffSize = len(content)
	}
	sample := content[:sniffSize]

	lines := splitLines(sample)
	if len(lines) == 0 {
		return ','
	}

	bestDelim := rune(',')
	bestScore, bestFields := 0, 0

	for _, delim := range delimiterCandidates {
		score, fields := scoreDelimiter(lines, delim)
		if score > bestScore || (score == bestScore && score > 0 && fields > bestFields) {
			bestScore, bestFields = score, fields
			bestDelim = rune(delim)
		}
	}

	return bestDelim
}

// scoreDelimiter returns the number of lines that share the most common
// field count for the delimiter, and that field count. Lines with one field
// never count. Equally common field counts resolve to the larger one.
func scoreDelimiter(lines [][]byte, delim byte) (score, fields int) {
	counts := map[int]int{}
	for _, line := range lines {
		if n := fieldsOnLine(line, delim); n > 1 {
			counts[n]++
		}
	}
	for n, lineCount := range counts {
		if lineCount > score || (lineCount == score && n > fields) {
			score, fields = lineCount, n
		}
	}
	return score, fields
}

// fieldsOnLine counts the fields of one line. A comma between two digits is
// a decimal comma, and it does not count when another candidate splits the line.
func fieldsOnLine(line []byte, delim byte) int {
	if delim != ',' {
		return countFields(line, delim)
	}
	for _, other := range delimiterCandidates[1:] {
		if countFields(line, other) > 1 {
			return countFieldsWhere(line, delim, true)
		}
	}
	return countFields(line, delim)
}

// countFields counts the number of fields in a line split by the delimiter,
// respecting double-quoted fields.
func countFields(line []byte, delim byte) int {
	return countFieldsWhere(line, delim, false)
}

// countFieldsWhere is countFields that can also skip a delimiter between two
// ASCII digits.
func countFieldsWhere(line []byte, delim byte, skipBetweenDigits bool) int {
	if len(line) == 0 {
		return 0
	}
	count := 1
	inQuotes := false
	for i, b := range line {
		switch {
		case b == '"':
			inQuotes = !inQuotes
		case b == delim && !inQuotes:
			if skipBetweenDigits && i > 0 && i+1 < len(line) && isDigit(line[i-1]) && isDigit(line[i+1]) {
				continue
			}
			count++
		}
	}
	return count
}

func isDigit(b byte) bool { return b >= '0' && b <= '9' }

// splitLines splits raw bytes into lines, trimming \r and ignoring
// trailing empty lines. It does not split on \n inside quoted fields.
func splitLines(data []byte) [][]byte {
	var lines [][]byte
	start := 0
	inQuotes := false

	for i, b := range data {
		switch {
		case b == '"':
			inQuotes = !inQuotes
		case b == '\n' && !inQuotes:
			line := data[start:i]
			line = bytes.TrimRight(line, "\r")
			if len(line) > 0 {
				lines = append(lines, line)
			}
			start = i + 1
		}
	}
	// Handle last line without trailing newline.
	if start < len(data) {
		line := bytes.TrimRight(data[start:], "\r")
		if len(line) > 0 {
			lines = append(lines, line)
		}
	}
	return lines
}
