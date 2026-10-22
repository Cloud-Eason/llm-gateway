package cache

import "unicode"

// LangZH is the only language Language detects: the threshold evaluation found the semantic cache unsafe for Chinese with the
// default embedding model (DESIGN.md §16.10), so Chinese queries can be kept to the exact cache.
const LangZH = "zh"

// Language returns LangZH when the text is mainly Chinese — at least as many Han characters as Latin-script words, so
// "如何用 Python 读取 CSV 文件" counts as Chinese — and "" otherwise. Japanese with many kanji also counts as Chinese,
// which errs on the side of skipping the semantic cache.
func Language(text string) string {
	han, words := 0, 0
	inWord := false
	for _, r := range text {
		latin := unicode.Is(unicode.Latin, r)
		switch {
		case unicode.Is(unicode.Han, r):
			han++
		case latin && !inWord:
			words++
		}
		inWord = latin
	}
	if han > 0 && han >= words {
		return LangZH
	}
	return ""
}
