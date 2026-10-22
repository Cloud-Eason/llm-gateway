package cache

import (
	"strings"
	"unicode"
)

// Languages Language detects. The semantic cache is enabled per language (cache.embedding.semantic_languages, default [en]):
// a threshold is only known to be safe for a language the evaluation covered (DESIGN.md §16.9, §16.10).
const (
	LangEN = "en"
	LangZH = "zh"
)

// English function words. strongWords are rare outside English; weakWords are common in English but also in other
// Latin-script languages (German "was", "in", "an"; Spanish "no", "me"; Portuguese "do", "as"; Dutch "is", "over"; ...).
var strongWords, weakWords = wordSet(`the are were be been being what what's how how's why which who whom whose when where
	does doesn't did didn't don't can can't could should would shall might must i'm i've i'd you you're your yours we our
	they their she his it it's its this that these those there there's with from of and not isn't than then about into
	after before any some much many more most best way get make good if by at`),
	wordSet(`is do i a to in on as me he no was will an or so over her my has have had`)

func wordSet(s string) map[string]bool {
	m := map[string]bool{}
	for _, w := range strings.Fields(s) {
		m[w] = true
	}
	return m
}

// minFunctionShare: (strong + weak) words / all words for English. Measured with tools/semeval/langcheck (DESIGN.md §16.9):
// 97.0% of QQP and 98.8% of the self-built English questions pass; of 10,793 PAWS-X German, Spanish and French sentences,
// 5 non-English ones pass (0.05%, all quoting English names; 4 more that pass are English sentences in the data).
const minFunctionShare = 0.2

// Language returns:
//   - LangZH when the text is mainly Chinese: at least as many Han characters as Latin-script words, so
//     "如何用 Python 读取 CSV 文件" counts as Chinese (Japanese with many kanji also counts);
//   - LangEN when every letter is ASCII, there is at least one strong English function word, and function words make up
//     at least minFunctionShare of the words;
//   - "" otherwise (another or an undetermined language).
//
// Mistakes are meant to fall on the safe side: an English question that is not recognized only loses the semantic cache.
func Language(text string) string {
	han, latinWords := 0, 0
	inWord, ascii := false, true
	for _, r := range text {
		latin := unicode.Is(unicode.Latin, r)
		switch {
		case unicode.Is(unicode.Han, r):
			han++
		case latin && !inWord:
			latinWords++
		}
		inWord = latin
		if r > unicode.MaxASCII && unicode.IsLetter(r) {
			ascii = false
		}
	}
	if han > 0 && han >= latinWords {
		return LangZH
	}
	if !ascii {
		return ""
	}
	words := strings.FieldsFunc(strings.ToLower(strings.ReplaceAll(text, "’", "'")), func(r rune) bool {
		return !(unicode.IsLetter(r) || r == '\'')
	})
	strong, weak := 0, 0
	for _, w := range words {
		w = strings.Trim(w, "'")
		if strongWords[w] {
			strong++
		} else if weakWords[w] {
			weak++
		}
	}
	if strong > 0 && float64(strong+weak) >= minFunctionShare*float64(len(words)) {
		return LangEN
	}
	return ""
}
