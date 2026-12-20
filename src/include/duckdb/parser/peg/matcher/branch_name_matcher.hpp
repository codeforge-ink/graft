//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/peg/matcher/branch_name_matcher.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/parser/peg/matcher.hpp"
#include "duckdb/parser/peg/tokenizer/tokenizer.hpp"

namespace duckdb {

class BranchNameMatcher : public AtomicMatcher {
public:
	static constexpr MatcherType TYPE = MatcherType::CUSTOM;

public:
	BranchNameMatcher() : AtomicMatcher(TYPE) {
	}

	static bool IsWordChar(char c) {
		return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_';
	}

	static bool IsStartChar(char c) {
		return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_';
	}

	static bool IsAlnumWord(const string &text) {
		if (text.empty()) {
			return false;
		}
		for (char c : text) {
			if (!IsWordChar(c)) {
				return false;
			}
		}
		return true;
	}

	static bool IsSegmentToken(const MatcherToken &tok) {
		if (tok.type != TokenType::IDENTIFIER && tok.type != TokenType::KEYWORD &&
		    tok.type != TokenType::NUMBER_LITERAL) {
			return false;
		}
		return IsAlnumWord(tok.text);
	}

	MatcherResult MatchAtomic(MatchState &state) const override {
		auto first = state.token_iterator.Current();
		if (!first) {
			return MatcherResult::Failure();
		}
		if ((first->type != TokenType::IDENTIFIER && first->type != TokenType::KEYWORD) || first->text.empty() ||
		    !IsStartChar(first->text[0]) || !IsAlnumWord(first->text)) {
			return MatcherResult::Failure();
		}

		idx_t pos = state.token_iterator.Position();
		idx_t size = state.token_iterator.Size();
		idx_t start_offset = first->offset;
		idx_t end_offset = first->offset + first->length;
		string result_text = first->text;
		idx_t consumed = 1;
		bool has_separator = false;

		while (pos + consumed < size) {
			const auto &sep = state.token_iterator.GetToken(pos + consumed);
			if (sep.offset != end_offset) {
				break;
			}
			if (sep.type == TokenType::OPERATOR && (sep.text == "/" || sep.text == "-")) {
				if (pos + consumed + 1 >= size) {
					break;
				}
				const auto &seg = state.token_iterator.GetToken(pos + consumed + 1);
				if (seg.offset != sep.offset + sep.length || !IsSegmentToken(seg)) {
					break;
				}
				has_separator = true;
				result_text += sep.text;
				result_text += seg.text;
				end_offset = seg.offset + seg.length;
				consumed += 2;
				while (pos + consumed < size) {
					const auto &cont = state.token_iterator.GetToken(pos + consumed);
					if (cont.offset != end_offset || !IsSegmentToken(cont)) {
						break;
					}
					result_text += cont.text;
					end_offset = cont.offset + cont.length;
					consumed++;
				}
				continue;
			}
			break;
		}

		if (!has_separator) {
			return MatcherResult::Failure();
		}

		state.token_iterator.Advance(consumed);
		state.token_iterator.SetPreviousTokenType(TokenType::IDENTIFIER);
		if (!state.BuildParseResult()) {
			return MatcherResult::Success();
		}
		return state.AllocateParseResult<IdentifierParseResult>(result_text, optional_idx(start_offset),
		                                                        optional_idx(end_offset - start_offset));
	}

	void InitializeFirstSet(MatcherFirstSet &first_set, const GrammarLiteralTable &table) const override {
		first_set.class_mask = MatcherTokenClass::WORD;
	}

	SuggestionType AddSuggestionInternal(MatchState &state) const override {
		state.AddSuggestion(MatcherSuggestion(SuggestionState::SUGGEST_BARE_LABEL));
		return SuggestionType::MANDATORY;
	}

	string ToString() const override {
		return "BranchName";
	}
};

} // namespace duckdb
